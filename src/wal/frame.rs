//! The segment file layout helpers live here too.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::{WalError, WalRecord};

/// Segment file prefix; segment ids are zero-padded in the file name.
const SEGMENT_PREFIX: &str = "wal-";
const SEGMENT_SUFFIX: &str = ".log";

/// Why a frame payload (or a checkpoint) could not be decoded.
#[derive(Debug, thiserror::Error)]
pub(super) enum DecodeError {
    /// The payload ended in the middle of a declared field.
    #[error("payload ends in the middle of a field")]
    Truncated,
    /// The payload carried bytes beyond the last declared field.
    #[error("payload has trailing bytes")]
    TrailingBytes,
}

/// Reads exactly 8 little-endian bytes as a `u64`.
pub(super) fn le_u64(bytes: &[u8]) -> Result<u64, DecodeError> {
    bytes
        .try_into()
        .map(u64::from_le_bytes)
        .map_err(|_| DecodeError::Truncated)
}

/// Reads exactly 4 little-endian bytes as a `u32`.
fn le_u32(bytes: &[u8]) -> Result<u32, DecodeError> {
    bytes
        .try_into()
        .map(u32::from_le_bytes)
        .map_err(|_| DecodeError::Truncated)
}

/// Reads exactly 2 little-endian bytes as a `u16`.
fn le_u16(bytes: &[u8]) -> Result<u16, DecodeError> {
    bytes
        .try_into()
        .map(u16::from_le_bytes)
        .map_err(|_| DecodeError::Truncated)
}

/// The on-disk path of segment `segment_id`.
pub(super) fn segment_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!("{SEGMENT_PREFIX}{segment_id:020}{SEGMENT_SUFFIX}"))
}

pub(super) fn open_segment_file(dir: &Path, segment_id: u64) -> Result<File, WalError> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(segment_path(dir, segment_id))
        .map_err(|source| WalError::io("open segment", source))
}

pub(super) fn file_size(path: &Path) -> Result<u64, WalError> {
    path.metadata()
        .map(|metadata| metadata.len())
        .map_err(|source| WalError::io("read file size", source))
}

pub(super) fn list_segment_ids(dir: &Path) -> Result<Vec<u64>, WalError> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir).map_err(|source| WalError::io("list queue dir", source))? {
        let entry = entry.map_err(|source| WalError::io("read queue dir entry", source))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(id) = parse_segment_id(name) {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn parse_segment_id(name: &str) -> Option<u64> {
    name.strip_prefix(SEGMENT_PREFIX)?
        .strip_suffix(SEGMENT_SUFFIX)?
        .parse()
        .ok()
}

/// The smallest existing segment id at least `segment_id`.
pub(super) fn existing_segment_at_or_after(dir: &Path, segment_id: u64) -> Option<u64> {
    list_segment_ids(dir)
        .ok()?
        .into_iter()
        .find(|id| *id >= segment_id)
}

pub(super) fn total_segment_bytes(dir: &Path) -> Result<u64, WalError> {
    list_segment_ids(dir)?
        .iter()
        .map(|id| file_size(&segment_path(dir, *id)))
        .sum()
}

pub(super) struct Frame {
    pub(super) record: WalRecord,
    pub(super) len: usize,
}

#[derive(Debug)]
pub(super) enum FrameError {
    /// A partial frame was found (crash mid-write): no usable span.
    Incomplete,
    /// A complete-looking frame failed checksum or decoding. `span` is the
    /// frame's full encoded length (header + data) taken from its length
    /// prefix, so a scan can skip past it and continue with the next frame.
    Corrupt { span: usize },
}

/// Reads the frame starting at `offset`; `Ok(None)` means clean EOF.
/// `size` is the segment's file size and `max_frame_bytes` the derived
/// frame cap: both let the declared length be classified before anything
/// is allocated from it.
pub(super) fn read_frame_at(
    file: &mut File,
    offset: u64,
    size: u64,
    max_frame_bytes: u64,
) -> Result<Option<Frame>, FrameError> {
    if file
        .seek(SeekFrom::Start(offset))
        .map_err(|_| FrameError::Incomplete)?
        != offset
    {
        return Ok(None);
    }

    let mut header = [0_u8; 8];
    match read_exact(file, &mut header) {
        ReadOutcome::Eof => return Ok(None),
        ReadOutcome::Partial => return Err(FrameError::Incomplete),
        ReadOutcome::Full => {}
    }
    // The header is a fixed-size array, so its halves are `[u8; 4]` by
    // construction: no fallible conversion (and no panic arm) is needed.
    let [l0, l1, l2, l3, c0, c1, c2, c3] = header;
    let data_len = u32::from_le_bytes([l0, l1, l2, l3]) as usize;
    let stored_crc = u32::from_le_bytes([c0, c1, c2, c3]);

    // The length prefix is untrusted input (ticket 24 made bad frames
    // skippable, so a corrupted length reaches every scan path): classify
    // it before allocating anything from it.
    let frame_len = 8_u64.saturating_add(data_len as u64);
    if offset.saturating_add(frame_len) > size {
        // The frame claims more bytes than the file holds: indistinguishable
        // from a torn write, so it is a torn tail — never a valid frame.
        return Err(FrameError::Incomplete);
    }
    if frame_len > max_frame_bytes {
        // No legitimate frame exceeds the derived cap (the ingest body
        // limit plus metadata headroom), so the length prefix is corrupt.
        // Skip by the declared span — bounded by the file size, checked
        // above — without allocating it. A corrupted length can still
        // cascade skips: a bounded, fail-open best effort (see ticket 24).
        return Err(FrameError::Corrupt {
            span: frame_len as usize,
        });
    }

    let mut data = vec![0_u8; data_len];
    match read_exact(file, &mut data) {
        ReadOutcome::Eof | ReadOutcome::Partial => return Err(FrameError::Incomplete),
        ReadOutcome::Full => {}
    }

    if crc32fast::hash(&data) != stored_crc {
        return Err(FrameError::Corrupt { span: data_len + 8 });
    }

    decode_frame(&data)
        .map(|record| {
            Some(Frame {
                record,
                len: data_len + 8,
            })
        })
        .map_err(|_| FrameError::Corrupt { span: data_len + 8 })
}

enum ReadOutcome {
    Full,
    Partial,
    Eof,
}

fn read_exact(file: &mut File, buffer: &mut [u8]) -> ReadOutcome {
    let mut filled = 0;
    while filled < buffer.len() {
        match file.read(&mut buffer[filled..]) {
            Ok(0) => {
                return if filled == 0 {
                    ReadOutcome::Eof
                } else {
                    ReadOutcome::Partial
                };
            }
            Ok(bytes) => filled += bytes,
            Err(source) if source.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return ReadOutcome::Partial,
        }
    }
    ReadOutcome::Full
}

fn decode_frame(data: &[u8]) -> Result<WalRecord, DecodeError> {
    let mut cursor: usize = 0;
    let take = |cursor: &mut usize, size: usize| -> Result<&[u8], DecodeError> {
        let end = cursor.checked_add(size).ok_or(DecodeError::Truncated)?;
        let slice = data.get(*cursor..end).ok_or(DecodeError::Truncated)?;
        *cursor = end;
        Ok(slice)
    };

    let enqueued_at_unix_ms = le_u64(take(&mut cursor, 8)?)?;
    let route_len = usize::from(le_u16(take(&mut cursor, 2)?)?);
    let route = String::from_utf8_lossy(take(&mut cursor, route_len)?).into_owned();
    let auth_len = usize::from(le_u16(take(&mut cursor, 2)?)?);
    let auth = String::from_utf8_lossy(take(&mut cursor, auth_len)?).into_owned();
    let body_len = le_u32(take(&mut cursor, 4)?)? as usize;
    let body = take(&mut cursor, body_len)?.to_vec();

    if cursor != data.len() {
        return Err(DecodeError::TrailingBytes);
    }

    Ok(WalRecord {
        enqueued_at_unix_ms,
        route,
        auth,
        body,
    })
}

pub(super) fn encode_frame(
    enqueued_at_unix_ms: u64,
    route: &str,
    auth: &str,
    body: &[u8],
) -> Vec<u8> {
    let mut data = Vec::with_capacity(16 + route.len() + auth.len() + body.len());
    data.extend_from_slice(&enqueued_at_unix_ms.to_le_bytes());
    data.extend_from_slice(&(route.len() as u16).to_le_bytes());
    data.extend_from_slice(route.as_bytes());
    data.extend_from_slice(&(auth.len() as u16).to_le_bytes());
    data.extend_from_slice(auth.as_bytes());
    data.extend_from_slice(&(body.len() as u32).to_le_bytes());
    data.extend_from_slice(body);

    let mut frame = Vec::with_capacity(8 + data.len());
    frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(&data).to_le_bytes());
    frame.extend_from_slice(&data);
    frame
}

/// The shared frame-scan policy over one segment file: yields valid
/// frames, corrupt spans and a terminal torn tail, so every scan path
/// (`next_record`, `utilization`, eviction accounting, recovery) agrees
/// on the skip-corrupt / stop-at-tail rule by construction instead of by
/// copy-paste.
pub(super) struct FrameScan {
    file: File,
    offset: u64,
    size: u64,
    max_frame_bytes: u64,
}

/// One step of a [`FrameScan`].
pub(super) enum FrameEvent {
    /// A decoded frame starting at `offset`, occupying `len` bytes.
    Valid {
        offset: u64,
        len: usize,
        record: WalRecord,
    },
    /// A fully present frame that failed its checksum or decoding,
    /// occupying `span` bytes at `offset`.
    Corrupt { offset: u64, span: usize },
    /// A torn tail at `offset`: terminal for this segment.
    TornTail { offset: u64 },
}

impl FrameScan {
    /// Opens a read-only scan of the segment at `path`, starting at
    /// `start_offset`.
    pub(super) fn open(
        path: &Path,
        start_offset: u64,
        max_frame_bytes: u64,
    ) -> Result<Self, WalError> {
        let file = File::open(path).map_err(|source| WalError::io("open segment", source))?;
        Self::new(file, start_offset, max_frame_bytes)
    }

    /// Opens a writable scan: recovery excises and truncates through it.
    pub(super) fn open_writable(
        path: &Path,
        start_offset: u64,
        max_frame_bytes: u64,
    ) -> Result<Self, WalError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|source| WalError::io("open segment for recovery", source))?;
        Self::new(file, start_offset, max_frame_bytes)
    }

    fn new(file: File, start_offset: u64, max_frame_bytes: u64) -> Result<Self, WalError> {
        let size = file
            .metadata()
            .map_err(|source| WalError::io("read segment metadata", source))?
            .len();
        Ok(Self {
            file,
            offset: start_offset,
            size,
            max_frame_bytes,
        })
    }

    /// The next scan event, or `None` at the clean end of the segment.
    pub(super) fn next_event(&mut self) -> Result<Option<FrameEvent>, WalError> {
        let offset = self.offset;
        match read_frame_at(&mut self.file, offset, self.size, self.max_frame_bytes) {
            Ok(Some(frame)) => {
                self.offset += frame.len as u64;
                Ok(Some(FrameEvent::Valid {
                    offset,
                    len: frame.len,
                    record: frame.record,
                }))
            }
            Ok(None) => Ok(None),
            Err(FrameError::Corrupt { span }) => {
                self.offset += span as u64;
                Ok(Some(FrameEvent::Corrupt { offset, span }))
            }
            Err(FrameError::Incomplete) => Ok(Some(FrameEvent::TornTail { offset })),
        }
    }

    /// Removes `span` bytes at `offset` (recovery excision) and rewinds the
    /// scan so the frame that followed the excised one is read next.
    pub(super) fn excise(&mut self, offset: u64, span: u64) -> Result<(), WalError> {
        excise_bytes(&mut self.file, offset, span, self.size)?;
        self.size -= span;
        self.offset = offset;
        Ok(())
    }

    /// Truncates the segment at `offset` (recovery tail handling).
    pub(super) fn truncate(&mut self, offset: u64) -> Result<(), WalError> {
        self.file
            .set_len(offset)
            .map_err(|source| WalError::io("truncate corrupt tail", source))
    }
}

/// Removes `span` bytes at `offset` by shifting the rest of the file left
/// and truncating the end. The tail is moved in fixed-size chunks so a
/// large segment never sits in memory at once.
fn excise_bytes(mut file: &mut File, offset: u64, span: u64, size: u64) -> Result<(), WalError> {
    const CHUNK_BYTES: u64 = 64 * 1024;
    let io = |source: std::io::Error| WalError::io("excise corrupt frame", source);
    let mut source = offset + span;
    let mut target = offset;
    let mut remaining = size - source;
    let mut buffer = vec![0_u8; CHUNK_BYTES as usize];
    while remaining > 0 {
        let chunk = remaining.min(CHUNK_BYTES) as usize;
        // The source always lies ahead of the target, so reading a chunk
        // before overwriting its destination never clobbers unread bytes.
        file.seek(SeekFrom::Start(source)).map_err(io)?;
        file.read_exact(&mut buffer[..chunk]).map_err(io)?;
        file.seek(SeekFrom::Start(target)).map_err(io)?;
        Write::write_all(&mut file, &buffer[..chunk]).map_err(io)?;
        source += chunk as u64;
        target += chunk as u64;
        remaining -= chunk as u64;
    }
    file.set_len(size - span).map_err(io)
}
