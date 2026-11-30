//! Segmented disk WAL backing the `Ingestion Queue`.
//!
//! Append-only numbered segment files store fixed frames (length prefix +
//! CRC32 checksum + enqueue timestamp + route metadata + auth credentials +
//! payload bytes). The consumer checkpoint (segment + byte offset) is
//! updated atomically after confirmed `Upstream` delivery.

mod frame;
mod recovery;
#[cfg(test)]
mod tests;

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::clock::Clock;

use crate::config::{FsyncMode, QueueSettings};

use frame::{
    FrameEvent, FrameScan, encode_frame, existing_segment_at_or_after, file_size, list_segment_ids,
    open_segment_file, segment_path, total_segment_bytes,
};
use recovery::{persist_checkpoint, read_checkpoint, recover};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    /// When the record was accepted, in Unix epoch milliseconds.
    pub enqueued_at_unix_ms: u64,
    /// Route metadata, e.g. `/api/42/envelope/`.
    pub route: String,
    /// Auth credentials (headers and query) forwarded with the payload.
    pub auth: String,
    /// The raw payload bytes.
    pub body: Vec<u8>,
}

/// The point in the WAL up to which all records are fully handled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Position {
    pub segment_id: u64,
    pub offset: u64,
}

/// A record read from the queue together with its commit position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRecord {
    pub record: WalRecord,
    /// Commit point at the end of this record's frame.
    pub position: Position,
}

/// Errors surfaced by the `Ingestion Queue`.
#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("wal io error in {context}: {source}")]
    Io {
        context: String,
        source: std::io::Error,
    },
}

impl WalError {
    pub(super) fn io(context: impl Into<String>, source: std::io::Error) -> Self {
        Self::Io {
            context: context.into(),
            source,
        }
    }
}

/// Snapshot of pending `Ingestion Queue` work, reported on `/status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueUtilization {
    /// On-disk bytes of records not yet committed past the checkpoint.
    pub pending_bytes: u64,
    /// Number of segment files currently on disk.
    pub segments: u64,
    /// Number of records not yet committed past the checkpoint.
    pub pending_items: u64,
    /// Age of the oldest pending record; `None` when fully drained.
    pub oldest_entry_age: Option<Duration>,
}

/// Cumulative record drops from the `Ingestion Queue`, by reason.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueDrops {
    /// Records skipped after exceeding the `queue.max_age` TTL.
    pub expired: u64,
    /// Records deleted by `queue.max_bytes` overflow eviction.
    pub evicted: u64,
    /// Frames skipped because their checksum or decoding failed.
    pub corrupt: u64,
}

/// The write/rollback surface of the active segment file. A trait object
/// so tests can inject failing (torn) writes: it is the agreed
/// fault-injection seam for the torn-append test, which is why it stays.
trait SegmentWriter: Send {
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()>;
    fn sync_data(&mut self) -> std::io::Result<()>;
    fn set_len(&mut self, len: u64) -> std::io::Result<()>;
}

impl SegmentWriter for File {
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        Write::write_all(self, buf)
    }

    fn sync_data(&mut self) -> std::io::Result<()> {
        File::sync_data(self)
    }

    fn set_len(&mut self, len: u64) -> std::io::Result<()> {
        File::set_len(self, len)
    }
}

/// Locks the `Ingestion Queue`, tolerating lock poisoning: the queue state
/// itself is always valid, so we prefer continuing over failing the request.
pub fn lock_wal(wal: &Mutex<Wal>) -> std::sync::MutexGuard<'_, Wal> {
    wal.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The durable `Ingestion Queue` stored in `queue.dir`.
pub struct Wal {
    dir: PathBuf,
    max_bytes: u64,
    segment_size_bytes: u64,
    max_age: Duration,
    fsync_mode: FsyncMode,
    /// Upper bound on one encoded frame (derived from the ingest body
    /// limit); the frame scanner rejects longer declared lengths without
    /// allocating them.
    max_frame_bytes: u64,
    clock: Arc<dyn Clock>,
    active_segment_id: u64,
    active_file: Box<dyn SegmentWriter>,
    active_size: u64,
    total_size: u64,
    /// Durable consumer checkpoint: every record before it is handled.
    checkpoint: Position,
    /// In-memory scan cursor pointing at the next record to claim; may
    /// run ahead of `checkpoint` while claimed records are in flight.
    scan_pos: Position,
    /// Cumulative drops, surfaced as `vestibule_queue_dropped_total{reason}`.
    dropped: QueueDrops,
}

impl Wal {
    /// Opens (or creates) the WAL in `settings.dir`, recovering from any
    /// incomplete trailing frames and excising corrupt ones.
    ///
    /// # Errors
    ///
    /// Returns a [`WalError`] when the directory or segment files cannot be
    /// read or written.
    pub fn open(
        dir: &Path,
        settings: &QueueSettings,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, WalError> {
        fs::create_dir_all(dir).map_err(|source| WalError::io("create queue dir", source))?;

        let segment_ids = list_segment_ids(dir)?;
        let active_segment_id = segment_ids.last().copied().unwrap_or(1);
        let active_file = Box::new(open_segment_file(dir, active_segment_id)?);
        let active_size = active_file
            .metadata()
            .map_err(|source| WalError::io("read active segment metadata", source))?
            .len();

        let checkpoint = read_checkpoint(dir)?;
        let (scan_pos, truncated, corrupt_drops) =
            recover(dir, checkpoint, &segment_ids, settings.max_frame_bytes)?;
        let checkpoint = checkpoint.unwrap_or_default();

        let wal = Self {
            dir: dir.to_path_buf(),
            max_bytes: settings.max_bytes,
            segment_size_bytes: settings.segment_size_bytes,
            max_age: settings.max_age,
            fsync_mode: settings.fsync_mode,
            max_frame_bytes: settings.max_frame_bytes,
            clock,
            active_segment_id,
            active_file,
            active_size: if truncated == Some(active_segment_id) {
                file_size(&segment_path(dir, active_segment_id))?
            } else {
                active_size
            },
            total_size: total_segment_bytes(dir)?,
            checkpoint,
            scan_pos,
            dropped: QueueDrops {
                corrupt: corrupt_drops,
                ..QueueDrops::default()
            },
        };
        wal.persist_checkpoint()?;
        Ok(wal)
    }

    /// Durably appends a record to the active segment.
    ///
    /// # Errors
    ///
    /// Returns a [`WalError`] when the record cannot be written.
    pub fn append(&mut self, route: &str, auth: &str, body: &[u8]) -> Result<(), WalError> {
        let frame = encode_frame(self.clock.now_unix_ms(), route, auth, body);

        if self.active_size > 0 && self.active_size + frame.len() as u64 > self.segment_size_bytes {
            self.rotate_segment()?;
        }

        let pre_append_size = self.active_size;
        if let Err(source) = self.active_file.write_all(&frame) {
            // A partial write must not leave a torn frame that later
            // appends are written after: roll the segment back to its
            // pre-append size so the next append lands on a frame boundary.
            match self.active_file.set_len(pre_append_size) {
                Ok(()) => crate::log_warn!(
                    "wal",
                    "append failed ({source}); rolled the active segment back to \
                     {pre_append_size} bytes"
                ),
                Err(rollback_error) => crate::log_error!(
                    "wal",
                    "append failed ({source}); rolling the active segment back to \
                     {pre_append_size} bytes also failed: {rollback_error}"
                ),
            }
            return Err(WalError::io("append record", source));
        }
        if self.fsync_mode == FsyncMode::EveryWrite {
            self.sync()?;
        }

        self.active_size += frame.len() as u64;
        self.total_size += frame.len() as u64;
        self.evict_overflowing_segments()?;
        Ok(())
    }

    /// Returns the next unclaimed record, advancing an in-memory scan
    /// cursor: consecutive claims do not replay each other. Claims are
    /// finalized only by [`commit`](Self::commit); uncommitted claims replay
    /// after a reopen, giving at-least-once delivery semantics.
    /// Records older than the `max_age` TTL are skipped in-memory.
    ///
    /// `None` means the queue is drained.
    ///
    /// # Errors
    ///
    /// Returns a [`WalError`] when segment files cannot be read.
    pub fn next_record(&mut self) -> Result<Option<PendingRecord>, WalError> {
        loop {
            let segment_id = match existing_segment_at_or_after(&self.dir, self.scan_pos.segment_id)
            {
                Some(segment_id) => segment_id,
                None => return Ok(None),
            };
            let offset = if segment_id == self.scan_pos.segment_id {
                self.scan_pos.offset
            } else {
                0
            };

            let mut scan = FrameScan::open(
                &segment_path(&self.dir, segment_id),
                offset,
                self.max_frame_bytes,
            )?;
            while let Some(event) = scan.next_event()? {
                match event {
                    FrameEvent::Valid {
                        offset,
                        len,
                        record,
                    } => {
                        let frame_end = offset + len as u64;
                        if self
                            .clock
                            .now_unix_ms()
                            .saturating_sub(record.enqueued_at_unix_ms)
                            > self.max_age.as_millis() as u64
                        {
                            // Expired records are skipped in-memory only: the
                            // durable checkpoint does not move until the record
                            // would also be re-skipped after a crash.
                            self.dropped.expired += 1;
                            self.scan_pos = Position {
                                segment_id,
                                offset: frame_end,
                            };
                            continue;
                        }
                        self.scan_pos = Position {
                            segment_id,
                            offset: frame_end,
                        };
                        return Ok(Some(PendingRecord {
                            record,
                            position: Position {
                                segment_id,
                                offset: frame_end,
                            },
                        }));
                    }
                    FrameEvent::Corrupt { offset, span } => {
                        // Corruption policy: a fully present frame with a bad
                        // checksum or payload is skipped (counted as
                        // `vestibule_queue_dropped_total{reason="corrupt"}`) and the scan
                        // continues, so valid records after it stay deliverable.
                        crate::log_warn!(
                            "wal",
                            "skipping corrupt frame at offset {offset} of segment {segment_id}"
                        );
                        self.dropped.corrupt += 1;
                        self.scan_pos = Position {
                            segment_id,
                            offset: offset + span as u64,
                        };
                    }
                    FrameEvent::TornTail { .. } => {
                        // A partial frame is a torn tail: nothing usable after
                        // it in this segment (appends are sequential and rolled
                        // back on failure).
                        break;
                    }
                }
            }
            // Segment exhausted (clean EOF or torn tail): continue with the
            // next one, unless this is the active segment — the queue is
            // then drained.
            if segment_id == self.active_segment_id {
                return Ok(None);
            }
            self.scan_pos = Position {
                segment_id: segment_id + 1,
                offset: 0,
            };
        }
    }

    /// Atomically advances the consumer checkpoint to `position`. Idempotent
    /// and monotonic: positions at or before the current checkpoint are
    /// no-ops, so callers may commit out of order without regressing the
    /// durable checkpoint.
    pub fn commit(&mut self, position: Position) -> Result<(), WalError> {
        if position > self.checkpoint {
            self.checkpoint = position;
            self.persist_checkpoint()?;
        }
        Ok(())
    }

    /// Flushes buffered writes to disk.
    ///
    /// # Errors
    ///
    /// Returns a [`WalError`] when fsync fails.
    pub fn sync(&mut self) -> Result<(), WalError> {
        self.active_file
            .sync_data()
            .map_err(|source| WalError::io("fsync segment", source))
    }

    /// Applies a new record TTL (hot-reloadable `queue.max_age`): records
    /// older than `max_age` are skipped by [`next_record`](Self::next_record).
    pub fn set_max_age(&mut self, max_age: Duration) {
        self.max_age = max_age;
    }

    /// Cumulative record drops, by reason (rendered as
    /// `vestibule_queue_dropped_total{reason}` on `/metrics`).
    pub fn drops(&self) -> QueueDrops {
        self.dropped
    }

    /// Reports the queue utilization for `GET /status`: on-disk bytes of
    /// records still pending beyond the checkpoint, the number of segment
    /// files, and the age of the oldest pending record.
    ///
    /// # Errors
    ///
    /// Returns a [`WalError`] when segment files cannot be read.
    pub fn utilization(&self) -> Result<QueueUtilization, WalError> {
        let segment_ids = list_segment_ids(&self.dir)?;
        let mut pending_bytes = 0;
        let mut pending_items = 0;
        let mut oldest: Option<u64> = None;
        let now = self.clock.now_unix_ms();
        for &segment_id in segment_ids
            .iter()
            .filter(|id| **id >= self.checkpoint.segment_id)
        {
            let start_offset = if segment_id == self.checkpoint.segment_id {
                self.checkpoint.offset
            } else {
                0
            };
            // Same corruption policy as the delivery scan: skip fully
            // present but wrong frames, stop at a torn tail.
            let mut scan = FrameScan::open(
                &segment_path(&self.dir, segment_id),
                start_offset,
                self.max_frame_bytes,
            )?;
            while let Some(event) = scan.next_event()? {
                match event {
                    FrameEvent::Valid { len, record, .. } => {
                        pending_bytes += len as u64;
                        pending_items += 1;
                        oldest = Some(oldest.map_or(record.enqueued_at_unix_ms, |oldest| {
                            oldest.min(record.enqueued_at_unix_ms)
                        }));
                    }
                    FrameEvent::Corrupt { offset, .. } => {
                        crate::log_debug!(
                            "wal",
                            "utilization skipped a corrupt frame at offset {offset} of segment {segment_id}"
                        );
                    }
                    FrameEvent::TornTail { .. } => break,
                }
            }
        }
        Ok(QueueUtilization {
            pending_bytes,
            segments: segment_ids.len() as u64,
            pending_items,
            oldest_entry_age: oldest.map(|at| Duration::from_millis(now.saturating_sub(at))),
        })
    }

    fn rotate_segment(&mut self) -> Result<(), WalError> {
        self.active_segment_id += 1;
        self.active_file = Box::new(open_segment_file(&self.dir, self.active_segment_id)?);
        self.active_size = 0;
        Ok(())
    }

    /// Enforces `max_bytes` with `drop_oldest`: deletes the oldest whole
    /// closed segment(s) and advances the consumer cursor cleanly.
    fn evict_overflowing_segments(&mut self) -> Result<(), WalError> {
        while self.total_size > self.max_bytes {
            let Some(oldest) = list_segment_ids(&self.dir)?
                .into_iter()
                .find(|id| *id < self.active_segment_id)
            else {
                break;
            };

            let size = file_size(&segment_path(&self.dir, oldest))?;
            self.dropped.evicted += count_segment_records(&self.dir, oldest, self.max_frame_bytes)?;
            fs::remove_file(segment_path(&self.dir, oldest))
                .map_err(|source| WalError::io("evict overflowed segment", source))?;
            self.total_size -= size;

            // The evicted segment held (or preceded) the scan cursor:
            // resume at the next surviving segment, not the active one,
            // so records of intermediate closed segments stay readable.
            if self.scan_pos.segment_id <= oldest {
                self.scan_pos = Position {
                    segment_id: oldest + 1,
                    offset: 0,
                };
            }
        }
        Ok(())
    }

    fn persist_checkpoint(&self) -> Result<(), WalError> {
        persist_checkpoint(&self.dir, self.checkpoint)
    }
}

/// Counts the valid records stored in one segment file (for overflow-eviction
/// drop accounting). Corrupt frames are skipped without counting: they were
/// already counted as `corrupt` drops when the scan reached them, and the
/// eviction must not count them twice.
fn count_segment_records(
    dir: &Path,
    segment_id: u64,
    max_frame_bytes: u64,
) -> Result<u64, WalError> {
    let mut scan = FrameScan::open(&segment_path(dir, segment_id), 0, max_frame_bytes)?;
    let mut records = 0;
    while let Some(event) = scan.next_event()? {
        match event {
            FrameEvent::Valid { .. } => records += 1,
            FrameEvent::Corrupt { .. } => {}
            FrameEvent::TornTail { .. } => break,
        }
    }
    Ok(records)
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Test-only WAL construction shared with other modules' unit tests:
    //! the segment writer records every `sync_data` call in a shared event
    //! log, so tests can observe when the `Ingestion Queue` was synced
    //! relative to other events (e.g. the shutdown exit).

    use std::fs::File;
    use std::io::Write;
    use std::path::Path;
    use std::sync::{Arc, Mutex};

    use super::frame::open_segment_file;
    use super::{Position, QueueDrops, QueueSettings, SegmentWriter, Wal};
    use crate::clock::Clock;

    /// Opens a fresh single-segment WAL whose active segment pushes `sync`
    /// into `events` on every `sync_data` call (before the fsync runs).
    pub(crate) fn open_recording_syncs(
        dir: &Path,
        settings: &QueueSettings,
        clock: Arc<dyn Clock>,
        events: Arc<Mutex<Vec<String>>>,
    ) -> Wal {
        std::fs::create_dir_all(dir).expect("create queue dir");
        Wal {
            dir: dir.to_path_buf(),
            max_bytes: settings.max_bytes,
            segment_size_bytes: settings.segment_size_bytes,
            max_age: settings.max_age,
            fsync_mode: settings.fsync_mode,
            max_frame_bytes: settings.max_frame_bytes,
            clock,
            active_segment_id: 1,
            active_file: Box::new(RecordingWriter {
                inner: open_segment_file(dir, 1).expect("open active segment"),
                events,
            }),
            active_size: 0,
            total_size: 0,
            checkpoint: Position::default(),
            scan_pos: Position::default(),
            dropped: QueueDrops::default(),
        }
    }

    struct RecordingWriter {
        inner: File,
        events: Arc<Mutex<Vec<String>>>,
    }

    impl SegmentWriter for RecordingWriter {
        fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
            Write::write_all(&mut self.inner, buf)
        }

        fn sync_data(&mut self) -> std::io::Result<()> {
            self.events
                .lock()
                .expect("event log poisoned")
                .push("sync".to_string());
            self.inner.sync_data()
        }

        fn set_len(&mut self, len: u64) -> std::io::Result<()> {
            self.inner.set_len(len)
        }
    }
}
