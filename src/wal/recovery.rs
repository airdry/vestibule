//! Crash recovery for the `Ingestion Queue`: reading and persisting the
//! consumer checkpoint, and scanning segments from it to truncate torn
//! tails and excise corrupt frames.

use std::fs;
use std::io::Write as _;
use std::path::Path;

use super::frame::{FrameEvent, FrameScan, file_size, le_u64, segment_path};
use super::{Position, WalError};

/// Persisted consumer checkpoint (segment id + byte offset).
const CHECKPOINT_FILE: &str = "checkpoint";
/// Temp file used for atomic checkpoint replacement.
const CHECKPOINT_TMP_FILE: &str = "checkpoint.tmp";

pub(super) fn read_checkpoint(dir: &Path) -> Result<Option<Position>, WalError> {
    let bytes = match fs::read(dir.join(CHECKPOINT_FILE)) {
        Ok(bytes) => bytes,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(WalError::io("read checkpoint", source)),
    };
    if bytes.len() != 16 {
        return Err(WalError::io(
            "read checkpoint",
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("expected 16 checkpoint bytes, got {}", bytes.len()),
            ),
        ));
    }
    Ok(Some(Position {
        segment_id: le_u64(&bytes[..8]).map_err(|_| {
            WalError::io(
                "parse checkpoint",
                std::io::Error::new(std::io::ErrorKind::InvalidData, "checkpoint too short"),
            )
        })?,
        offset: le_u64(&bytes[8..]).map_err(|_| {
            WalError::io(
                "parse checkpoint",
                std::io::Error::new(std::io::ErrorKind::InvalidData, "checkpoint too short"),
            )
        })?,
    }))
}

/// Scans segments from the checkpoint, truncating incomplete trailing
/// frames, excising (and counting) corrupt frames, and returns the resumed
/// consumer position, the id of the resized segment (if any), and the
/// number of corrupt frames removed.
pub(super) fn recover(
    dir: &Path,
    checkpoint: Option<Position>,
    segment_ids: &[u64],
    max_frame_bytes: u64,
) -> Result<(Position, Option<u64>, u64), WalError> {
    let Some(from) = checkpoint else {
        let start = Position {
            segment_id: segment_ids.first().copied().unwrap_or(1),
            offset: 0,
        };
        return Ok((start, None, 0));
    };

    let mut position = from;
    let mut truncated = None;
    let mut corrupt_drops = 0;

    for &segment_id in segment_ids.iter().filter(|id| **id >= from.segment_id) {
        let path = segment_path(dir, segment_id);
        let start_offset = if segment_id == from.segment_id {
            from.offset
        } else {
            0
        };
        let size = file_size(&path)?;
        if segment_id == from.segment_id && start_offset > size {
            // The checkpoint was fsynced but the segment tail was lost to a
            // power failure: scanning beyond the segment end would make
            // every future append invisible. Resume at the physical end of
            // this segment; later segments (if any) still scan from 0.
            position = Position {
                segment_id,
                offset: size,
            };
            continue;
        }
        let mut scan = FrameScan::open_writable(&path, start_offset, max_frame_bytes)?;
        while let Some(event) = scan.next_event()? {
            match event {
                // Valid frames only need walking to reach the frames behind
                // them: the live scan re-reads from the checkpoint
                // (at-least-once), so the resumed position stays there
                // unless the clamp below moves it.
                FrameEvent::Valid { .. } => {}
                FrameEvent::Corrupt { offset, span } => {
                    // Corruption policy: a fully present but wrong frame is
                    // excised so the valid records after it stay deliverable
                    // and the skip is durable (the live scan and later
                    // recoveries never see the frame again, keeping the
                    // corrupt drop count exact). Only frames at or after the
                    // checkpoint are scanned here, so shifting subsequent
                    // frames left cannot invalidate a committed position.
                    crate::log_warn!(
                        "wal",
                        "recovery excised a corrupt frame at offset {offset} of segment {segment_id}"
                    );
                    corrupt_drops += 1;
                    scan.excise(offset, span as u64)?;
                    truncated = Some(segment_id);
                }
                FrameEvent::TornTail { offset } => {
                    scan.truncate(offset)?;
                    truncated = Some(segment_id);
                    break;
                }
            }
        }
    }

    Ok((position, truncated, corrupt_drops))
}

/// Atomically replaces the checkpoint file with `checkpoint`: write to a
/// temp file, fsync, rename over the old one.
pub(super) fn persist_checkpoint(dir: &Path, checkpoint: Position) -> Result<(), WalError> {
    let tmp_path = dir.join(CHECKPOINT_TMP_FILE);
    let mut tmp = std::fs::File::create(&tmp_path)
        .map_err(|source| WalError::io("create checkpoint temp file", source))?;
    tmp.write_all(&checkpoint.segment_id.to_le_bytes())
        .and_then(|()| tmp.write_all(&checkpoint.offset.to_le_bytes()))
        .and_then(|()| tmp.sync_data())
        .map_err(|source| WalError::io("write checkpoint", source))?;
    drop(tmp);
    fs::rename(&tmp_path, dir.join(CHECKPOINT_FILE))
        .map_err(|source| WalError::io("replace checkpoint", source))
}
