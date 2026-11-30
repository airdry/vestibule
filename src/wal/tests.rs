//! Unit tests for the segmented disk WAL.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use super::frame::{read_frame_at, segment_path};
use super::*;
use crate::config::QueueSettings;

/// A controllable clock for deterministic TTL tests.
struct MockClock {
    now_unix_ms: Mutex<u64>,
}

impl MockClock {
    fn new(start_unix_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            now_unix_ms: Mutex::new(start_unix_ms),
        })
    }

    fn advance_ms(&self, millis: u64) {
        *self.now_unix_ms.lock().expect("lock clock") += millis;
    }
}

impl Clock for MockClock {
    fn now_unix_ms(&self) -> u64 {
        *self.now_unix_ms.lock().expect("lock clock")
    }
}

fn test_settings(dir: &Path) -> QueueSettings {
    QueueSettings {
        dir: dir.to_path_buf(),
        max_bytes: 1024 * 1024,
        segment_size_bytes: 1024 * 1024,
        max_age: std::time::Duration::from_secs(3600),
        overflow_policy: crate::config::OverflowPolicy::DropOldest,
        fsync_mode: crate::config::FsyncMode::EveryWrite,
        fsync_interval: std::time::Duration::from_millis(200),
        max_frame_bytes: 64 * 1024,
    }
}

fn tempdir() -> PathBuf {
    tempfile::TempDir::new().expect("create tempdir").keep()
}

fn record_body(index: usize) -> Vec<u8> {
    format!("body-{index}").into_bytes()
}

fn append_record(wal: &mut Wal, index: usize) {
    wal.append(
        &format!("/api/{index}/envelope/"),
        &format!("auth-{index}"),
        &record_body(index),
    )
    .expect("append record");
}

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .expect("read wal dir")
        .map(|entry| entry.expect("dir entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .collect();
    files.sort();
    files
}

#[test]
fn utilization_reports_pending_bytes_segments_and_oldest_age() {
    let dir = tempdir();
    let clock = MockClock::new(1_000);
    let mut wal = Wal::open(&dir, &test_settings(&dir), clock.clone()).expect("open wal");
    append_record(&mut wal, 1);
    clock.advance_ms(5_000);
    append_record(&mut wal, 2);

    let before = wal.utilization().expect("read queue utilization");
    assert_eq!(before.segments, 1, "both records share one segment");
    assert_eq!(
        before.oldest_entry_age,
        Some(std::time::Duration::from_millis(5_000)),
        "the age is measured from the oldest pending record"
    );
    assert!(before.pending_bytes > 0);

    // Committing the first record leaves only the second one pending.
    let first = wal.next_record().expect("read record").expect("record");
    wal.commit(first.position).expect("commit record");
    let after = wal.utilization().expect("read queue utilization");
    assert!(
        after.pending_bytes < before.pending_bytes,
        "committed bytes no longer count as pending"
    );
    assert_eq!(
        after.oldest_entry_age,
        Some(std::time::Duration::ZERO),
        "the oldest pending record was enqueued at the current mock time"
    );
}

#[test]
fn utilization_of_a_drained_queue_has_no_oldest_entry() {
    let dir = tempdir();
    let wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");

    let drained = wal.utilization().expect("read queue utilization");
    assert_eq!(drained.pending_bytes, 0);
    assert_eq!(drained.segments, 1, "the active segment file exists");
    assert_eq!(drained.oldest_entry_age, None);
}

#[test]
fn appended_records_round_trip_after_reopen() {
    let dir = tempdir();
    let clock = MockClock::new(1_000);

    let mut wal = Wal::open(&dir, &test_settings(&dir), clock).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);
    drop(wal);

    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    let first = wal
        .next_record()
        .expect("read first")
        .expect("first record");
    assert_eq!(first.record.route, "/api/1/envelope/");
    assert_eq!(first.record.auth, "auth-1");
    assert_eq!(first.record.body, record_body(1));
    wal.commit(first.position).expect("commit first");

    let second = wal
        .next_record()
        .expect("read second")
        .expect("second record");
    assert_eq!(second.record.body, record_body(2));
    wal.commit(second.position).expect("commit second");

    assert!(wal.next_record().expect("read drained").is_none());
}

#[test]
fn rotates_segments_at_segment_size() {
    let dir = tempdir();
    let mut settings = test_settings(&dir);
    settings.segment_size_bytes = 128;

    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("open wal");
    for index in 1..=10 {
        append_record(&mut wal, index);
    }

    assert!(
        segment_files(&dir).len() > 1,
        "expected several segments, got {:?}",
        segment_files(&dir)
    );

    drop(wal);
    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("reopen wal");
    for index in 1..=10 {
        let pending = wal.next_record().expect("read").expect("pending record");
        assert_eq!(pending.record.body, record_body(index));
        wal.commit(pending.position).expect("commit");
    }
}

#[test]
fn recovers_from_crash_truncated_tail() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);
    drop(wal);

    // Simulate a crash mid-write: chop some bytes off the last segment.
    let segment = &segment_files(&dir)[0];
    let full_len = std::fs::metadata(segment).expect("segment metadata").len();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(segment)
        .expect("open segment");
    file.set_len(full_len - 5).expect("truncate segment");
    drop(file);

    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    let pending = wal
        .next_record()
        .expect("read")
        .expect("first record survives");
    assert_eq!(pending.record.body, record_body(1));
    wal.commit(pending.position).expect("commit");
    assert!(wal.next_record().expect("read truncated").is_none());

    // New appends work after recovery.
    append_record(&mut wal, 3);
    let pending = wal
        .next_record()
        .expect("read")
        .expect("record after recovery");
    assert_eq!(pending.record.body, record_body(3));
}

#[test]
fn recovers_from_crc_corrupted_tail_frame() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);
    drop(wal);

    // Corrupt the payload of the last frame (flip a byte near the end).
    let segment = &segment_files(&dir)[0];
    let full_len = std::fs::metadata(segment).expect("segment metadata").len() as usize;
    let mut bytes = std::fs::read(segment).expect("read segment");
    bytes[full_len - 1] ^= 0xff;
    std::fs::write(segment, bytes).expect("write corrupted segment");

    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    let pending = wal
        .next_record()
        .expect("read")
        .expect("first record survives");
    assert_eq!(pending.record.body, record_body(1));
    wal.commit(pending.position).expect("commit");
    assert!(wal.next_record().expect("read corrupted").is_none());
}

#[test]
fn drop_oldest_evicts_closed_segments_and_advances_cursor() {
    let dir = tempdir();
    let mut settings = test_settings(&dir);
    settings.segment_size_bytes = 200;
    settings.max_bytes = 300;

    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("open wal");
    for index in 1..=8 {
        append_record(&mut wal, index);
    }

    let total: u64 = segment_files(&dir)
        .iter()
        .map(|path| std::fs::metadata(path).expect("metadata").len())
        .sum();
    assert!(
        total <= settings.max_bytes + settings.segment_size_bytes,
        "wal size {total} exceeds the drop_oldest budget"
    );

    // The consumer cursor must start after the evicted oldest segment:
    // the freshest records remain readable in order, and eviction did
    // happen (some of the oldest records are gone).
    let all_bodies: Vec<Vec<u8>> = (1..=8).map(record_body).collect();
    let mut seen = Vec::new();
    while let Some(pending) = wal.next_record().expect("read") {
        seen.push(pending.record.body);
        wal.commit(pending.position).expect("commit");
    }
    assert!(!seen.is_empty(), "at least the newest records must survive");
    assert!(
        seen.len() < all_bodies.len(),
        "expected drop_oldest to evict some records, all {seen:?} survived"
    );
    assert_eq!(
        seen,
        all_bodies[all_bodies.len() - seen.len()..],
        "surviving records must be the freshest ones in order"
    );
}

#[test]
fn drop_oldest_advances_cursor_to_next_surviving_segment() {
    let dir = tempdir();
    let mut settings = test_settings(&dir);
    settings.segment_size_bytes = 200;
    settings.max_bytes = 500;

    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("open wal");
    for index in 1..=8 {
        append_record(&mut wal, index);
    }
    // Three segments on disk: 1 (records 1-3), 2 (records 4-6) and
    // the active segment 3 (records 7-8).
    assert_eq!(segment_files(&dir).len(), 3, "expected three segments");

    // Claim and commit every record of the oldest segment so the
    // consumer cursor sits at the end of segment 1.
    for _ in 0..3 {
        let pending = wal.next_record().expect("read").expect("queued record");
        wal.commit(pending.position).expect("commit");
    }

    // Overflow the budget: segment 1 is evicted while segments 2 and
    // 3 still hold undelivered records.
    for index in 9..=11 {
        append_record(&mut wal, index);
    }
    assert_eq!(
        segment_files(&dir).len(),
        3,
        "segment 1 evicted, segments 2, 3 and the active one remain"
    );
    assert_eq!(
        wal.drops().evicted,
        3,
        "only the evicted segment's records count as dropped"
    );

    // Every record of the surviving segments must still be delivered,
    // in order — none may be silently skipped by the eviction.
    let mut seen = Vec::new();
    while let Some(pending) = wal.next_record().expect("read") {
        seen.push(pending.record.body);
        wal.commit(pending.position).expect("commit");
    }
    let expected: Vec<Vec<u8>> = (4..=11).map(record_body).collect();
    assert_eq!(
        seen, expected,
        "records of surviving segments must be delivered in order"
    );
}

#[test]
fn skips_records_older_than_max_age_ttl() {
    let dir = tempdir();
    let mut settings = test_settings(&dir);
    settings.max_age = std::time::Duration::from_secs(60);

    let clock = MockClock::new(1_000);
    let mut wal = Wal::open(&dir, &settings, Arc::clone(&clock) as _).expect("open wal");
    append_record(&mut wal, 1);

    // Fresh record is returned.
    let pending = wal.next_record().expect("read").expect("fresh record");
    assert_eq!(pending.record.body, record_body(1));
    wal.commit(pending.position).expect("commit");

    // Expire the queue, then append a fresh record after the expiry.
    clock.advance_ms(61_000);
    append_record(&mut wal, 2);
    let pending = wal
        .next_record()
        .expect("read")
        .expect("record after expiry");
    assert_eq!(pending.record.body, record_body(2));
    wal.commit(pending.position).expect("commit");

    // Now let every remaining record go stale: nothing is delivered.
    append_record(&mut wal, 3);
    clock.advance_ms(61_000);
    assert!(wal.next_record().expect("read").is_none());

    // And the queue keeps accepting fresh records after the stale skip.
    append_record(&mut wal, 4);
    let pending = wal
        .next_record()
        .expect("read")
        .expect("fresh record after skip");
    assert_eq!(pending.record.body, record_body(4));

    // The stale skip is not durably committed: an uncommitted claim of
    // record 4 replays after a reopen, and record 3 is skipped again
    // (still expired) without resurfacing.
    drop(wal);
    let mut wal = Wal::open(&dir, &settings, Arc::clone(&clock) as _).expect("reopen");
    let replayed = wal.next_record().expect("read").expect("replay");
    assert_eq!(replayed.record.body, record_body(4));
}

#[test]
fn persists_checkpoint_across_reopen() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);

    let pending = wal.next_record().expect("read").expect("first record");
    wal.commit(pending.position).expect("commit");
    drop(wal);

    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    let pending = wal.next_record().expect("read").expect("second record");
    assert_eq!(pending.record.body, record_body(2));
    wal.commit(pending.position).expect("commit");
    assert!(wal.next_record().expect("read").is_none());
}

/// Flips the last byte of the `frame_index`-th frame (0-based) of the
/// segment, so its checksum no longer matches.
fn corrupt_last_byte_of_frame(dir: &Path, segment_id: u64, frame_index: usize) {
    let path = segment_path(dir, segment_id);
    let mut file = std::fs::File::open(&path).expect("open segment to corrupt a frame");
    let size = file.metadata().expect("segment metadata").len();
    let mut offset = 0usize;
    let mut span = 0usize;
    for index in 0..=frame_index {
        let frame = read_frame_at(&mut file, offset as u64, size, u64::MAX)
            .expect("read frame while locating the corruption target")
            .expect("frame exists");
        span = frame.len;
        if index < frame_index {
            offset += span;
        }
    }
    let mut bytes = std::fs::read(&path).expect("read segment bytes");
    bytes[offset + span - 1] ^= 0xff;
    std::fs::write(&path, bytes).expect("write corrupted segment");
}

/// Overwrites the 4-byte length prefix of the `frame_index`-th frame
/// (0-based) of the segment with `value`, simulating a corrupted length
/// field (the frame header itself stays readable).
fn overwrite_length_prefix(dir: &Path, segment_id: u64, frame_index: usize, value: u32) {
    let path = segment_path(dir, segment_id);
    let mut file = std::fs::File::open(&path).expect("open segment to corrupt a length");
    let size = file.metadata().expect("segment metadata").len();
    let mut offset = 0usize;
    for index in 0..=frame_index {
        let frame = read_frame_at(&mut file, offset as u64, size, u64::MAX)
            .expect("read frame while locating the corruption target")
            .expect("frame exists");
        if index < frame_index {
            offset += frame.len;
        }
    }
    let mut bytes = std::fs::read(&path).expect("read segment bytes");
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
    std::fs::write(&path, bytes).expect("write corrupted segment");
}

#[test]
fn a_length_prefix_running_past_the_file_is_a_torn_tail() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);
    append_record(&mut wal, 3);
    drop(wal);

    // The length prefix now claims ~4 GiB while the segment holds three
    // small frames: the frame must be classified as a torn tail from the
    // header alone, without allocating the declared length.
    overwrite_length_prefix(&dir, 1, 1, u32::MAX);

    // Recovery truncates the torn tail: record 1 survives, records 2
    // and 3 are gone (torn tails are not counted as drops, matching the
    // existing tail-truncation policy).
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    let first = wal.next_record().expect("read").expect("record 1");
    assert_eq!(first.record.body, record_body(1));
    wal.commit(first.position).expect("commit");
    assert!(
        wal.next_record().expect("read").is_none(),
        "the torn tail must end the segment"
    );
    assert_eq!(wal.drops().corrupt, 0, "a torn tail is not a corrupt frame");
    let utilization = wal.utilization().expect("read queue utilization");
    assert_eq!(utilization.pending_items, 0);
}

#[test]
fn a_length_above_the_cap_is_corrupt_without_allocating_and_skips_to_the_next_frame() {
    let dir = tempdir();
    let mut settings = test_settings(&dir);
    // A cap far below the frame size would make every frame corrupt;
    // 64 bytes sits above one 52-byte frame and below the crafted span.
    settings.max_frame_bytes = 64;
    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("open wal");
    for index in 1..=5 {
        append_record(&mut wal, index);
    }
    drop(wal);

    // The crafted length (96) fits inside the file (span 104 = exactly
    // two frames) but exceeds the 64-byte cap: classified as corrupt
    // from the header alone, skipped by its declared span, and the scan
    // resumes on a real frame boundary.
    overwrite_length_prefix(&dir, 1, 0, 96);

    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("reopen wal");
    assert_eq!(
        wal.drops().corrupt,
        1,
        "the over-cap frame counts as one corrupt drop"
    );
    for index in 3..=5 {
        let pending = wal.next_record().expect("read").expect("record");
        assert_eq!(pending.record.body, record_body(index));
        wal.commit(pending.position).expect("commit");
    }
    assert!(wal.next_record().expect("read").is_none());
}

#[test]
fn excision_shifts_a_larger_than_chunk_tail_in_chunks() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    // ~104 KiB of frames: the tail behind the excised frame spans more
    // than one 64 KiB chunk.
    for index in 1..=2000 {
        append_record(&mut wal, index);
    }
    drop(wal);

    corrupt_last_byte_of_frame(&dir, 1, 0);

    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    assert_eq!(
        wal.drops().corrupt,
        1,
        "the corrupt frame is excised and counted"
    );
    for index in 2..=2000 {
        let pending = wal.next_record().expect("read").expect("record");
        assert_eq!(pending.record.body, record_body(index));
        wal.commit(pending.position).expect("commit");
    }
    assert!(wal.next_record().expect("read").is_none());
}

#[test]
fn skips_a_mid_segment_corrupt_frame_and_delivers_the_records_after_it() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);
    append_record(&mut wal, 3);
    drop(wal);

    // Corrupt the middle frame: the frame is fully present but its
    // checksum no longer matches.
    corrupt_last_byte_of_frame(&dir, 1, 1);

    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    assert_eq!(
        wal.drops().corrupt,
        1,
        "recovery must count the corrupt frame it skipped"
    );

    // Records before and after the corrupt frame stay deliverable.
    let first = wal.next_record().expect("read").expect("record 1");
    assert_eq!(first.record.body, record_body(1));
    wal.commit(first.position).expect("commit");

    let third = wal
        .next_record()
        .expect("read")
        .expect("record 3 after the corrupt frame");
    assert_eq!(third.record.body, record_body(3));
    wal.commit(third.position).expect("commit");

    assert!(
        wal.next_record().expect("read drained").is_none(),
        "no record may be stranded behind the corrupt frame"
    );
    assert_eq!(
        wal.drops().corrupt,
        1,
        "the corrupt frame must be counted exactly once (recovery, not the live scan)"
    );
}

#[test]
fn utilization_skips_a_mid_segment_corrupt_frame() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);
    append_record(&mut wal, 3);
    drop(wal);

    corrupt_last_byte_of_frame(&dir, 1, 1);

    let wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    let utilization = wal.utilization().expect("read queue utilization");
    assert_eq!(
        utilization.pending_items, 2,
        "only the valid records count as pending"
    );
}

#[test]
fn eviction_counts_the_valid_records_of_a_segment_with_a_corrupt_frame() {
    let dir = tempdir();
    let mut settings = test_settings(&dir);
    // Three 52-byte frames fill segment 1 (156 bytes); record 4 rotates
    // into segment 2. `max_bytes` stays above the pre-corruption total
    // (208) so eviction only fires after the excision shrank segment 1.
    settings.segment_size_bytes = 180;
    settings.max_bytes = 210;

    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("open wal");
    for index in 1..=4 {
        append_record(&mut wal, index);
    }
    drop(wal);

    // Corrupt the middle frame of segment 1.
    corrupt_last_byte_of_frame(&dir, 1, 1);

    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("reopen wal");
    assert_eq!(wal.drops().corrupt, 1, "recovery counted the corrupt frame");

    // Overflow the budget: segment 1 (with the excised corrupt frame,
    // now holding records 1 and 3) is evicted.
    append_record(&mut wal, 5);
    append_record(&mut wal, 6);

    assert_eq!(
        wal.drops().evicted,
        2,
        "both valid records of the evicted segment count as dropped"
    );
    assert_eq!(
        wal.drops().corrupt,
        1,
        "the corrupt frame must not be counted a second time by the eviction"
    );
}

/// A segment writer that can be told to fail the next write partway
/// through (simulating an `ENOSPC` mid-`write_all`).
struct FaultyWriter {
    inner: File,
    /// When `Some(n)`, the next write succeeds for its first `n` bytes
    /// and then fails (one shot).
    fault: Arc<Mutex<Option<usize>>>,
}

impl SegmentWriter for FaultyWriter {
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        let limit = self.fault.lock().expect("lock fault").take();
        match limit {
            Some(n) if n < buf.len() => {
                Write::write_all(&mut self.inner, &buf[..n])?;
                Err(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "injected short write",
                ))
            }
            _ => Write::write_all(&mut self.inner, buf),
        }
    }

    fn sync_data(&mut self) -> std::io::Result<()> {
        self.inner.sync_data()
    }

    fn set_len(&mut self, len: u64) -> std::io::Result<()> {
        self.inner.set_len(len)
    }
}

/// Opens a fresh single-segment WAL whose active segment is the given
/// writer (no recovery needed).
fn open_with_writer(
    dir: &Path,
    settings: &QueueSettings,
    clock: Arc<dyn Clock>,
    writer: Box<dyn SegmentWriter>,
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
        active_file: writer,
        active_size: 0,
        total_size: 0,
        checkpoint: Position::default(),
        scan_pos: Position::default(),
        dropped: QueueDrops::default(),
    }
}

#[test]
fn a_failed_append_rolls_back_and_later_appends_stay_readable() {
    let dir = tempdir();
    let settings = test_settings(&dir);
    let fault: Arc<Mutex<Option<usize>>> = Arc::new(Mutex::new(None));
    let mut wal = open_with_writer(
        &dir,
        &settings,
        MockClock::new(1_000),
        Box::new(FaultyWriter {
            inner: open_segment_file(&dir, 1).expect("open active segment"),
            fault: Arc::clone(&fault),
        }),
    );
    append_record(&mut wal, 1);

    // Inject a short write: 3 bytes land, then the write fails.
    *fault.lock().expect("lock fault") = Some(3);
    assert!(
        wal.append("/api/2/envelope/", "auth-2", &record_body(2))
            .is_err(),
        "the injected short write must fail the append"
    );
    *fault.lock().expect("lock fault") = None;

    // The next append must not be written after a torn frame.
    append_record(&mut wal, 3);
    drop(wal);

    let mut wal = Wal::open(&dir, &settings, MockClock::new(1_000)).expect("reopen wal");
    let first = wal.next_record().expect("read").expect("record 1");
    assert_eq!(first.record.body, record_body(1));
    wal.commit(first.position).expect("commit");
    let third = wal
        .next_record()
        .expect("read")
        .expect("record 3 after the failed append");
    assert_eq!(third.record.body, record_body(3));
    wal.commit(third.position).expect("commit");
    assert!(wal.next_record().expect("read drained").is_none());
    assert_eq!(
        wal.drops().corrupt,
        0,
        "the rollback must leave no torn frame behind"
    );
}

#[test]
fn appends_after_a_checkpoint_beyond_the_segment_end_stay_visible() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);
    append_record(&mut wal, 3);
    while let Some(pending) = wal.next_record().expect("read") {
        wal.commit(pending.position).expect("commit");
    }
    drop(wal);

    // Simulate a power loss that reverted the unfsynced tail: the
    // fsynced checkpoint now lies beyond the segment end.
    let segment = &segment_files(&dir)[0];
    let full_len = std::fs::metadata(segment).expect("segment metadata").len();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(segment)
        .expect("open segment");
    file.set_len(full_len - 10).expect("truncate segment tail");
    drop(file);

    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen wal");
    assert!(
        wal.next_record().expect("read").is_none(),
        "the lost tail is gone"
    );

    // New appends must land where the scan can see them.
    append_record(&mut wal, 4);
    let pending = wal
        .next_record()
        .expect("read")
        .expect("record 4 must be visible after the clamped recovery");
    assert_eq!(pending.record.body, record_body(4));
}

#[test]
fn claimed_records_replay_after_reopen_until_committed() {
    let dir = tempdir();
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("open wal");
    append_record(&mut wal, 1);
    append_record(&mut wal, 2);

    // Claims advance sequentially within one run, without committing.
    let first = wal.next_record().expect("read").expect("first claim");
    let second = wal.next_record().expect("read").expect("second claim");
    assert_eq!(first.record.body, record_body(1));
    assert_eq!(second.record.body, record_body(2));
    assert!(wal.next_record().expect("read drained").is_none());
    drop(wal);

    // At-least-once: uncommitted claims replay after a reopen.
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen");
    let replayed = wal.next_record().expect("read").expect("replay");
    assert_eq!(replayed.record.body, record_body(1));
    assert_eq!(replayed.position, first.position);
    wal.commit(replayed.position).expect("commit");

    let second = wal.next_record().expect("read").expect("second");
    assert_eq!(second.record.body, record_body(2));
    wal.commit(second.position).expect("commit");

    // Committed records never replay again.
    drop(wal);
    let mut wal = Wal::open(&dir, &test_settings(&dir), MockClock::new(1_000)).expect("reopen");
    assert!(wal.next_record().expect("read").is_none());
}
