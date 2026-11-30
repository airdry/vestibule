//! Graceful `SIGTERM` shutdown: flips `/readyz` to `503` as soon as
//! shutdown starts, waits for in-flight `Ingestion Route` requests to
//! finish appending (within `shutdown_timeout`), then flushes plus
//! `fsync`s the `Ingestion Queue` and its checkpoint before the process
//! exits with code `0` — through the injectable [`ProcessExit`] seam, so
//! the process-lifetime decision stays at the composition root.
//!
//! Pingora broadcasts the shutdown event to every service at once, with no
//! ordering between "the Data Plane stopped accepting" and "this service
//! ran its sync". Its own drain window cannot be leaned on either
//! (`pingora-core` `Server::run`): the broadcast is followed by an
//! uninterruptible `thread::sleep(grace_period_seconds)` and then a
//! `Runtime::shutdown_timeout` that simply drops still-running async
//! tasks. So the drain is owned here: the Data Plane counts in-flight
//! ingestion requests, this module waits for the count to reach zero or
//! the `shutdown_timeout` deadline — whichever comes first — syncs, and
//! terminates the process through the injected [`ProcessExit`] so the exit
//! never waits for the grace sleep.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use pingora::server::ShutdownWatch;
use pingora::services::background::BackgroundService;

use crate::config::SharedSettings;
use crate::wal::Wal;
use crate::wal::lock_wal;

/// Whether the process is draining, plus how many `Ingestion Route`
/// requests are still appending in the Data Plane.
#[derive(Clone)]
pub struct ShutdownFlag {
    draining: Arc<AtomicBool>,
    in_flight: Arc<AtomicUsize>,
}

impl ShutdownFlag {
    pub fn new() -> Self {
        Self {
            draining: Arc::new(AtomicBool::new(false)),
            in_flight: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// `true` once graceful shutdown has started.
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    /// Marks one `Ingestion Route` request as in flight; the returned
    /// guard must be held until the request has finished appending to the
    /// `Ingestion Queue`.
    pub fn track_ingestion(&self) -> IngestionGuard {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        IngestionGuard(Arc::clone(&self.in_flight))
    }

    /// The number of in-flight `Ingestion Route` requests.
    fn in_flight_ingestion(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }
}

impl Default for ShutdownFlag {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII guard of one in-flight `Ingestion Route` request: dropping it
/// lets the shutdown flusher see that the request has quiesced.
pub struct IngestionGuard(Arc<AtomicUsize>);

impl Drop for IngestionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Flips the [`ShutdownFlag`] as soon as Pingora broadcasts shutdown.
pub struct ReadinessDrainer {
    flag: ShutdownFlag,
}

impl ReadinessDrainer {
    pub fn new(flag: ShutdownFlag) -> Self {
        Self { flag }
    }
}

#[async_trait]
impl BackgroundService for ReadinessDrainer {
    async fn start(&self, mut shutdown: ShutdownWatch) {
        if shutdown.changed().await.is_ok() {
            self.flag.draining.store(true, Ordering::Release);
            crate::log_info!(
                "shutdown",
                "readiness flipped to draining (/readyz answers 503)"
            );
        }
    }
}

/// How often the final sync re-checks the in-flight counter.
const QUIESCE_POLL: Duration = Duration::from_millis(10);

/// Terminates the process after the final sync. An injectable seam so the
/// process-lifetime decision stays at the composition root: production
/// wires the exit impl in `app.rs`, tests record the exit code instead of
/// killing the test process.
pub trait ProcessExit: Send + Sync {
    /// Exits with the given code. The production implementation never
    /// returns; test doubles may.
    fn exit(&self, code: i32);
}

/// Flushes and `fsync`s the `Ingestion Queue` before exit: waits until
/// every in-flight `Ingestion Route` request has finished appending — or
/// the `shutdown_timeout` deadline expires, whichever comes first — then
/// durably syncs whatever they wrote and terminates the process with code
/// `0`. The deadline is read from the hot-reloadable Runtime Settings
/// snapshot when the shutdown broadcast arrives, so a reloaded
/// `server.shutdown_timeout` bounds the next drain.
pub struct WalFlusher {
    wal: Arc<Mutex<Wal>>,
    shutdown: ShutdownFlag,
    settings: SharedSettings,
    exit: Arc<dyn ProcessExit>,
}

impl WalFlusher {
    pub fn new(
        wal: Arc<Mutex<Wal>>,
        shutdown: ShutdownFlag,
        settings: SharedSettings,
        exit: Arc<dyn ProcessExit>,
    ) -> Self {
        Self {
            wal,
            shutdown,
            settings,
            exit,
        }
    }

    /// Waits until no `Ingestion Route` request is still appending, or the
    /// shutdown deadline expires — whichever comes first.
    async fn wait_for_ingestion_to_quiesce(&self) {
        let timeout = self.settings.load().shutdown_timeout;
        let deadline = Instant::now() + timeout;
        while self.shutdown.in_flight_ingestion() > 0 {
            if Instant::now() >= deadline {
                crate::log_warn!(
                    "shutdown",
                    "shutdown deadline ({timeout:?}) expired with {} in-flight ingestion \
                     request(s); syncing the ingestion queue anyway",
                    self.shutdown.in_flight_ingestion()
                );
                return;
            }
            tokio::time::sleep(QUIESCE_POLL).await;
        }
    }
}

#[async_trait]
impl BackgroundService for WalFlusher {
    async fn start(&self, mut shutdown: ShutdownWatch) {
        if shutdown.changed().await.is_ok() {
            self.wait_for_ingestion_to_quiesce().await;
            if let Err(error) = lock_wal(&self.wal).sync() {
                crate::log_error!("shutdown", "failed to sync the ingestion queue: {error}");
            }
            crate::log_info!("shutdown", "ingestion queue synced; exiting");
            // Pingora's grace period is an uninterruptible sleep followed
            // by a runtime teardown that drops async tasks; exiting here
            // keeps a quiesced process prompt and still exits `0` when the
            // deadline cut the drain short. The process-lifetime decision
            // itself lives at the composition root (`app.rs`).
            self.exit.exit(0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Duration;

    use crate::clock::SystemClock;
    use crate::config::{Config, FsyncMode, QueueSettings, shared_settings};
    use crate::wal::test_support::open_recording_syncs;

    /// Records every exit call in the shared event log instead of killing
    /// the test process.
    struct RecordingExit {
        events: Arc<Mutex<Vec<String>>>,
    }

    impl ProcessExit for RecordingExit {
        fn exit(&self, code: i32) {
            self.events
                .lock()
                .expect("event log poisoned")
                .push(format!("exit {code}"));
        }
    }

    fn queue_settings(dir: &std::path::Path, fsync_mode: FsyncMode) -> QueueSettings {
        QueueSettings {
            dir: dir.to_path_buf(),
            max_bytes: 1024 * 1024,
            segment_size_bytes: 1024 * 1024,
            max_age: Duration::from_secs(3600),
            overflow_policy: crate::config::OverflowPolicy::DropOldest,
            fsync_mode,
            fsync_interval: Duration::from_millis(200),
            max_frame_bytes: 64 * 1024,
        }
    }

    /// A flusher over a real single-segment WAL whose syncs are recorded in
    /// the shared event log, plus the tempdir keeping the queue alive.
    struct TestFlusher {
        flusher: Arc<WalFlusher>,
        wal: Arc<Mutex<Wal>>,
        events: Arc<Mutex<Vec<String>>>,
        _dir: tempfile::TempDir,
    }

    /// Builds a flusher with the given `shutdown_timeout`, a buffered WAL
    /// (so only the flusher's final sync reaches the event log) and a
    /// recording exit double.
    fn flusher_with_shutdown_timeout(shutdown_timeout: Duration) -> TestFlusher {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let events = Arc::new(Mutex::new(Vec::new()));
        let wal = open_recording_syncs(
            dir.path(),
            &queue_settings(dir.path(), FsyncMode::Buffered),
            Arc::new(SystemClock),
            Arc::clone(&events),
        );
        let yaml = format!(
            "server:\n\
             \x20 data_plane_addr: \"127.0.0.1:0\"\n\
             \x20 admin_addr: \"127.0.0.1:0\"\n\
             \x20 shutdown_timeout: \"{}\"\n\
             upstream:\n\
             \x20 url: \"http://127.0.0.1:1\"\n\
             queue:\n\
             \x20 dir: \"/tmp/unused\"\n",
            format_duration(shutdown_timeout)
        );
        let config = Config::from_str(&yaml, "<test config>").expect("parse test config");
        let wal = Arc::new(Mutex::new(wal));
        let flusher = Arc::new(WalFlusher::new(
            Arc::clone(&wal),
            ShutdownFlag::new(),
            shared_settings(&config),
            Arc::new(RecordingExit {
                events: Arc::clone(&events),
            }) as Arc<dyn ProcessExit>,
        ));
        TestFlusher {
            flusher,
            wal,
            events,
            _dir: dir,
        }
    }

    /// Formats a `Duration` the way the YAML parser accepts it.
    fn format_duration(duration: Duration) -> String {
        let millis = duration.as_millis();
        if millis.is_multiple_of(1000) {
            format!("{}s", millis / 1000)
        } else {
            format!("{millis}ms")
        }
    }

    /// Broadcasts shutdown to the flusher's `BackgroundService::start` and
    /// waits until it returns (the recording exit does not kill the task).
    async fn run_on_shutdown(flusher: &Arc<WalFlusher>) {
        let (sender, receiver) = tokio::sync::watch::channel(false);
        let owned = Arc::clone(flusher);
        let task = tokio::spawn(async move { owned.start(receiver).await });
        sender.send(true).expect("send shutdown");
        task.await.expect("flusher task");
    }

    fn events_of(test: &TestFlusher) -> Vec<String> {
        test.events.lock().expect("event log poisoned").clone()
    }

    #[tokio::test]
    async fn exit_happens_after_the_final_sync_once_ingestion_quiesces() {
        let test = flusher_with_shutdown_timeout(Duration::from_secs(60));
        let guard = test.flusher.shutdown.track_ingestion();
        lock_wal(&test.wal)
            .append("/api/1/envelope/", "public", b"payload")
            .expect("append record");

        let (sender, receiver) = tokio::sync::watch::channel(false);
        let owned = Arc::clone(&test.flusher);
        let task = tokio::spawn(async move { owned.start(receiver).await });
        sender.send(true).expect("send shutdown");

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            events_of(&test).is_empty(),
            "the flusher must wait for the in-flight request instead of exiting: {:?}",
            events_of(&test)
        );

        drop(guard);
        task.await.expect("flusher task");

        assert_eq!(
            events_of(&test),
            vec!["sync".to_string(), "exit 0".to_string()],
            "the final sync must happen before the exit, with exit code 0"
        );
    }

    #[tokio::test]
    async fn a_quiesced_process_exits_without_waiting_for_the_deadline() {
        let test = flusher_with_shutdown_timeout(Duration::from_secs(60));

        let started = std::time::Instant::now();
        run_on_shutdown(&test.flusher).await;
        let elapsed = started.elapsed();

        assert_eq!(
            events_of(&test),
            vec!["sync".to_string(), "exit 0".to_string()],
            "a quiesced process must still sync and exit with code 0"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "the exit must not wait for the 60s deadline, took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn the_deadline_still_syncs_and_exits_with_code_zero() {
        let test = flusher_with_shutdown_timeout(Duration::from_millis(50));
        let _guard = test.flusher.shutdown.track_ingestion();

        run_on_shutdown(&test.flusher).await;

        assert_eq!(
            events_of(&test),
            vec!["sync".to_string(), "exit 0".to_string()],
            "the deadline path must sync and exit with code 0 even with an \
             in-flight request"
        );
    }
}
