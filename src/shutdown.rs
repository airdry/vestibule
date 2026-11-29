//! Graceful `SIGTERM` shutdown: flips `/readyz` to `503` as soon as
//! shutdown starts, waits for in-flight `Ingestion Route` requests to
//! finish appending (within `shutdown_timeout`), then flushes plus
//! `fsync`s the `Ingestion Queue` and its checkpoint before the process
//! exits with code `0`.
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
//! terminates the process itself so the exit never waits for the grace
//! sleep.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use pingora::server::ShutdownWatch;
use pingora::services::background::BackgroundService;

use crate::config::SharedSettings;
use crate::ingestion::lock_wal;
use crate::wal::Wal;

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
}

impl WalFlusher {
    pub fn new(wal: Arc<Mutex<Wal>>, shutdown: ShutdownFlag, settings: SharedSettings) -> Self {
        Self {
            wal,
            shutdown,
            settings,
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
            // deadline cut the drain short.
            std::process::exit(0);
        }
    }
}
