//! Composition root: wires the configuration, the reload manager, the
//! Data Plane, the Admin Plane, and the background services into a single
//! Pingora `Server`.
//!
//! Both `main` and the integration-test harness go through [`run`], so the
//! production binary and the service under test behave identically.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use pingora::prelude::*;
use pingora::proxy::http_proxy_service_with_name;
use pingora::server::configuration::ServerConf;

use crate::admin_plane::{AdminPlane, StatusReport};
use crate::clock::SystemClock;
use crate::config::{Config, FsyncMode, shared_settings};
use crate::data_plane::DataPlaneProxy;
use crate::delivery::{DeliveryPool, DeliveryPoolError, RetryPolicy};
use crate::health::{HealthProber, HealthProberError, UpstreamHealthTracker};
use crate::ingestion::IngestionPipeline;
use crate::logging;
use crate::metrics::Metrics;
use crate::rate_limit::RateLimiter;
use crate::reload::{ConfigWatcher, ReloadManager, SighupReloader};
use crate::shutdown::{ProcessExit, ShutdownFlag, WalFlusher};
use crate::wal::lock_wal;
use crate::wal::{Wal, WalError};

/// Pingora's grace period: an uninterruptible sleep that keeps the
/// runtimes alive after the shutdown broadcast. It must outlast the whole
/// drain (the hot-reloadable `shutdown_timeout` quiesce wait plus the
/// final sync), so it is a fixed generous ceiling rather than a value
/// derived from the startup config: a reloaded `shutdown_timeout` can grow
/// after startup. The `WalFlusher` terminates the process through the
/// injected [`crate::shutdown::ProcessExit`] once the sync
/// is done, so the ceiling never delays a quiesced exit; a hung drain is
/// bounded by the orchestrator's own termination grace period.
const GRACE_PERIOD_SECONDS: u64 = 60 * 60;

/// The production exit: terminates the OS process immediately, skipping
/// the destructors of every other service. Deliberate (ticket 23):
/// Pingora's grace period is an uninterruptible sleep followed by a
/// runtime teardown that drops async tasks, so exiting right after the
/// final sync keeps a quiesced process prompt and still exits `0` when
/// the deadline cut the drain short. Living here keeps the
/// process-lifetime decision at the composition root.
#[derive(Debug, Default, Clone, Copy)]
struct SystemExit;

impl ProcessExit for SystemExit {
    fn exit(&self, code: i32) {
        std::process::exit(code);
    }
}

/// Errors while assembling or starting the server.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("failed to build the health prober: {0}")]
    ProberInit(#[from] HealthProberError),
    #[error("failed to build the delivery worker pool: {0}")]
    DeliveryInit(#[from] DeliveryPoolError),
    #[error("failed to open the ingestion queue: {0}")]
    QueueInit(#[from] WalError),
}

/// Runs the service on both planes until the process exits.
///
/// `config_path` is the YAML file watched for hot-reloads (`SIGHUP`, the
/// Admin Plane `POST /reload`, and filesystem changes all go through the
/// same reload manager).
///
/// # Errors
///
/// Returns an [`AppError`] when the Pingora server cannot be initialized or
/// the `Ingestion Queue` cannot be opened. Once the server is running, this
/// function never returns.
pub fn run(config: Config, config_path: PathBuf) -> Result<Infallible, AppError> {
    let shutdown_flag = ShutdownFlag::new();
    let mut server = Server::new_with_opt_and_conf(
        None,
        ServerConf {
            grace_period_seconds: Some(GRACE_PERIOD_SECONDS),
            ..ServerConf::default()
        },
    );
    server.bootstrap();

    let wal = Wal::open(&config.queue.dir, &config.queue, Arc::new(SystemClock))
        .map_err(AppError::QueueInit)?;
    let wal = Arc::new(Mutex::new(wal));

    // The shared hot-reloadable settings snapshot, swapped by the reload
    // manager and read by every hot-path consumer.
    let shared = shared_settings(&config);
    logging::init(Arc::clone(&shared));
    let metrics = Arc::new(Metrics::new());
    let manager = Arc::new(ReloadManager::new(
        config_path,
        &config,
        Arc::clone(&shared),
    ));

    let rate_limiter = Arc::new(RateLimiter::new(Arc::new(SystemClock), Arc::clone(&shared)));
    let ingestion = IngestionPipeline::new(
        Arc::clone(&wal),
        Arc::clone(&rate_limiter),
        Arc::clone(&shared),
        Arc::clone(&metrics),
    );

    let health_tracker = Arc::new(UpstreamHealthTracker::new(Arc::clone(&shared)));

    let mut data_plane = http_proxy_service_with_name(
        &server.configuration,
        DataPlaneProxy::new(
            config.upstream.clone(),
            ingestion,
            Arc::clone(&metrics),
            Arc::clone(&shared),
            shutdown_flag.clone(),
        ),
        "Data Plane",
    );
    data_plane.add_tcp(&config.server.data_plane_addr.to_string());

    let status = Arc::new(StatusReport::new(
        Arc::clone(&health_tracker),
        Arc::clone(&wal),
        &config,
        Arc::clone(&manager),
        Arc::clone(&metrics),
    ));
    let mut admin_plane = http_proxy_service_with_name(
        &server.configuration,
        AdminPlane::new(status, Arc::clone(&manager), shutdown_flag.clone()),
        "Admin Plane",
    );
    admin_plane.add_tcp(&config.server.admin_addr.to_string());

    let prober = HealthProber::new(
        config.upstream.clone(),
        Arc::clone(&shared),
        Arc::clone(&health_tracker),
    )
    .map_err(AppError::ProberInit)?;
    server.add_service(background_service("Health Prober", prober));

    let delivery_worker = DeliveryPool::new(
        Arc::clone(&wal),
        config.upstream.clone(),
        RetryPolicy::default(),
        Arc::clone(&shared),
        health_tracker,
        Arc::clone(&metrics),
    )
    .map_err(AppError::DeliveryInit)?;
    server.add_service(background_service("Delivery Worker", delivery_worker));

    if config.queue.fsync_mode == FsyncMode::Periodic {
        server.add_service(background_service(
            "Periodic Fsync",
            FsyncWorker::new(Arc::clone(&wal), config.queue.fsync_interval),
        ));
    }

    server.add_service(background_service(
        "Config Watcher",
        ConfigWatcher::new(Arc::clone(&manager)),
    ));
    server.add_service(background_service(
        "SIGHUP Reloader",
        SighupReloader::new(Arc::clone(&manager)),
    ));
    server.add_service(background_service(
        "Readiness Drainer",
        crate::shutdown::ReadinessDrainer::new(shutdown_flag.clone()),
    ));
    server.add_service(background_service(
        "WAL Flusher",
        WalFlusher::new(
            Arc::clone(&wal),
            shutdown_flag,
            Arc::clone(&shared),
            Arc::new(SystemExit),
        ),
    ));

    server.add_service(data_plane);
    server.add_service(admin_plane);

    server.run_forever()
}

/// Periodically fsyncs the `Ingestion Queue` while the server runs.
struct FsyncWorker {
    wal: Arc<Mutex<Wal>>,
    interval: Duration,
}

impl FsyncWorker {
    fn new(wal: Arc<Mutex<Wal>>, interval: Duration) -> Self {
        Self { wal, interval }
    }
}

#[async_trait]
impl pingora::services::background::BackgroundService for FsyncWorker {
    async fn start(&self, mut shutdown: pingora::server::ShutdownWatch) {
        loop {
            tokio::select! {
                _ = shutdown.changed() => return,
                _ = tokio::time::sleep(self.interval) => {}
            }
            if let Err(error) = lock_wal(&self.wal).sync() {
                crate::log_error!("fsync", "failed to sync the ingestion queue: {error}");
            }
        }
    }
}
