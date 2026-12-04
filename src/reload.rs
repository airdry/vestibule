//! Config hot-reload: the reload manager (atomic [`RuntimeSettings`]
//! swaps) and its triggers — a file watcher with debouncing (two watches:
//! the config file's parent directory for atomic Kubernetes `ConfigMap`
//! symlink swaps, and the config file itself for in-place edits through
//! Docker single-file bind mounts) and `SIGHUP`; the Admin Plane's
//! `POST /reload` goes through the exact same [`ReloadManager::reload`]
//! path.
//!
//! Startup-only fields (`server` listen addresses, `queue.dir`) cannot be
//! applied after startup: changes are validated but only warned about,
//! while the previous runtime settings stay active when validation fails.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pingora::server::ShutdownWatch;
use pingora::services::background::BackgroundService;
use tokio::sync::mpsc;

use notify::Watcher;

use crate::config::{Config, SharedSettings, load_config};

/// Errors surfaced when starting the config file watcher.
#[derive(Debug, thiserror::Error)]
pub enum WatcherError {
    /// The `notify` watcher could not be created or registered.
    #[error("failed to watch the config directory: {0}")]
    Notify(#[from] notify::Error),
}

/// How long reload triggers are debounced, absorbing editor write patterns
/// and the rename dance of atomic symlink swaps.
const DEBOUNCE: Duration = Duration::from_millis(200);

/// The outcome of one reload attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReloadOutcome {
    /// The new configuration validated and was swapped in atomically.
    Applied,
    /// Validation failed; the previous configuration stays active.
    Rejected { error: String },
}

/// Reload status reported by `GET /status`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReloadState {
    /// Successful reloads since startup.
    pub reloads: u64,
    /// The error of the last rejected reload, if any.
    pub last_error: Option<String>,
}

/// Loads, validates, and atomically swaps the hot-reloadable runtime
/// settings; the single reload path shared by every trigger.
pub struct ReloadManager {
    path: PathBuf,
    settings: SharedSettings,
    startup: StartupSettings,
    state: Mutex<ReloadState>,
}

/// Startup-only settings compared on reload: they cannot be applied after
/// startup, so changes are only warned about.
struct StartupSettings {
    data_plane_addr: SocketAddr,
    admin_addr: SocketAddr,
    queue_dir: PathBuf,
}

impl ReloadManager {
    /// Builds the manager from the startup configuration and the shared
    /// settings store it will keep swapping.
    pub fn new(path: PathBuf, config: &Config, settings: SharedSettings) -> Self {
        Self {
            path,
            settings,
            startup: StartupSettings {
                data_plane_addr: config.server.data_plane_addr,
                admin_addr: config.server.admin_addr,
                queue_dir: config.queue.dir.clone(),
            },
            state: Mutex::new(ReloadState::default()),
        }
    }

    /// The current reload status (for `GET /status`).
    pub fn state(&self) -> ReloadState {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// One reload attempt: load and validate the YAML file, then swap the
    /// hot-reloadable runtime settings in atomically. On any error the
    /// previously active configuration stays in place.
    pub fn reload(&self) -> ReloadOutcome {
        match load_config(&self.path) {
            Ok(config) => {
                self.warn_startup_only_changes(&config);
                self.settings.store(Arc::new(config.runtime_settings()));
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.reloads += 1;
                state.last_error = None;
                ReloadOutcome::Applied
            }
            Err(error) => {
                let error = error.to_string();
                crate::log_warn!(
                    "reload",
                    "rejected invalid configuration from {}: {error}",
                    self.path.display()
                );
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.last_error = Some(error.clone());
                ReloadOutcome::Rejected { error }
            }
        }
    }

    /// Warns about startup-only changes: they validate fine but cannot take
    /// effect without a restart.
    fn warn_startup_only_changes(&self, config: &Config) {
        if config.server.data_plane_addr != self.startup.data_plane_addr {
            crate::log_warn!(
                "reload",
                "server.data_plane_addr is startup-only and was not applied (restart required)"
            );
        }
        if config.server.admin_addr != self.startup.admin_addr {
            crate::log_warn!(
                "reload",
                "server.admin_addr is startup-only and was not applied (restart required)"
            );
        }
        if config.queue.dir != self.startup.queue_dir {
            crate::log_warn!(
                "reload",
                "queue.dir is startup-only and was not applied (restart required)"
            );
        }
    }
}

/// Watches the config file's parent directory and the config file itself
/// (see [`watch_directory`]) and triggers debounced reloads.
pub struct ConfigWatcher {
    manager: Arc<ReloadManager>,
    debounce: Duration,
}

impl ConfigWatcher {
    /// Builds the watcher with the default debounce window.
    pub fn new(manager: Arc<ReloadManager>) -> Self {
        Self {
            manager,
            debounce: DEBOUNCE,
        }
    }

    /// Watches until shutdown is requested, reloading on (debounced)
    /// config file or directory changes.
    async fn watch(&self, mut shutdown: ShutdownWatch) {
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        // The watcher must outlive the loop: dropping it stops the events.
        // Bound to `_watcher`, the events keep flowing until the function
        // returns.
        let _watcher = match watch_directory(&self.manager.path, events_tx) {
            Ok(watcher) => watcher,
            Err(error) => {
                crate::log_error!("reload", "failed to watch the config directory: {error}");
                return;
            }
        };

        loop {
            // Wait for the first event (or shutdown); then drain further
            // events until a fixed deadline fires. The window is fixed, not
            // sliding: a busy directory must not be able to postpone a
            // reload indefinitely. Events arriving in waves more than one
            // window apart legitimately reload twice — reload is idempotent,
            // so that is harmless.
            //
            // Access events are ignored: the reload itself reads the config
            // file, and through the file watch (ticket 39) every read
            // surfaces as an access event — reacting to them would make each
            // reload trigger the next one, an endless reload loop (observed
            // on Linux inotify through a Docker bind mount).
            tokio::select! {
                _ = shutdown.changed() => return,
                event = events_rx.recv() => {
                    let event = match event {
                        Some(Ok(event)) => event,
                        Some(Err(error)) => {
                            crate::log_warn!("reload", "config watch event failed: {error}");
                            continue;
                        }
                        None => return,
                    };
                    if matches!(event.kind, notify::EventKind::Access(_)) {
                        continue;
                    }
                    let deadline = tokio::time::Instant::now() + self.debounce;
                    loop {
                        tokio::select! {
                            _ = shutdown.changed() => return,
                            _ = tokio::time::sleep_until(deadline) => break,
                            _ = events_rx.recv() => {}
                        }
                    }
                    self.manager.reload();
                }
            }
        }
    }
}

/// Starts a filesystem watcher for config hot-reloads, forwarding events
/// into `events`. Two registrations:
///
/// - the config file's parent directory: Kubernetes `ConfigMap` updates
///   atomically swap the `..data` symlink in the mount root, which
///   surfaces as events there;
/// - the config file itself: through a Docker single-file bind mount the
///   container-side parent directory is a different inode than the host
///   directory, so host-side in-place edits never surface as parent-dir
///   events — but the file's inode is shared across the mount, and its
///   modify events reach the file watch.
///
/// The file watch is best-effort: failing to register it must not kill the
/// parent-directory watch, which the Kubernetes deployment shape relies
/// on. Rename-replacement of the file (editors' atomic save) re-points the
/// path at a new inode that a single-file bind mount never sees anyway —
/// that limitation is a Docker mount semantic, not a watcher bug.
///
/// The returned watcher must be kept alive to keep receiving events.
fn watch_directory(
    config_path: &Path,
    events: mpsc::UnboundedSender<notify::Result<notify::Event>>,
) -> Result<notify::RecommendedWatcher, WatcherError> {
    let parent = config_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut watcher = notify::recommended_watcher(events)?;
    watcher.watch(parent, notify::RecursiveMode::NonRecursive)?;
    if let Err(error) = watcher.watch(config_path, notify::RecursiveMode::NonRecursive) {
        crate::log_warn!(
            "reload",
            "failed to watch the config file itself; in-place edits through a \
             single-file bind mount will not trigger reloads: {error}"
        );
    }
    Ok(watcher)
}

#[async_trait::async_trait]
impl BackgroundService for ConfigWatcher {
    async fn start(&self, shutdown: ShutdownWatch) {
        self.watch(shutdown).await;
    }
}

/// Reloads the configuration on every `SIGHUP`.
pub struct SighupReloader {
    manager: Arc<ReloadManager>,
}

impl SighupReloader {
    pub fn new(manager: Arc<ReloadManager>) -> Self {
        Self { manager }
    }
}

#[async_trait::async_trait]
impl BackgroundService for SighupReloader {
    async fn start(&self, mut shutdown: ShutdownWatch) {
        let mut sighup = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        {
            Ok(sighup) => sighup,
            Err(error) => {
                crate::log_error!("reload", "failed to listen for SIGHUP: {error}");
                return;
            }
        };

        loop {
            tokio::select! {
                _ = shutdown.changed() => return,
                _ = sighup.recv() => {
                    self.manager.reload();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::config::shared_settings;

    #[test]
    fn a_reload_applies_a_changed_shutdown_timeout() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "server:\n\
             \x20 data_plane_addr: \"127.0.0.1:18080\"\n\
             \x20 admin_addr: \"127.0.0.1:18081\"\n\
             upstream:\n\
             \x20 url: \"http://127.0.0.1:18082\"\n",
        )
        .expect("write config");
        let config = load_config(&path).expect("initial config parses");
        let settings = shared_settings(&config);
        let manager = ReloadManager::new(path.clone(), &config, Arc::clone(&settings));
        assert_eq!(
            settings.load().shutdown_timeout,
            Duration::from_secs(30),
            "the default shutdown_timeout is active at startup"
        );

        // `shutdown_timeout` is hot-reloadable: the rewritten value must be
        // applied, not warned about as a startup-only field.
        std::fs::write(
            &path,
            "server:\n\
             \x20 data_plane_addr: \"127.0.0.1:18080\"\n\
             \x20 admin_addr: \"127.0.0.1:18081\"\n\
             \x20 shutdown_timeout: 5s\n\
             upstream:\n\
             \x20 url: \"http://127.0.0.1:18082\"\n",
        )
        .expect("write config with a new shutdown_timeout");

        let outcome = manager.reload();

        assert!(
            matches!(outcome, ReloadOutcome::Applied),
            "a changed shutdown_timeout must be applied, got {outcome:?}"
        );
        assert_eq!(
            settings.load().shutdown_timeout,
            Duration::from_secs(5),
            "the reloaded shutdown_timeout must be active"
        );
    }

    #[test]
    fn a_rejected_reload_keeps_the_previous_runtime_settings_active() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "server:\n\
             \x20 data_plane_addr: \"127.0.0.1:18080\"\n\
             \x20 admin_addr: \"127.0.0.1:18081\"\n\
             upstream:\n\
             \x20 url: \"http://127.0.0.1:18082\"\n",
        )
        .expect("write config");
        let config = load_config(&path).expect("initial config parses");
        let settings = shared_settings(&config);
        let manager = ReloadManager::new(path.clone(), &config, Arc::clone(&settings));

        // The rewritten config fails validation: max_buckets must be > 0.
        std::fs::write(
            &path,
            "server:\n\
             \x20 data_plane_addr: \"127.0.0.1:18080\"\n\
             \x20 admin_addr: \"127.0.0.1:18081\"\n\
             upstream:\n\
             \x20 url: \"http://127.0.0.1:18082\"\n\
             rate_limits:\n\
             \x20 max_buckets: 0\n",
        )
        .expect("write invalid config");

        let outcome = manager.reload();

        assert!(
            matches!(outcome, ReloadOutcome::Rejected { .. }),
            "max_buckets: 0 must be rejected on reload, got {outcome:?}"
        );
        assert_eq!(
            settings.load().rate_limits.max_buckets,
            config.rate_limits.max_buckets,
            "the previous runtime settings must stay active"
        );
    }

    #[test]
    fn watch_directory_returns_a_typed_error_for_an_unwatchable_directory() {
        let (events_tx, _events_rx) = mpsc::unbounded_channel();
        let error = watch_directory(
            Path::new("/nonexistent-vestibule-parent/config.yaml"),
            events_tx,
        )
        .expect_err("watching a missing directory fails");
        assert!(
            matches!(error, WatcherError::Notify(_)),
            "the typed notify error must surface, got {error:?}"
        );
    }
}
