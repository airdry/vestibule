//! Startup YAML configuration: parsing and validation.
//!
//! The configuration surface grows ticket by ticket; this module owns the
//! schema, validation rules, and the clear startup error messages required
//! by the specification (`server` and `upstream` are validated here).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;

/// Lock-free shared snapshot store of the hot-reloadable
/// [`RuntimeSettings`]: hot-path handlers load a consistent snapshot with
/// one atomic read while reloads swap in a new one.
pub type SharedSettings = Arc<ArcSwap<RuntimeSettings>>;

/// Builds the shared settings store from the startup configuration.
pub fn shared_settings(config: &Config) -> SharedSettings {
    Arc::new(ArcSwap::from(Arc::new(config.runtime_settings())))
}

/// Errors surfaced when loading or validating the startup configuration.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    Read {
        path: String,
        source: std::io::Error,
    },
    #[error("invalid config {path}: {message}")]
    Invalid { path: String, message: String },
}

/// The validated startup configuration.
#[derive(Debug, Clone)]
pub struct Config {
    pub server: ServerSettings,
    pub upstream: UpstreamTarget,
    pub ingest: IngestSettings,
    pub queue: QueueSettings,
    pub rate_limits: RateLimitSettings,
    pub batch: BatchSettings,
    pub observability: ObservabilitySettings,
}

/// The hot-reloadable slice of the [`Config`] captured as one atomic
/// snapshot.
///
/// Startup-only fields (the `server` listen addresses and `queue.dir`)
/// deliberately stay out: changing them after startup cannot take effect
/// and is only warned about during reload. `server.shutdown_timeout` is
/// the one `server` field that *is* hot-reloadable: the drain
/// orchestration reads it from the snapshot when `SIGTERM` arrives.
#[derive(Debug, Clone)]
pub struct RuntimeSettings {
    pub ingest: IngestSettings,
    /// `queue.max_age`: the record TTL applied during delivery.
    pub queue_max_age: Duration,
    pub batch: BatchSettings,
    pub rate_limits: RateLimitSettings,
    /// `upstream.healthcheck`: active probe settings.
    pub healthcheck: HealthcheckSettings,
    pub observability: ObservabilitySettings,
    /// `server.shutdown_timeout`: the graceful-shutdown deadline for
    /// in-flight work, read by the drain orchestration when `SIGTERM`
    /// arrives (hot-reloadable, unlike the listen addresses).
    pub shutdown_timeout: Duration,
}

/// Loads and validates the YAML configuration from `path`.
///
/// # Errors
///
/// Returns a [`ConfigError`] describing the first problem found: an
/// unreadable file, invalid YAML, a missing required setting, or a value
/// that fails validation.
pub fn load_config(path: &Path) -> Result<Config, ConfigError> {
    let yaml = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.display().to_string(),
        source,
    })?;
    Config::from_str(&yaml, &path.display().to_string())
}

impl Config {
    /// Parses and validates a YAML configuration string, using `path` in
    /// error messages.
    ///
    /// # Errors
    ///
    /// Returns a [`ConfigError`] for invalid YAML or validation failures.
    pub fn from_str(yaml: &str, path: &str) -> Result<Self, ConfigError> {
        let raw: RawConfig =
            serde_yaml_ng::from_str(yaml).map_err(|error| ConfigError::Invalid {
                path: path.to_string(),
                message: error.to_string(),
            })?;
        Self::from_raw(raw, path)
    }

    fn from_raw(raw: RawConfig, path: &str) -> Result<Self, ConfigError> {
        let server = raw
            .server
            .ok_or_else(|| Self::missing_section(path, "server", "data_plane_addr, admin_addr"))?;
        let upstream = raw
            .upstream
            .ok_or_else(|| Self::missing_section(path, "upstream", "url"))?;

        let data_plane_addr = parse_socket_addr(required_field(
            path,
            &server.data_plane_addr,
            "server.data_plane_addr",
        )?)
        .map_err(|message| Self::invalid(path, format!("server.data_plane_addr: {message}")))?;
        let admin_addr = parse_socket_addr(required_field(
            path,
            &server.admin_addr,
            "server.admin_addr",
        )?)
        .map_err(|message| Self::invalid(path, format!("server.admin_addr: {message}")))?;
        let shutdown_timeout = non_zero_duration(
            server.shutdown_timeout,
            DEFAULT_SHUTDOWN_TIMEOUT,
            "server.shutdown_timeout",
            path,
        )?;
        let url = required_field(path, &upstream.url, "upstream.url")?;
        let timeout = upstream.timeout;
        let raw_healthcheck = upstream.healthcheck;
        let mut upstream = UpstreamTarget::from_url(url)
            .map_err(|message| Self::invalid(path, format!("upstream.url: {message}")))?;
        if let Some(timeout) = timeout {
            if timeout.is_zero() {
                return Err(Self::invalid(
                    path,
                    "upstream.timeout must be greater than zero".to_string(),
                ));
            }
            upstream.timeout = timeout;
        };
        upstream.healthcheck = Self::healthcheck_from_raw(raw_healthcheck, path)?;

        let ingest = Self::ingest_from_raw(raw.ingest, path)?;
        let queue = Self::queue_from_raw(raw.queue, ingest.max_compressed_body_bytes, path)?;
        let rate_limits = Self::rate_limits_from_raw(raw.rate_limits, path)?;
        let batch = Self::batch_from_raw(raw.batch, path)?;
        let observability = Self::observability_from_raw(raw.observability, path)?;
        Ok(Self {
            server: ServerSettings {
                data_plane_addr,
                admin_addr,
                shutdown_timeout,
            },
            upstream,
            ingest,
            queue,
            rate_limits,
            batch,
            observability,
        })
    }

    /// Extracts the hot-reloadable settings as one atomic snapshot.
    pub fn runtime_settings(&self) -> RuntimeSettings {
        RuntimeSettings {
            ingest: self.ingest.clone(),
            queue_max_age: self.queue.max_age,
            batch: self.batch.clone(),
            rate_limits: self.rate_limits.clone(),
            healthcheck: self.upstream.healthcheck.clone(),
            observability: self.observability.clone(),
            shutdown_timeout: self.server.shutdown_timeout,
        }
    }

    fn batch_from_raw(raw: Option<RawBatch>, path: &str) -> Result<BatchSettings, ConfigError> {
        let raw = raw.unwrap_or_default();

        let max_items = positive_usize_or_default(
            raw.max_items,
            DEFAULT_BATCH_MAX_ITEMS,
            "batch.max_items",
            path,
        )?;
        let max_bytes = positive_or_default(
            raw.max_bytes,
            DEFAULT_BATCH_MAX_BYTES,
            "batch.max_bytes",
            path,
        )?;
        let flush_interval = non_zero_duration(
            raw.flush_interval,
            DEFAULT_BATCH_FLUSH_INTERVAL,
            "batch.flush_interval",
            path,
        )?;
        let workers =
            positive_usize_or_default(raw.workers, DEFAULT_BATCH_WORKERS, "batch.workers", path)?;
        let max_requests_per_sec = raw
            .max_requests_per_sec
            .unwrap_or(DEFAULT_BATCH_MAX_REQUESTS_PER_SEC);
        if max_requests_per_sec <= 0.0 {
            return Err(ConfigError::Invalid {
                path: path.to_string(),
                message: "batch.max_requests_per_sec must be greater than zero".to_string(),
            });
        }

        Ok(BatchSettings {
            max_items,
            max_bytes,
            flush_interval,
            workers,
            max_requests_per_sec,
        })
    }

    fn healthcheck_from_raw(
        raw: Option<RawHealthcheck>,
        path: &str,
    ) -> Result<HealthcheckSettings, ConfigError> {
        let Some(raw) = raw else {
            return Ok(HealthcheckSettings::default());
        };

        let healthcheck_path = raw
            .path
            .unwrap_or_else(|| DEFAULT_HEALTHCHECK_PATH.to_string());
        if !healthcheck_path.starts_with('/') {
            return Err(Self::invalid(
                path,
                format!("upstream.healthcheck.path must start with '/', got '{healthcheck_path}'"),
            ));
        }

        let expected_statuses = raw.expected_statuses.unwrap_or_else(|| vec![200]);
        if expected_statuses.is_empty() {
            return Err(Self::invalid(
                path,
                "upstream.healthcheck.expected_statuses must not be empty".to_string(),
            ));
        }
        if expected_statuses
            .iter()
            .any(|status| !(100..600).contains(status))
        {
            return Err(Self::invalid(
                path,
                format!(
                    "upstream.healthcheck.expected_statuses must be valid HTTP statuses (100-599), got {expected_statuses:?}"
                ),
            ));
        }

        let threshold =
            |value: Option<u32>, default: u32, name: &str| -> Result<u32, ConfigError> {
                match value.unwrap_or(default) {
                    0 => Err(Self::invalid(
                        path,
                        format!("upstream.healthcheck.{name} must be at least 1"),
                    )),
                    threshold => Ok(threshold),
                }
            };

        Ok(HealthcheckSettings {
            path: healthcheck_path,
            expected_statuses,
            interval: non_zero_duration(
                raw.interval,
                DEFAULT_HEALTHCHECK_INTERVAL,
                "upstream.healthcheck.interval",
                path,
            )?,
            timeout: non_zero_duration(
                raw.timeout,
                DEFAULT_HEALTHCHECK_TIMEOUT,
                "upstream.healthcheck.timeout",
                path,
            )?,
            unhealthy_threshold: threshold(
                raw.unhealthy_threshold,
                DEFAULT_HEALTHCHECK_UNHEALTHY_THRESHOLD,
                "unhealthy_threshold",
            )?,
            healthy_threshold: threshold(
                raw.healthy_threshold,
                DEFAULT_HEALTHCHECK_HEALTHY_THRESHOLD,
                "healthy_threshold",
            )?,
        })
    }

    fn ingest_from_raw(raw: Option<RawIngest>, path: &str) -> Result<IngestSettings, ConfigError> {
        let raw = raw.unwrap_or_default();

        let success_status_code = raw.success_status_code.unwrap_or(201);
        if success_status_code != 200 && success_status_code != 201 {
            return Err(ConfigError::Invalid {
                path: path.to_string(),
                message: format!(
                    "ingest.success_status_code must be 200 or 201, got {success_status_code}"
                ),
            });
        }

        Ok(IngestSettings {
            success_status_code,
            max_compressed_body_bytes: positive_or_default(
                raw.max_compressed_body_bytes,
                DEFAULT_MAX_COMPRESSED_BODY_BYTES,
                "ingest.max_compressed_body_bytes",
                path,
            )?,
            max_decompressed_body_bytes: positive_or_default(
                raw.max_decompressed_body_bytes,
                DEFAULT_MAX_DECOMPRESSED_BODY_BYTES,
                "ingest.max_decompressed_body_bytes",
                path,
            )?,
        })
    }

    fn queue_from_raw(
        raw: Option<RawQueue>,
        max_compressed_body_bytes: u64,
        path: &str,
    ) -> Result<QueueSettings, ConfigError> {
        let raw = raw.unwrap_or_default();

        let dir = raw.dir.unwrap_or_else(|| DEFAULT_QUEUE_DIR.to_string());
        if dir.is_empty() {
            return Err(ConfigError::Invalid {
                path: path.to_string(),
                message: "queue.dir must not be empty".to_string(),
            });
        }

        let overflow_policy = match raw.overflow_policy.as_deref() {
            None | Some("drop_oldest") => OverflowPolicy::DropOldest,
            Some(value) => {
                return Err(ConfigError::Invalid {
                    path: path.to_string(),
                    message: format!("queue.overflow_policy must be drop_oldest, got '{value}'"),
                });
            }
        };

        let fsync_mode = match raw.fsync_mode.as_deref() {
            None | Some("periodic") => FsyncMode::Periodic,
            Some("buffered") => FsyncMode::Buffered,
            Some("every_write") => FsyncMode::EveryWrite,
            Some(value) => {
                return Err(ConfigError::Invalid {
                    path: path.to_string(),
                    message: format!(
                        "queue.fsync_mode must be one of periodic, buffered, every_write; \
                         got '{value}'"
                    ),
                });
            }
        };

        let max_age = non_zero_duration(raw.max_age, DEFAULT_MAX_AGE, "queue.max_age", path)?;
        let fsync_interval = non_zero_duration(
            raw.fsync_interval,
            DEFAULT_FSYNC_INTERVAL,
            "queue.fsync_interval",
            path,
        )?;

        Ok(QueueSettings {
            dir: PathBuf::from(dir),
            max_bytes: positive_or_default(
                raw.max_bytes,
                DEFAULT_QUEUE_MAX_BYTES,
                "queue.max_bytes",
                path,
            )?,
            segment_size_bytes: positive_or_default(
                raw.segment_size_bytes,
                DEFAULT_SEGMENT_SIZE_BYTES,
                "queue.segment_size_bytes",
                path,
            )?,
            max_age,
            overflow_policy,
            fsync_mode,
            fsync_interval,
            // Derived, not configured: every queued body is bounded by the
            // compressed body limit (enforced before queueing, fail-open
            // path included), so no legitimate frame exceeds the limit plus
            // metadata headroom.
            max_frame_bytes: max_compressed_body_bytes + FRAME_METADATA_HEADROOM_BYTES,
        })
    }

    fn rate_limits_from_raw(
        raw: Option<RawRateLimits>,
        path: &str,
    ) -> Result<RateLimitSettings, ConfigError> {
        let raw = raw.unwrap_or_default();
        let defaults = scope_from_raw(raw.defaults, path)?;
        let mut projects = HashMap::new();
        for (project_id, raw_scope) in raw.projects.unwrap_or_default() {
            projects.insert(project_id, scope_from_raw(Some(raw_scope), path)?);
        }
        Ok(RateLimitSettings {
            max_buckets: positive_usize_or_default(
                raw.max_buckets,
                DEFAULT_MAX_BUCKETS,
                "rate_limits.max_buckets",
                path,
            )?,
            bucket_ttl: non_zero_duration(
                raw.bucket_ttl,
                DEFAULT_BUCKET_TTL,
                "rate_limits.bucket_ttl",
                path,
            )?,
            defaults,
            projects,
        })
    }

    fn observability_from_raw(
        raw: Option<RawObservability>,
        path: &str,
    ) -> Result<ObservabilitySettings, ConfigError> {
        let raw = raw.unwrap_or_default();
        let log_level = raw
            .log_level
            .map(|level| LogLevel::parse(&level))
            .transpose()
            .map_err(|message| Self::invalid(path, format!("observability.log_level: {message}")))?
            .unwrap_or(LogLevel::Info);
        let environment_label_allowlist = raw.environment_label_allowlist.unwrap_or_else(|| {
            ["stage", "preprod", "prod", "production"]
                .into_iter()
                .map(String::from)
                .collect()
        });
        if environment_label_allowlist.is_empty() {
            return Err(Self::invalid(
                path,
                "observability.environment_label_allowlist must not be empty \
                 (every environment would map to other)"
                    .to_string(),
            ));
        }
        Ok(ObservabilitySettings {
            log_level,
            environment_label_allowlist,
        })
    }

    fn missing_section(path: &str, section: &str, expected_keys: &str) -> ConfigError {
        Self::invalid(
            path,
            format!("missing required section '{section}' (expected keys: {expected_keys})"),
        )
    }

    fn invalid(path: &str, message: String) -> ConfigError {
        ConfigError::Invalid {
            path: path.to_string(),
            message,
        }
    }
}

/// A `server.*_addr` value that is not a valid `ip:port` socket address.
#[derive(Debug, thiserror::Error)]
#[error("invalid socket address '{value}' (expected \"ip:port\")")]
struct SocketAddrError {
    value: String,
}

fn parse_socket_addr(raw: &str) -> Result<SocketAddr, SocketAddrError> {
    raw.parse().map_err(|_| SocketAddrError {
        value: raw.to_string(),
    })
}

fn required_field<'a>(
    path: &str,
    field: &'a Option<String>,
    name: &str,
) -> Result<&'a str, ConfigError> {
    field.as_deref().ok_or_else(|| ConfigError::Invalid {
        path: path.to_string(),
        message: format!("missing required field '{name}'"),
    })
}

fn positive_or_default(
    value: Option<u64>,
    default: u64,
    name: &str,
    path: &str,
) -> Result<u64, ConfigError> {
    match value {
        None => Ok(default),
        Some(0) => Err(ConfigError::Invalid {
            path: path.to_string(),
            message: format!("{name} must be greater than zero"),
        }),
        Some(value) => Ok(value),
    }
}

fn positive_usize_or_default(
    value: Option<usize>,
    default: usize,
    name: &str,
    path: &str,
) -> Result<usize, ConfigError> {
    match value {
        None => Ok(default),
        Some(0) => Err(ConfigError::Invalid {
            path: path.to_string(),
            message: format!("{name} must be greater than zero"),
        }),
        Some(value) => Ok(value),
    }
}

fn non_zero_duration(
    value: Option<Duration>,
    default: Duration,
    name: &str,
    path: &str,
) -> Result<Duration, ConfigError> {
    match value {
        None => Ok(default),
        Some(value) if value.is_zero() => Err(ConfigError::Invalid {
            path: path.to_string(),
            message: format!("{name} must be greater than zero"),
        }),
        Some(value) => Ok(value),
    }
}

mod raw;
mod settings;

#[cfg(test)]
mod tests;

pub use settings::{
    BatchSettings, FsyncMode, HealthcheckSettings, IngestSettings, LogLevel, LogLevelError,
    ObservabilitySettings, OverflowPolicy, QueueSettings, RateLimitSettings, Rule, ScopeRules,
    ServerSettings, UpstreamTarget, UpstreamUrlError,
};

// The raw serde mirrors and the settings defaults are implementation
// details of parsing and validation in this module.
use raw::*;
use settings::*;
