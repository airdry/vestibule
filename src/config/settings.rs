//! Typed configuration settings: the validated shapes consumed by the
//! hot paths, plus their defaults. Parsing and validation live in the
//! parent [`super`] module; the `Raw*` serde mirrors live in
//! [`super::raw`].

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use url::Url;

/// Structured log verbosity of the service (hot-reloadable).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

/// An unknown structured log level name.
#[derive(Debug, thiserror::Error)]
#[error("unknown log level '{value}' (expected one of trace, debug, info, warn, error)")]
pub struct LogLevelError {
    value: String,
}

impl LogLevel {
    /// Parses a log level name (case-insensitive).
    ///
    /// # Errors
    ///
    /// Returns [`LogLevelError`] naming the offending value for unknown
    /// levels.
    pub fn parse(raw: &str) -> Result<Self, LogLevelError> {
        match raw.to_ascii_lowercase().as_str() {
            "trace" => Ok(Self::Trace),
            "debug" => Ok(Self::Debug),
            "info" => Ok(Self::Info),
            "warn" | "warning" => Ok(Self::Warn),
            "error" => Ok(Self::Error),
            _ => Err(LogLevelError {
                value: raw.to_string(),
            }),
        }
    }
}

/// Observability settings applied to logging and metrics (hot-reloadable).
#[derive(Debug, Clone)]
pub struct ObservabilitySettings {
    pub log_level: LogLevel,
    /// Environments kept as their own `environment` metric label; every
    /// unlisted value maps to `"other"` to bound Prometheus cardinality.
    pub environment_label_allowlist: Vec<String>,
}

/// Outbound batched delivery settings of the delivery worker pool.
#[derive(Debug, Clone)]
pub struct BatchSettings {
    /// Maximum number of queued envelope records merged into one outbound
    /// request.
    pub max_items: usize,
    /// Upper bound on the accumulated (raw) body bytes of one merged
    /// outbound request.
    pub max_bytes: u64,
    /// Maximum time an incomplete batch waits for more records before
    /// being flushed.
    pub flush_interval: Duration,
    /// Number of concurrent delivery workers.
    pub workers: usize,
    /// Drain rate limit: upper bound on outbound requests per second
    /// towards the `Upstream`.
    pub max_requests_per_sec: f64,
}

/// Ingestion pipeline settings applied to `Ingestion Route` requests.
#[derive(Debug, Clone)]
pub struct IngestSettings {
    /// HTTP status used to immediately acknowledge accepted ingestion
    /// requests (`201` by default, configurable to `200`).
    pub success_status_code: u16,
    /// Upper bound on the compressed request body size; larger bodies are
    /// rejected with `413 Payload Too Large` before touching the
    /// `Ingestion Queue`.
    pub max_compressed_body_bytes: u64,
    /// Upper bound on the decompressed request body size.
    pub max_decompressed_body_bytes: u64,
}

/// `Ingestion Queue` (segmented disk WAL) settings.
#[derive(Debug, Clone)]
pub struct QueueSettings {
    /// Directory holding the WAL segments and the consumer checkpoint.
    pub dir: PathBuf,
    /// Total WAL size budget enforced via the overflow policy.
    pub max_bytes: u64,
    /// Size at which the active segment is rotated into a closed one.
    pub segment_size_bytes: u64,
    /// Records older than this TTL are skipped during delivery.
    pub max_age: Duration,
    /// Behavior when the queue exceeds `max_bytes`.
    pub overflow_policy: OverflowPolicy,
    /// Durability strategy for WAL appends.
    pub fsync_mode: FsyncMode,
    /// fsync period for `FsyncMode::Periodic`.
    pub fsync_interval: Duration,
    /// Upper bound on one encoded WAL frame, derived from the ingest body
    /// limit plus metadata headroom (not YAML-configurable). The frame
    /// scanner uses it to reject a corrupted length prefix without
    /// allocating the declared size.
    pub max_frame_bytes: u64,
}

/// What to do when the `Ingestion Queue` exceeds `max_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowPolicy {
    /// Delete the oldest whole closed segment(s), preserving the freshest
    /// telemetry.
    DropOldest,
}

/// Durability strategy for WAL appends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncMode {
    /// fsync on a fixed interval (default).
    Periodic,
    /// Rely on the OS page cache only.
    Buffered,
    /// fsync after every appended record.
    EveryWrite,
}

pub(super) const DEFAULT_QUEUE_DIR: &str = "queue";

/// Metadata headroom added to the ingest body limit when deriving the WAL
/// frame-size cap: the 8-byte frame header plus the route and auth strings
/// of one record. Generous by design — the cap only has to sit above every
/// legitimate frame, not be tight.
pub(super) const FRAME_METADATA_HEADROOM_BYTES: u64 = 1024;

pub(super) const DEFAULT_UPSTREAM_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) const DEFAULT_MAX_COMPRESSED_BODY_BYTES: u64 = 10 * 1024 * 1024;

pub(super) const DEFAULT_MAX_DECOMPRESSED_BODY_BYTES: u64 = 50 * 1024 * 1024;

pub(super) const DEFAULT_QUEUE_MAX_BYTES: u64 = 1024 * 1024 * 1024;

pub(super) const DEFAULT_SEGMENT_SIZE_BYTES: u64 = 16 * 1024 * 1024;

pub(super) const DEFAULT_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

pub(super) const DEFAULT_FSYNC_INTERVAL: Duration = Duration::from_millis(200);

pub(super) const DEFAULT_MAX_BUCKETS: usize = 10_000;

pub(super) const DEFAULT_BUCKET_TTL: Duration = Duration::from_secs(10 * 60);

pub(super) const DEFAULT_BATCH_MAX_ITEMS: usize = 100;

pub(super) const DEFAULT_BATCH_MAX_BYTES: u64 = 10 * 1024 * 1024;

pub(super) const DEFAULT_BATCH_FLUSH_INTERVAL: Duration = Duration::from_millis(100);

pub(super) const DEFAULT_BATCH_WORKERS: usize = 4;

pub(super) const DEFAULT_BATCH_MAX_REQUESTS_PER_SEC: f64 = 100.0;

pub(super) const DEFAULT_HEALTHCHECK_PATH: &str = "/";

pub(super) const DEFAULT_HEALTHCHECK_INTERVAL: Duration = Duration::from_secs(10);

pub(super) const DEFAULT_HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) const DEFAULT_HEALTHCHECK_UNHEALTHY_THRESHOLD: u32 = 3;

pub(super) const DEFAULT_HEALTHCHECK_HEALTHY_THRESHOLD: u32 = 2;

pub(super) const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Active probe settings driving `Upstream Health` transitions.
#[derive(Debug, Clone)]
pub struct HealthcheckSettings {
    /// Path appended to the `Upstream` base URL for active probes.
    pub path: String,
    /// Probe response statuses counted as healthy.
    pub expected_statuses: Vec<u16>,
    /// Period between active probes.
    pub interval: Duration,
    /// Timeout of one active probe request.
    pub timeout: Duration,
    /// Consecutive failures (active or passive) that flip `Upstream
    /// Health` to `Unhealthy`.
    pub unhealthy_threshold: u32,
    /// Consecutive probe successes that restore `Upstream Health` to
    /// `Healthy`.
    pub healthy_threshold: u32,
}

impl Default for HealthcheckSettings {
    fn default() -> Self {
        Self {
            path: DEFAULT_HEALTHCHECK_PATH.to_string(),
            expected_statuses: vec![200],
            interval: DEFAULT_HEALTHCHECK_INTERVAL,
            timeout: DEFAULT_HEALTHCHECK_TIMEOUT,
            unhealthy_threshold: DEFAULT_HEALTHCHECK_UNHEALTHY_THRESHOLD,
            healthy_threshold: DEFAULT_HEALTHCHECK_HEALTHY_THRESHOLD,
        }
    }
}

/// `Rate Limit Rule` settings: hierarchical rules plus bucket table bounds.
#[derive(Debug, Clone, Default)]
pub struct RateLimitSettings {
    /// Maximum number of concurrently tracked buckets in the LRU/TTL table.
    pub max_buckets: usize,
    /// Buckets idle for longer than this TTL may be evicted.
    pub bucket_ttl: Duration,
    /// Rules applied when no project-specific rule matches.
    pub defaults: ScopeRules,
    /// Rules keyed by numeric `project_id`.
    pub projects: HashMap<u64, ScopeRules>,
}

/// `Rate Limit Rule`s for one scope (global defaults or a project).
#[derive(Debug, Clone, Default)]
pub struct ScopeRules {
    pub event: Option<Rule>,
    pub transaction: Option<Rule>,
    pub other: Option<Rule>,
    pub environments: HashMap<String, ScopeRules>,
}

/// A single `Rate Limit Rule`: refill `rate` in RPS with `burst` capacity.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rule {
    /// Refill rate in requests per second.
    pub rate: f64,
    /// Bucket capacity, i.e. the maximum burst of items accepted at once.
    pub burst: u32,
}

/// Listener addresses of the two planes inside one process.
#[derive(Debug, Clone)]
pub struct ServerSettings {
    pub data_plane_addr: SocketAddr,
    pub admin_addr: SocketAddr,
    /// Graceful-shutdown deadline for in-flight work on `SIGTERM`.
    pub shutdown_timeout: Duration,
}

/// Where `Pass-Through Traffic` is forwarded.
#[derive(Debug, Clone)]
pub struct UpstreamTarget {
    /// `true` when the `Upstream` URL scheme is `https`.
    pub tls: bool,
    pub host: String,
    pub port: u16,
    /// Path prefix from the `Upstream` URL; empty when absent.
    pub path_prefix: String,
    /// Per-request delivery timeout towards the `Upstream`.
    pub timeout: Duration,
    /// Active probe settings for `Upstream Health` tracking.
    pub healthcheck: HealthcheckSettings,
}

/// An `upstream.url` value that is not a usable HTTP(S) upstream target.
#[derive(Debug, thiserror::Error)]
pub enum UpstreamUrlError {
    #[error("failed to parse '{raw}' as a URL: {source}")]
    Parse {
        raw: String,
        #[source]
        source: url::ParseError,
    },
    #[error("unsupported scheme '{scheme}' (only http and https are supported)")]
    UnsupportedScheme { scheme: String },
    #[error("failed to parse '{raw}' as a URL: missing host")]
    MissingHost { raw: String },
    #[error("failed to parse '{raw}' as a URL: missing port")]
    MissingPort { raw: String },
}

impl UpstreamTarget {
    pub(super) fn from_url(raw: &str) -> Result<Self, UpstreamUrlError> {
        let url = Url::parse(raw).map_err(|source| UpstreamUrlError::Parse {
            raw: raw.to_string(),
            source,
        })?;

        if url.scheme() != "http" && url.scheme() != "https" {
            return Err(UpstreamUrlError::UnsupportedScheme {
                scheme: url.scheme().to_string(),
            });
        }
        let host = url
            .host_str()
            .ok_or_else(|| UpstreamUrlError::MissingHost {
                raw: raw.to_string(),
            })?
            .to_string();

        let port = url
            .port_or_known_default()
            .ok_or_else(|| UpstreamUrlError::MissingPort {
                raw: raw.to_string(),
            })?;

        let path_prefix = match url.path() {
            "" | "/" => String::new(),
            path => path.trim_end_matches('/').to_string(),
        };

        Ok(Self {
            tls: url.scheme() == "https",
            host,
            port,
            path_prefix,
            timeout: DEFAULT_UPSTREAM_TIMEOUT,
            healthcheck: HealthcheckSettings::default(),
        })
    }

    /// The `Upstream` origin (`scheme://host[:port]`) without any path.
    pub fn base_url(&self) -> String {
        let port = if is_default_port(self.tls, self.port) {
            String::new()
        } else {
            format!(":{}", self.port)
        };
        format!(
            "{}://{}{}",
            if self.tls { "https" } else { "http" },
            self.host,
            port
        )
    }

    /// Prepends the `Upstream` URL path prefix to a request path.
    pub fn prefixed_path(&self, path: &str) -> String {
        format!("{}{}", self.path_prefix, path)
    }
}

fn is_default_port(tls: bool, port: u16) -> bool {
    if tls { port == 443 } else { port == 80 }
}
