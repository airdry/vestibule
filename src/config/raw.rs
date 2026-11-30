//! The raw (not yet validated) YAML schema: serde mirrors of the
//! configuration file, plus the duration parsing they share. Validation
//! into the typed settings happens in the parent [`super`] module.

use std::collections::HashMap;
use std::time::Duration;

use serde::{Deserialize, Deserializer};

use super::{ConfigError, Rule, ScopeRules};

/// Deserializes an optional duration from a whole number of seconds or a
/// string with a time unit suffix (`ms`, `s`, `m`, `h`, `d`), e.g.
/// `"200ms"`, `"2h"`.
fn deserialize_duration<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptionalDurationVisitor;

    impl<'de> serde::de::Visitor<'de> for OptionalDurationVisitor {
        type Value = Option<Duration>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a duration like 30, 500ms, 30s, 5m, 2h, 1d, or null")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_some<E>(self, deserializer: E) -> Result<Self::Value, E::Error>
        where
            E: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(DurationVisitor).map(Some)
        }
    }

    struct DurationVisitor;

    impl<'de> serde::de::Visitor<'de> for DurationVisitor {
        type Value = Duration;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a duration like 30, 500ms, 30s, 5m, 2h or 1d")
        }

        fn visit_u64<E>(self, seconds: u64) -> Result<Duration, E>
        where
            E: serde::de::Error,
        {
            Ok(Duration::from_secs(seconds))
        }

        fn visit_str<E>(self, raw: &str) -> Result<Duration, E>
        where
            E: serde::de::Error,
        {
            parse_duration_str(raw).ok_or_else(|| E::custom(format!("invalid duration '{raw}'")))
        }
    }

    deserializer.deserialize_option(OptionalDurationVisitor)
}

fn parse_duration_str(raw: &str) -> Option<Duration> {
    let (digits, unit) = raw.split_at(raw.find(|c: char| c.is_ascii_alphabetic())?);
    let value: u64 = digits.parse().ok()?;
    let millis = match unit {
        "ms" => value,
        "s" => value.checked_mul(1_000)?,
        "m" => value.checked_mul(60_000)?,
        "h" => value.checked_mul(60_000)?.checked_mul(60)?,
        "d" => value
            .checked_mul(60_000)?
            .checked_mul(60)?
            .checked_mul(24)?,
        _ => return None,
    };
    Some(Duration::from_millis(millis))
}

/// The raw (not yet validated) YAML schema.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawConfig {
    pub(super) server: Option<RawServer>,
    pub(super) upstream: Option<RawUpstream>,
    pub(super) ingest: Option<RawIngest>,
    pub(super) queue: Option<RawQueue>,
    pub(super) rate_limits: Option<RawRateLimits>,
    pub(super) batch: Option<RawBatch>,
    pub(super) observability: Option<RawObservability>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct RawBatch {
    pub(super) max_items: Option<usize>,
    pub(super) max_bytes: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub(super) flush_interval: Option<Duration>,
    pub(super) workers: Option<usize>,
    pub(super) max_requests_per_sec: Option<f64>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct RawRateLimits {
    pub(super) max_buckets: Option<usize>,
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub(super) bucket_ttl: Option<Duration>,
    pub(super) defaults: Option<RawScope>,
    pub(super) projects: Option<HashMap<u64, RawScope>>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct RawScope {
    pub(super) event: Option<RawRule>,
    pub(super) transaction: Option<RawRule>,
    pub(super) other: Option<RawRule>,
    pub(super) environments: Option<HashMap<String, RawScope>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawRule {
    pub(super) rate: f64,
    pub(super) burst: u32,
}

/// Builds validated `ScopeRules` from the raw YAML scope.
pub(super) fn scope_from_raw(raw: Option<RawScope>, path: &str) -> Result<ScopeRules, ConfigError> {
    let Some(raw) = raw else {
        return Ok(ScopeRules::default());
    };
    let rule = |raw: Option<RawRule>| -> Result<Option<Rule>, ConfigError> {
        let Some(raw) = raw else {
            return Ok(None);
        };
        if raw.rate <= 0.0 {
            return Err(ConfigError::Invalid {
                path: path.to_string(),
                message: "rate must be greater than zero".to_string(),
            });
        }
        if raw.burst == 0 {
            return Err(ConfigError::Invalid {
                path: path.to_string(),
                message: "burst must be at least 1".to_string(),
            });
        }
        Ok(Some(Rule {
            rate: raw.rate,
            burst: raw.burst,
        }))
    };
    let mut environments = HashMap::new();
    for (environment, raw_scope) in raw.environments.unwrap_or_default() {
        environments.insert(environment, scope_from_raw(Some(raw_scope), path)?);
    }
    Ok(ScopeRules {
        event: rule(raw.event)?,
        transaction: rule(raw.transaction)?,
        other: rule(raw.other)?,
        environments,
    })
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct RawIngest {
    pub(super) success_status_code: Option<u16>,
    pub(super) max_compressed_body_bytes: Option<u64>,
    pub(super) max_decompressed_body_bytes: Option<u64>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct RawQueue {
    pub(super) dir: Option<String>,
    pub(super) max_bytes: Option<u64>,
    pub(super) segment_size_bytes: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub(super) max_age: Option<Duration>,
    pub(super) overflow_policy: Option<String>,
    pub(super) fsync_mode: Option<String>,
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub(super) fsync_interval: Option<Duration>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct RawObservability {
    pub(super) log_level: Option<String>,
    pub(super) environment_label_allowlist: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawServer {
    pub(super) data_plane_addr: Option<String>,
    pub(super) admin_addr: Option<String>,
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub(super) shutdown_timeout: Option<Duration>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawUpstream {
    pub(super) url: Option<String>,
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub(super) timeout: Option<Duration>,
    pub(super) healthcheck: Option<RawHealthcheck>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct RawHealthcheck {
    pub(super) path: Option<String>,
    pub(super) expected_statuses: Option<Vec<u16>>,
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub(super) interval: Option<Duration>,
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub(super) timeout: Option<Duration>,
    pub(super) unhealthy_threshold: Option<u32>,
    pub(super) healthy_threshold: Option<u32>,
}
