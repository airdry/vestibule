//! Configuration parsing and validation tests.

use super::*;

fn base_yaml() -> String {
    String::from(
        "server:\n\
             \x20 data_plane_addr: \"127.0.0.1:18080\"\n\
             \x20 admin_addr: \"127.0.0.1:18081\"\n\
             upstream:\n\
             \x20 url: \"http://127.0.0.1:18082\"\n",
    )
}

#[test]
fn parses_ingest_and_queue_settings() {
    let yaml = format!(
        "{}\
             ingest:\n\
             \x20 success_status_code: 200\n\
             \x20 max_compressed_body_bytes: 1024\n\
             \x20 max_decompressed_body_bytes: 4096\n\
             queue:\n\
             \x20 dir: \"/tmp/vestibule-wal\"\n\
             \x20 max_bytes: 52428800\n\
             \x20 segment_size_bytes: 1048576\n\
             \x20 max_age: \"2h\"\n\
             \x20 overflow_policy: drop_oldest\n\
             \x20 fsync_mode: every_write\n\
             \x20 fsync_interval: \"50ms\"\n",
        base_yaml()
    );

    let config = Config::from_str(&yaml, "<test config>").unwrap();

    assert_eq!(config.ingest.success_status_code, 200);
    assert_eq!(config.ingest.max_compressed_body_bytes, 1024);
    assert_eq!(config.ingest.max_decompressed_body_bytes, 4096);
    assert_eq!(config.queue.dir, Path::new("/tmp/vestibule-wal"));
    assert_eq!(config.queue.max_bytes, 52_428_800);
    assert_eq!(config.queue.segment_size_bytes, 1_048_576);
    assert_eq!(config.queue.max_age, Duration::from_secs(2 * 60 * 60));
    assert_eq!(config.queue.overflow_policy, OverflowPolicy::DropOldest);
    assert_eq!(config.queue.fsync_mode, FsyncMode::EveryWrite);
    assert_eq!(config.queue.fsync_interval, Duration::from_millis(50));
}

/// The WAL frame-size cap is derived, not configured: no legitimate frame
/// can exceed the compressed body limit plus metadata headroom, so a
/// corrupted length prefix above the cap is rejected without allocating.
#[test]
fn derives_the_wal_frame_cap_from_the_body_limit() {
    let config = Config::from_str(&base_yaml(), "<test config>").unwrap();
    assert_eq!(
        config.queue.max_frame_bytes,
        config.ingest.max_compressed_body_bytes + 1024,
        "the cap is the body limit plus metadata headroom"
    );

    let yaml = format!(
        "{}\
             ingest:\n\
             \x20 max_compressed_body_bytes: 2048\n",
        base_yaml()
    );
    let config = Config::from_str(&yaml, "<test config>").unwrap();
    assert_eq!(config.queue.max_frame_bytes, 2048 + 1024);
}

#[test]
fn applies_default_ingest_and_queue_settings() {
    let config = Config::from_str(&base_yaml(), "<test config>").unwrap();

    assert_eq!(config.ingest.success_status_code, 201);
    assert_eq!(config.ingest.max_compressed_body_bytes, 10 * 1024 * 1024);
    assert_eq!(config.ingest.max_decompressed_body_bytes, 50 * 1024 * 1024);
    assert_eq!(config.queue.dir, Path::new("queue"));
    assert_eq!(config.queue.max_bytes, 1024 * 1024 * 1024);
    assert_eq!(config.queue.segment_size_bytes, 16 * 1024 * 1024);
    assert_eq!(config.queue.max_age, Duration::from_secs(24 * 60 * 60));
    assert_eq!(config.queue.overflow_policy, OverflowPolicy::DropOldest);
    assert_eq!(config.queue.fsync_mode, FsyncMode::Periodic);
    assert_eq!(config.queue.fsync_interval, Duration::from_millis(200));
}

#[test]
fn rejects_unsupported_success_status_code() {
    let yaml = format!(
        "{}\
             ingest:\n\
             \x20 success_status_code: 404\n",
        base_yaml()
    );

    let error = Config::from_str(&yaml, "<test config>").unwrap_err();
    assert!(error.to_string().contains("success_status_code"));
}

#[test]
fn rejects_unsupported_fsync_mode() {
    let yaml = format!(
        "{}\
             queue:\n\
             \x20 dir: \"/tmp/wal\"\n\
             \x20 fsync_mode: sometimes\n",
        base_yaml()
    );

    let error = Config::from_str(&yaml, "<test config>").unwrap_err();
    assert!(error.to_string().contains("fsync_mode"));
}

#[test]
fn parses_upstream_timeout_and_applies_default() {
    let default_config = Config::from_str(&base_yaml(), "<test config>").unwrap();
    assert_eq!(default_config.upstream.timeout, Duration::from_secs(10));

    let yaml = "server:\n\
         \x20 data_plane_addr: \"127.0.0.1:18080\"\n\
         \x20 admin_addr: \"127.0.0.1:18081\"\n\
         upstream:\n\
         \x20 url: \"http://127.0.0.1:18082\"\n\
         \x20 timeout: 250ms\n";
    let config = Config::from_str(yaml, "<test config>").unwrap();
    assert_eq!(config.upstream.timeout, Duration::from_millis(250));
}

#[test]
fn rejects_zero_max_buckets() {
    let yaml = format!(
        "{}\
             rate_limits:\n\
             \x20 max_buckets: 0\n",
        base_yaml()
    );

    let error = Config::from_str(&yaml, "<test config>").unwrap_err();
    assert!(
        error.to_string().contains("max_buckets"),
        "the error must name the field, got {error}"
    );
}

#[test]
fn rejects_non_positive_queue_sizes() {
    let yaml = format!(
        "{}\
             queue:\n\
             \x20 dir: \"/tmp/wal\"\n\
             \x20 max_bytes: 0\n",
        base_yaml()
    );

    let error = Config::from_str(&yaml, "<test config>").unwrap_err();
    assert!(error.to_string().contains("max_bytes"));
}

#[test]
fn parses_rate_limits_settings() {
    let yaml = format!(
        "{}\
             rate_limits:\n\
             \x20 max_buckets: 100\n\
             \x20 bucket_ttl: 5m\n\
             \x20 defaults:\n\
             \x20 \x20 event:\n\
             \x20 \x20 \x20 rate: 100.5\n\
             \x20 \x20 \x20 burst: 200\n\
             \x20 \x20 environments:\n\
             \x20 \x20 \x20 production:\n\
             \x20 \x20 \x20 \x20 transaction:\n\
             \x20 \x20 \x20 \x20 \x20 rate: 2.5\n\
             \x20 \x20 \x20 \x20 \x20 burst: 5\n\
             \x20 projects:\n\
             \x20 \x20 42:\n\
             \x20 \x20 \x20 other:\n\
             \x20 \x20 \x20 \x20 rate: 1\n\
             \x20 \x20 \x20 \x20 burst: 2\n\
             \x20 \x20 \x20 environments:\n\
             \x20 \x20 \x20 \x20 staging:\n\
             \x20 \x20 \x20 \x20 \x20 event:\n\
             \x20 \x20 \x20 \x20 \x20 \x20 rate: 0.5\n\
             \x20 \x20 \x20 \x20 \x20 \x20 burst: 1\n\
",
        base_yaml()
    );

    let config = Config::from_str(&yaml, "<test config>").unwrap();
    let limits = &config.rate_limits;

    assert_eq!(limits.max_buckets, 100);
    assert_eq!(limits.bucket_ttl, Duration::from_secs(5 * 60));
    assert_eq!(
        limits.defaults.event.as_ref().unwrap(),
        &Rule {
            rate: 100.5,
            burst: 200
        }
    );
    assert_eq!(
        limits.defaults.environments["production"]
            .transaction
            .as_ref()
            .unwrap(),
        &Rule {
            rate: 2.5,
            burst: 5
        }
    );
    assert_eq!(
        limits.projects[&42].other.as_ref().unwrap(),
        &Rule {
            rate: 1.0,
            burst: 2
        }
    );
    assert_eq!(
        limits.projects[&42].environments["staging"]
            .event
            .as_ref()
            .unwrap(),
        &Rule {
            rate: 0.5,
            burst: 1
        }
    );
}

#[test]
fn rate_limits_default_to_unlimited() {
    let config = Config::from_str(&base_yaml(), "<test config>").unwrap();

    assert!(config.rate_limits.defaults.event.is_none());
    assert!(config.rate_limits.projects.is_empty());
    assert!(config.rate_limits.max_buckets > 0);
    assert!(config.rate_limits.bucket_ttl > Duration::ZERO);
}

#[test]
fn rejects_zero_rate_limit_values() {
    let yaml = format!(
        "{}\
             rate_limits:\n\
             \x20 defaults:\n\
             \x20 \x20 event:\n\
             \x20 \x20 \x20 rate: 0\n\
             \x20 \x20 \x20 burst: 2\n\
",
        base_yaml()
    );
    let error = Config::from_str(&yaml, "<test config>").unwrap_err();
    assert!(error.to_string().contains("rate must be greater than zero"));
}

#[test]
fn parses_batch_settings() {
    let yaml = format!(
        "{}batch:\n\x20 max_items: 10\n\x20 max_bytes: 1024\n\x20 flush_interval: 250ms\n\x20 workers: 2\n\x20 max_requests_per_sec: 5.5\n",
        base_yaml()
    );

    let config = Config::from_str(&yaml, "<test config>").unwrap();

    assert_eq!(config.batch.max_items, 10);
    assert_eq!(config.batch.max_bytes, 1024);
    assert_eq!(config.batch.flush_interval, Duration::from_millis(250));
    assert_eq!(config.batch.workers, 2);
    assert_eq!(config.batch.max_requests_per_sec, 5.5);
}

#[test]
fn applies_default_batch_settings() {
    let config = Config::from_str(&base_yaml(), "<test config>").unwrap();

    assert_eq!(config.batch.max_items, 100);
    assert_eq!(config.batch.max_bytes, 10 * 1024 * 1024);
    assert_eq!(config.batch.flush_interval, Duration::from_millis(100));
    assert_eq!(config.batch.workers, 4);
    assert_eq!(config.batch.max_requests_per_sec, 100.0);
}

#[test]
fn rejects_invalid_batch_values() {
    for bad in [
        "max_items: 0",
        "max_bytes: 0",
        "workers: 0",
        "flush_interval: 0",
        "max_requests_per_sec: 0",
    ] {
        let yaml = format!("{}batch:\n\x20 {bad}\n", base_yaml());
        let error = Config::from_str(&yaml, "<test config>").unwrap_err();
        assert!(
            error.to_string().contains("batch."),
            "error for {bad} must name the field: {error}"
        );
    }
}

#[test]
fn parses_upstream_healthcheck_settings() {
    let yaml = format!(
        "{}\
\
             \x20 timeout: 5s\n\
             \x20 healthcheck:\n\
             \x20 \x20 path: \"/health\"\n\
             \x20 \x20 expected_statuses: [200, 204]\n\
             \x20 \x20 interval: 250ms\n\
             \x20 \x20 timeout: 1s\n\
             \x20 \x20 unhealthy_threshold: 2\n\
             \x20 \x20 healthy_threshold: 3\n",
        base_yaml()
    );

    let config = Config::from_str(&yaml, "<test config>").unwrap();
    let healthcheck = &config.upstream.healthcheck;

    assert_eq!(healthcheck.path, "/health");
    assert_eq!(healthcheck.expected_statuses, [200, 204]);
    assert_eq!(healthcheck.interval, Duration::from_millis(250));
    assert_eq!(healthcheck.timeout, Duration::from_secs(1));
    assert_eq!(healthcheck.unhealthy_threshold, 2);
    assert_eq!(healthcheck.healthy_threshold, 3);
}

#[test]
fn applies_default_healthcheck_settings() {
    let config = Config::from_str(&base_yaml(), "<test config>").unwrap();
    let healthcheck = &config.upstream.healthcheck;

    assert_eq!(healthcheck.path, "/");
    assert_eq!(healthcheck.expected_statuses, [200]);
    assert_eq!(healthcheck.interval, Duration::from_secs(10));
    assert_eq!(healthcheck.timeout, Duration::from_secs(2));
    assert_eq!(healthcheck.unhealthy_threshold, 3);
    assert_eq!(healthcheck.healthy_threshold, 2);
}

#[test]
fn rejects_invalid_healthcheck_values() {
    for bad in [
        "path: no-leading-slash",
        "expected_statuses: []",
        "expected_statuses: [99]",
        "expected_statuses: [600]",
        "interval: 0",
        "timeout: 0",
        "unhealthy_threshold: 0",
        "healthy_threshold: 0",
    ] {
        let yaml = format!(
            "{}\n\
                 \x20 healthcheck:\n\
                 \x20 \x20 {bad}\n",
            base_yaml()
        );
        let error = Config::from_str(&yaml, "<test config>").unwrap_err();
        assert!(
            error.to_string().contains("healthcheck"),
            "error for {bad} must name the section: {error}"
        );
    }
}

#[test]
fn parses_shutdown_timeout_with_default() {
    let default_config = Config::from_str(&base_yaml(), "<test config>").unwrap();
    assert_eq!(
        default_config.server.shutdown_timeout,
        Duration::from_secs(30)
    );

    let yaml = "server:\n\
         \x20 data_plane_addr: \"127.0.0.1:18080\"\n\
         \x20 admin_addr: \"127.0.0.1:18081\"\n\
         \x20 shutdown_timeout: 5s\n\
         upstream:\n\
         \x20 url: \"http://127.0.0.1:18082\"\n";
    let config = Config::from_str(yaml, "<test config>").unwrap();
    assert_eq!(config.server.shutdown_timeout, Duration::from_secs(5));
}

#[test]
fn rejects_non_positive_shutdown_timeout() {
    let yaml = "server:\n\
         \x20 data_plane_addr: \"127.0.0.1:18080\"\n\
         \x20 admin_addr: \"127.0.0.1:18081\"\n\
         \x20 shutdown_timeout: 0\n\
         upstream:\n\
         \x20 url: \"http://127.0.0.1:18082\"\n";
    let error = Config::from_str(yaml, "<test config>").unwrap_err();
    assert!(error.to_string().contains("shutdown_timeout"));
}

#[test]
fn parses_observability_log_level_with_default() {
    let default_config = Config::from_str(&base_yaml(), "<test config>").unwrap();
    assert_eq!(default_config.observability.log_level, LogLevel::Info);

    let yaml = format!("{}observability:\n\x20 log_level: debug\n", base_yaml());
    let config = Config::from_str(&yaml, "<test config>").unwrap();
    assert_eq!(config.observability.log_level, LogLevel::Debug);
}

#[test]
fn rejects_unknown_log_level() {
    let yaml = format!("{}observability:\n\x20 log_level: loud\n", base_yaml());
    let error = Config::from_str(&yaml, "<test config>").unwrap_err();
    assert!(error.to_string().contains("log_level"));
}

#[test]
fn parses_environment_label_allowlist_with_default() {
    let default_config = Config::from_str(&base_yaml(), "<test config>").unwrap();
    assert_eq!(
        default_config.observability.environment_label_allowlist,
        ["stage", "preprod", "prod", "production"]
    );

    let yaml = format!(
        "{}observability:\n\x20 log_level: debug\n\x20 environment_label_allowlist: [dev, prod]\n",
        base_yaml()
    );
    let config = Config::from_str(&yaml, "<test config>").unwrap();
    assert_eq!(
        config.observability.environment_label_allowlist,
        ["dev", "prod"]
    );
}

#[test]
fn rejects_empty_environment_label_allowlist() {
    let yaml = format!(
        "{}observability:\n\x20 environment_label_allowlist: []\n",
        base_yaml()
    );
    let error = Config::from_str(&yaml, "<test config>").unwrap_err();
    assert!(
        error.to_string().contains("environment_label_allowlist"),
        "an empty allowlist would map every environment to other: {error}"
    );
}

#[test]
fn extracts_hot_reloadable_runtime_settings() {
    let yaml = format!(
        "{}\
             ingest:\n\
             \x20 success_status_code: 200\n\
             queue:\n\
             \x20 dir: \"/tmp/wal\"\n\
             \x20 max_age: 2h\n\
             batch:\n\
             \x20 max_items: 7\n\
             rate_limits:\n\
             \x20 defaults:\n\
             \x20 \x20 event:\n\
             \x20 \x20 \x20 rate: 5\n\
             \x20 \x20 \x20 burst: 5\n\
             observability:\n\
             \x20 log_level: warn\n",
        base_yaml()
    );
    let config = Config::from_str(&yaml, "<test config>").unwrap();
    let runtime = config.runtime_settings();

    assert_eq!(runtime.ingest.success_status_code, 200);
    assert_eq!(runtime.queue_max_age, Duration::from_secs(2 * 60 * 60));
    assert_eq!(runtime.batch.max_items, 7);
    assert_eq!(runtime.observability.log_level, LogLevel::Warn);
    assert_eq!(
        runtime.rate_limits.defaults.event,
        Some(Rule {
            rate: 5.0,
            burst: 5
        })
    );
    assert_eq!(
        runtime.healthcheck.path, "/",
        "the healthcheck section is part of the hot-reloadable runtime settings"
    );
}
