//! End-to-end tests for asynchronous delivery: queued payloads are forwarded
//! to the `Upstream` by the delivery worker, with retry/backoff handling of
//! the documented error classes (per ADR-0002).

mod support;

use std::time::Duration;

use support::{MockUpstream, UpstreamResponse, http_client, metric_value, scrape_metrics};

use std::io::Read as _;

/// Spins up the service with the given response plan for delivery requests
/// on the envelope route. Active health probes always receive `200`, so
/// response sequences stay deterministic.
fn start_delivery(upstream_responses: Vec<UpstreamResponse>) -> (support::TestApp, MockUpstream) {
    let upstream = MockUpstream::start(UpstreamResponse::ok("ignored"));
    upstream.set_responses_for_path("/api/42/envelope/", upstream_responses);
    let config = support::config_yaml_with(
        &upstream.url(),
        support::ephemeral_port(),
        support::ephemeral_port(),
        "",
    );
    let app = support::start_service(&config);
    (app, upstream)
}

/// Spins up the service with an `Upstream` URL carrying a path prefix and
/// a response plan for the prefixed envelope route.
fn start_delivery_with_prefix() -> (support::TestApp, MockUpstream) {
    let upstream = MockUpstream::start(UpstreamResponse::ok("stored"));
    upstream.set_responses_for_path(
        "/internal/sentry/api/42/envelope/",
        vec![UpstreamResponse::ok("stored")],
    );
    let config = support::config_yaml_with(
        &format!("{}/internal/sentry", upstream.url()),
        support::ephemeral_port(),
        support::ephemeral_port(),
        "",
    );
    let app = support::start_service(&config);
    (app, upstream)
}

/// Posts a single ingestion request through the Data Plane.
fn ingest(app: &support::TestApp, body: &str) {
    let response = http_client()
        .post(format!(
            "{}/api/42/envelope/?sentry_key=abc123",
            app.data_plane_url
        ))
        .header(
            "X-Sentry-Auth",
            "Sentry sentry_key=abc123, sentry_version=7",
        )
        .header("Content-Type", "application/json")
        .body(body.to_string())
        .send()
        .expect("ingestion request");
    assert_eq!(response.status().as_u16(), 201);
}

/// Ingests a valid envelope item on the envelope route.
fn ingest_envelope(app: &support::TestApp, message: &str, key: &str) {
    ingest_envelope_with_auth_and_key(
        app,
        message,
        key,
        &format!("Sentry sentry_key={key}, sentry_version=7"),
    );
}

/// Ingests a valid envelope item with a verbatim `X-Sentry-Auth` header.
fn ingest_envelope_with_auth(app: &support::TestApp, message: &str, auth_header: &str) {
    ingest_envelope_with_auth_and_key(app, message, "abc123", auth_header);
}

/// Ingests a valid envelope item with a verbatim `X-Sentry-Auth` header and
/// an explicit `sentry_key` query parameter.
fn ingest_envelope_with_auth_and_key(
    app: &support::TestApp,
    message: &str,
    key: &str,
    auth_header: &str,
) {
    let item = format!("{{\"message\":\"{message}\"}}");
    let envelope = format!(
        "{{\"event_id\":\"{}\"}}\n{{\"type\":\"event\",\"length\":{}}}\n{}\n",
        "11111111111111111111111111111111",
        item.len(),
        item
    );
    let response = http_client()
        .post(format!(
            "{}/api/42/envelope/?sentry_key={key}",
            app.data_plane_url
        ))
        .header("X-Sentry-Auth", auth_header)
        .header("Content-Type", "application/x-sentry-envelope")
        .body(envelope)
        .send()
        .expect("ingestion request");
    assert_eq!(response.status().as_u16(), 201);
}

/// Ingests a valid envelope item authenticating via the query parameter
/// only (no `X-Sentry-Auth` header).
fn ingest_envelope_with_query_auth(app: &support::TestApp, message: &str, key: &str) {
    let item = format!("{{\"message\":\"{message}\"}}");
    let envelope = format!(
        "{{\"event_id\":\"{}\"}}\n{{\"type\":\"event\",\"length\":{}}}\n{}\n",
        "11111111111111111111111111111111",
        item.len(),
        item
    );
    let response = http_client()
        .post(format!(
            "{}/api/42/envelope/?sentry_key={key}",
            app.data_plane_url
        ))
        .header("Content-Type", "application/x-sentry-envelope")
        .body(envelope)
        .send()
        .expect("ingestion request");
    assert_eq!(response.status().as_u16(), 201);
}

#[test]
fn queued_payload_is_delivered_to_upstream_with_metadata() {
    let (app, upstream) = start_delivery(vec![UpstreamResponse::ok("stored")]);

    ingest(&app, r#"{"event_id":"aaa"}"#);

    support::wait_until(|| !support::non_probe_requests(&upstream).is_empty());
    let forwarded = &support::non_probe_requests(&upstream)[0];
    assert_eq!(forwarded.method, "POST");
    assert_eq!(forwarded.path, "/api/42/envelope/?sentry_key=abc123");
    assert_eq!(
        forwarded.header("x-sentry-auth"),
        Some("Sentry sentry_key=abc123, sentry_version=7")
    );
    assert_eq!(forwarded.header("content-type"), Some("application/json"));
    assert_eq!(forwarded.body, br#"{"event_id":"aaa"}"#.to_vec());
}

#[test]
fn delivery_applies_the_upstream_path_prefix() {
    let (app, upstream) = start_delivery_with_prefix();

    ingest(&app, r#"{"event_id":"aaa"}"#);

    // Active probes also carry the prefix; wait for the delivery itself.
    support::wait_until(|| {
        support::non_probe_requests(&upstream)
            .iter()
            .any(|request| request.path.contains("/api/42/envelope/"))
    });
    let forwarded = support::non_probe_requests(&upstream)
        .into_iter()
        .find(|request| request.path.contains("/api/42/envelope/"))
        .expect("delivered batch");
    assert_eq!(
        forwarded.path, "/internal/sentry/api/42/envelope/?sentry_key=abc123",
        "delivery must prepend the upstream URL path prefix"
    );
}

#[test]
fn upstream_500_is_retried_with_backoff_until_success() {
    let (app, upstream) = start_delivery(vec![
        UpstreamResponse::with_status(500),
        UpstreamResponse::with_status(503),
        UpstreamResponse::ok("ok"),
    ]);

    ingest(&app, "payload");

    support::wait_until(|| support::non_probe_requests(&upstream).len() >= 3);
    let requests = support::non_probe_requests(&upstream);
    assert_eq!(
        requests.len(),
        3,
        "payload must not be redelivered after 2xx"
    );
    assert!(requests.iter().all(|r| r.body == b"payload".to_vec()));
}

#[test]
fn throttled_429_pauses_the_worker_for_retry_after() {
    let mut response = UpstreamResponse::with_status(429);
    response.headers = vec![("Retry-After".to_string(), "1".to_string())];
    let (app, upstream) = start_delivery(vec![response, UpstreamResponse::ok("ok")]);

    ingest(&app, "payload");

    support::wait_until(|| support::non_probe_requests(&upstream).len() >= 2);
    let requests = support::non_probe_requests(&upstream);
    assert_eq!(requests.len(), 2);
    let retry_gap = requests[1]
        .recorded_at
        .duration_since(requests[0].recorded_at);
    assert!(
        retry_gap >= Duration::from_millis(900),
        "delivery must pause for the requested Retry-After, gap was {retry_gap:?}"
    );
}

#[test]
fn unrecoverable_4xx_drops_the_record_and_does_not_block_the_queue() {
    let (app, upstream) = start_delivery(vec![
        UpstreamResponse::with_status(400),
        UpstreamResponse::ok("ok"),
    ]);

    ingest(&app, "bad payload");
    ingest(&app, "good payload");

    support::wait_until(|| support::non_probe_requests(&upstream).len() >= 2);
    let requests = support::non_probe_requests(&upstream);
    assert_eq!(
        requests.len(),
        2,
        "the rejected record must be dropped after one attempt"
    );
    let mut delivered: Vec<&[u8]> = requests
        .iter()
        .map(|request| request.body.as_slice())
        .collect();
    delivered.sort();
    assert_eq!(
        delivered,
        [b"bad payload".as_slice(), b"good payload".as_slice()]
    );

    // The rejected record is counted in the spec'd drop reason.
    support::wait_until(|| {
        metric_value(
            &scrape_metrics(&app),
            "vestibule_queue_dropped_total",
            &[("reason", "upstream_4xx")],
        ) == Some(1.0)
    });
}

#[test]
fn upstream_timeout_is_retried_and_delivered_on_the_next_attempt() {
    let upstream = MockUpstream::start(UpstreamResponse::ok("ignored"));
    upstream.set_responses_for_path(
        "/api/42/envelope/",
        vec![
            UpstreamResponse::with_status(200).with_latency(Duration::from_millis(800)),
            UpstreamResponse::ok("ok"),
        ],
    );
    let config = format!(
        "server:\n\
         \x20 data_plane_addr: \"127.0.0.1:{}\"\n\
         \x20 admin_addr: \"127.0.0.1:{}\"\n\
         upstream:\n\
         \x20 url: \"{}\"\n\
         \x20 timeout: 200ms\n\
         \x20 healthcheck:\n\
         \x20 \x20 path: \"{}\"\n\
         queue:\n\
         \x20 dir: \"{}\"\n",
        support::ephemeral_port(),
        support::ephemeral_port(),
        upstream.url(),
        support::PROBE_PATH,
        support::tempdir().display(),
    );
    let app = support::start_service(&config);

    ingest(&app, "payload");

    support::wait_until(|| support::non_probe_requests(&upstream).len() >= 2);
    let requests = support::non_probe_requests(&upstream);
    assert!(requests.iter().any(|r| r.body == b"payload".to_vec()));
}

#[test]
fn compatible_envelopes_are_merged_into_one_gzip_request() {
    // The Upstream fails, so Upstream Health turns Unhealthy and the
    // dispatcher buffers both records instead of claiming them. Flipping the
    // Upstream back to 200 makes the health transition claim both records in
    // one pass, so the merge no longer depends on where the second post lands
    // relative to a flush tick.
    let upstream = MockUpstream::start(UpstreamResponse::with_status(503));
    let config = support::config_yaml_with_fast_healthcheck(
        &upstream.url(),
        support::ephemeral_port(),
        support::ephemeral_port(),
        "batch:\n  max_items: 2\n",
    );
    let app = support::start_service(&config);

    support::wait_until_health(&app, false);

    ingest_envelope(&app, "first", "abc123");
    ingest_envelope(&app, "second", "abc123");

    upstream.set_response(UpstreamResponse::ok("stored"));

    // A drained queue means both records were delivered and committed, so a
    // regression that seals them separately is visible as two requests.
    support::wait_until(|| support::queue_items_at(&app.admin_url) == Some(0.0));
    let requests = support::non_probe_requests(&upstream);
    assert_eq!(
        requests.len(),
        1,
        "both records must merge into one request"
    );
    let request = &requests[0];
    assert_eq!(request.path, "/api/42/envelope/?sentry_key=abc123");
    assert_eq!(
        request.header("content-type"),
        Some("application/x-sentry-envelope")
    );
    assert_eq!(request.header("content-encoding"), Some("gzip"));

    let mut decoder = flate2::read::GzDecoder::new(&request.body[..]);
    let mut body = Vec::new();
    decoder
        .read_to_end(&mut body)
        .expect("gunzip merged envelope");
    let text = String::from_utf8(body).expect("envelope is utf8");
    assert!(text.contains("\"first\""), "merged body: {text}");
    assert!(text.contains("\"second\""), "merged body: {text}");
}

#[test]
fn same_sentry_key_but_different_auth_headers_are_never_merged() {
    let upstream = MockUpstream::start(UpstreamResponse::ok("ignored"));
    let config = support::config_yaml_with(
        &upstream.url(),
        support::ephemeral_port(),
        support::ephemeral_port(),
        "batch:\n  max_items: 4\n",
    );
    let app = support::start_service(&config);

    ingest_envelope_with_auth(&app, "first", "Sentry sentry_key=abc123, sentry_version=7");
    ingest_envelope_with_auth(&app, "second", "Sentry sentry_key=abc123, sentry_version=8");

    support::wait_until(|| !support::non_probe_requests(&upstream).is_empty());
    let requests = support::non_probe_requests(&upstream);
    assert_eq!(
        requests.len(),
        2,
        "records with the same sentry_key but different auth headers must not merge"
    );
    let auths: Vec<_> = requests
        .iter()
        .map(|request| request.header("x-sentry-auth"))
        .collect();
    assert!(
        auths.contains(&Some("Sentry sentry_key=abc123, sentry_version=7")),
        "each record must keep its own auth header, got {auths:?}"
    );
    assert!(
        auths.contains(&Some("Sentry sentry_key=abc123, sentry_version=8")),
        "each record must keep its own auth header, got {auths:?}"
    );
}

#[test]
fn header_auth_and_query_auth_are_never_merged() {
    let upstream = MockUpstream::start(UpstreamResponse::ok("ignored"));
    let config = support::config_yaml_with(
        &upstream.url(),
        support::ephemeral_port(),
        support::ephemeral_port(),
        "batch:\n  max_items: 4\n",
    );
    let app = support::start_service(&config);

    ingest_envelope(&app, "first", "abc123");
    ingest_envelope_with_query_auth(&app, "second", "abc123");

    support::wait_until(|| !support::non_probe_requests(&upstream).is_empty());
    let requests = support::non_probe_requests(&upstream);
    assert_eq!(
        requests.len(),
        2,
        "header-authenticated and query-authenticated records must not merge"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.header("x-sentry-auth").is_some()),
        "the header-authenticated record must keep its auth header"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.header("x-sentry-auth").is_none()),
        "the query-authenticated record must not gain an auth header"
    );
}

#[test]
fn different_sentry_keys_are_never_merged() {
    let upstream = MockUpstream::start(UpstreamResponse::ok("ignored"));
    let config = support::config_yaml_with(
        &upstream.url(),
        support::ephemeral_port(),
        support::ephemeral_port(),
        "batch:\n  max_items: 4\n",
    );
    let app = support::start_service(&config);

    ingest_envelope(&app, "first", "abc123");
    ingest_envelope(&app, "second", "def456");

    support::wait_until(|| support::non_probe_requests(&upstream).len() >= 2);
    let requests = support::non_probe_requests(&upstream);
    assert_eq!(
        requests.len(),
        2,
        "records with different keys must not merge"
    );
    let keys: Vec<&str> = requests
        .iter()
        .map(|request| request.path.split("sentry_key=").nth(1))
        .collect::<Option<Vec<&str>>>()
        .expect("recorded requests carry the sentry_key parameter");
    let mut keys = keys;
    keys.sort();
    assert_eq!(keys, ["abc123", "def456"]);
}

#[test]
fn a_single_envelope_record_is_flushed_after_flush_interval() {
    let upstream = MockUpstream::start(UpstreamResponse::ok("ignored"));
    let config = support::config_yaml_with(
        &upstream.url(),
        support::ephemeral_port(),
        support::ephemeral_port(),
        "batch:\n  max_items: 100\n  flush_interval: 50ms\n",
    );
    let app = support::start_service(&config);

    ingest_envelope(&app, "single", "abc123");

    support::wait_until(|| !support::non_probe_requests(&upstream).is_empty());
    let requests = support::non_probe_requests(&upstream);
    assert_eq!(requests.len(), 1, "exactly one flush must happen");
    let request = &requests[0];
    assert_eq!(request.path, "/api/42/envelope/?sentry_key=abc123");
    assert!(
        request.header("content-encoding").is_none(),
        "a single-record batch is forwarded verbatim"
    );
    assert!(String::from_utf8_lossy(&request.body).contains("\"single\""));
}

/// Regression test for the chaos-found stall (ticket 40): when the worker
/// job channel saturates (a slow Upstream plus a burst of distinct-
/// credential records sealed on one flush tick), the dispatcher must apply
/// backpressure instead of dropping jobs — the queue must drain completely
/// and every record must be delivered exactly once.
#[test]
fn a_saturated_job_channel_never_drops_records_or_stalls_the_queue() {
    // One slow worker: each delivery attempt occupies the worker long
    // enough for sealed jobs to overflow the 64-slot job channel.
    let upstream = MockUpstream::start(
        UpstreamResponse::ok("upstream body").with_latency(Duration::from_millis(50)),
    );
    let config = support::config_yaml_with(
        &upstream.url(),
        support::ephemeral_port(),
        support::ephemeral_port(),
        "batch:\n\
         \x20 max_items: 1000\n\
         \x20 max_bytes: 10485760\n\
         \x20 flush_interval: 50ms\n\
         \x20 workers: 1\n\
         \x20 max_requests_per_sec: 1000\n",
    );
    let app = support::start_service(&config);
    support::wait_until_health(&app, true);

    // 100 records with distinct credentials: 100 merge groups sealed across
    // flush ticks produce far more jobs than the 64-slot channel holds.
    for index in 0..100 {
        ingest_envelope_with_auth_and_key(
            &app,
            &format!("saturated-{index:03}"),
            &format!("key-{index:03}"),
            &format!("Sentry sentry_key=key-{index:03}, sentry_version=7"),
        );
    }

    // The Upstream recovers (responses become instant): every record must
    // reach the mock Upstream, exactly once, and the queue checkpoint must
    // catch up (queue drained to zero).
    upstream.set_response(UpstreamResponse::ok("upstream body"));
    support::wait_until_within(Duration::from_secs(30), || {
        delivered_credentials(&upstream).len() >= 100
    });

    // Exactly-once, per record: credentials are the record identity (each
    // record here carries a distinct `X-Sentry-Auth`, and records with
    // distinct credentials never merge), so the delivered credentials must
    // be the expected multiset — every record once, none lost or duplicated.
    let mut delivered = delivered_credentials(&upstream);
    let mut expected: Vec<String> = (0..100)
        .map(|index| format!("Sentry sentry_key=key-{index:03}, sentry_version=7"))
        .collect();
    delivered.sort();
    expected.sort();
    assert_eq!(
        delivered, expected,
        "every record must be delivered exactly once"
    );
    support::wait_until_within(Duration::from_secs(10), || {
        support::queue_items_at(&app.admin_url) == Some(0.0)
    });
}

/// The `X-Sentry-Auth` credential of every non-probe request recorded by the
/// mock Upstream, one entry per delivered record.
fn delivered_credentials(upstream: &MockUpstream) -> Vec<String> {
    support::non_probe_requests(upstream)
        .into_iter()
        .map(|request| {
            request
                .header("x-sentry-auth")
                .expect("delivered requests carry the record's X-Sentry-Auth")
                .to_owned()
        })
        .collect()
}
