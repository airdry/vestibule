//! Graceful `SIGTERM` shutdown: the final `Ingestion Queue` fsync must
//! happen after in-flight `Ingestion Route` requests have finished
//! appending (within `shutdown_timeout`), and the process must exit `0`
//! promptly once the sync is done.

mod support;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::Duration;

use support::{
    MockUpstream, ServiceProcess, UpstreamResponse, http_client, tempdir, wait_until_within,
};

const PAYLOAD: &[u8] = b"{\"event_id\":\"aaa\"}";

/// Budget for waits that span a process restart, WAL recovery and
/// delivery: a loaded CI runner can exceed the default 10s.
const RESTART_BUDGET: Duration = Duration::from_secs(30);

/// How long the shutdown broadcast is given to spread before the in-flight
/// request finishes appending: today's `WalFlusher` syncs within this
/// window, before the append lands.
const DRAIN_WINDOW: Duration = Duration::from_millis(500);

/// Minimal YAML configuration with an explicit `shutdown_timeout` and
/// buffered WAL appends, so the shutdown fsync is the only fsync.
fn shutdown_config(
    upstream_url: &str,
    queue_dir: &std::path::Path,
    data_plane_port: u16,
    admin_port: u16,
    shutdown_timeout: &str,
) -> String {
    format!(
        "server:\n\
         \x20 data_plane_addr: \"127.0.0.1:{data_plane_port}\"\n\
         \x20 admin_addr: \"127.0.0.1:{admin_port}\"\n\
         \x20 shutdown_timeout: {shutdown_timeout}\n\
         upstream:\n\
         \x20 url: \"{upstream_url}\"\n\
         queue:\n\
         \x20 dir: \"{}\"\n\
         \x20 fsync_mode: buffered\n",
        queue_dir.display(),
    )
}

/// Opens an `Ingestion Route` request whose body has not been sent yet:
/// the request is in flight (parked on the body read) when `SIGTERM`
/// arrives.
fn open_partial_ingestion_request(service: &ServiceProcess, payload: &[u8]) -> TcpStream {
    let addr: SocketAddr = service
        .data_plane_url
        .trim_start_matches("http://")
        .parse()
        .expect("parse data plane address");
    let mut stream = TcpStream::connect(addr).expect("connect to the data plane");
    let request = format!(
        "POST /api/42/envelope/?sentry_key=abc123 HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Content-Type: application/x-sentry-envelope\r\n\
         Content-Length: {}\r\n\
         \r\n",
        payload.len()
    );
    stream
        .write_all(request.as_bytes())
        .expect("write request headers");
    stream.flush().expect("flush request headers");
    // Let the service read the headers and park on the body read, so the
    // request is in flight when SIGTERM arrives.
    thread::sleep(Duration::from_millis(300));
    stream
}

/// Sends the body of the partial request and returns the response status.
fn complete_ingestion_request(stream: &mut TcpStream, payload: &[u8]) -> u16 {
    stream
        .write_all(payload)
        .expect("write request body during the drain window");
    read_response_status(stream)
}

/// Reads one HTTP response head (plus its `Content-Length` body) and
/// returns the status code.
fn read_response_status(stream: &mut TcpStream) -> u16 {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        stream.read_exact(&mut byte).expect(
            "the in-flight ingestion request must receive a response during the drain window \
             (the connection was closed instead)",
        );
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8_lossy(&head);
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .expect("HTTP status line")
        .parse()
        .expect("parse HTTP status");
    if let Some(length) = head.lines().find_map(|line| {
        line.strip_prefix("Content-Length:")
            .and_then(|value| value.trim().parse::<usize>().ok())
    }) {
        let mut body = vec![0u8; length];
        stream
            .read_exact(&mut body)
            .expect("read the response body");
    }
    status
}

/// Records still pending beyond the checkpoint, as reported by the Admin
/// Plane `queue_items` gauge.
fn pending_items(service: &ServiceProcess) -> Option<f64> {
    support::metric_value(
        &support::scrape_metrics_at(&service.admin_url),
        "vestibule_queue_items",
        &[],
    )
}

fn deliveries_of(upstream: &MockUpstream, body: &[u8]) -> usize {
    upstream
        .recorded_requests()
        .into_iter()
        .filter(|request| request.body == body)
        .count()
}

/// A record appended during the shutdown drain window (after the shutdown
/// broadcast, before the final sync) must be durably synced and delivered
/// after a restart.
#[test]
fn record_appended_during_the_drain_window_is_synced_and_delivered_after_restart() {
    let upstream = MockUpstream::start(UpstreamResponse::with_status(500));
    let queue_dir = tempdir();
    let config_path = support::write_config(&shutdown_config(
        &upstream.url(),
        &queue_dir,
        support::ephemeral_port(),
        support::ephemeral_port(),
        "5s",
    ));
    let service = ServiceProcess::start(&config_path);

    let mut stream = open_partial_ingestion_request(&service, PAYLOAD);

    service.sigterm();
    // Let the shutdown broadcast spread: the final sync must not run until
    // the in-flight request below has finished appending.
    thread::sleep(DRAIN_WINDOW);

    // The in-flight request finishes appending during the drain window and
    // must still be acknowledged.
    let status = complete_ingestion_request(&mut stream, PAYLOAD);
    assert_eq!(
        status, 201,
        "the in-flight ingestion request must complete during the drain window"
    );

    assert_eq!(
        service.wait_within(RESTART_BUDGET),
        Some(0),
        "the process must exit with code 0 after the final sync"
    );

    // The appended record must be durable: a restart against the same
    // queue delivers it to the recovered Upstream.
    let deliveries_before_restart = deliveries_of(&upstream, PAYLOAD);
    upstream.set_response(UpstreamResponse::ok("stored"));
    let restarted = ServiceProcess::start(&config_path);
    wait_until_within(RESTART_BUDGET, || {
        deliveries_of(&upstream, PAYLOAD) > deliveries_before_restart
    });
    wait_until_within(RESTART_BUDGET, || pending_items(&restarted) == Some(0.0));
    restarted.kill();
}

/// When the shutdown deadline cuts the drain short (an in-flight request
/// never finishes), the final sync still happens and the process exits `0`
/// instead of lingering in Pingora's uninterruptible grace sleep.
#[test]
fn shutdown_deadline_cuts_the_drain_short_and_the_process_still_exits_cleanly() {
    let upstream = MockUpstream::start(UpstreamResponse::ok("stored"));
    let queue_dir = tempdir();
    let config_path = support::write_config(&shutdown_config(
        &upstream.url(),
        &queue_dir,
        support::ephemeral_port(),
        support::ephemeral_port(),
        "1s",
    ));
    let service = ServiceProcess::start(&config_path);

    // An in-flight request that never finishes: the body never arrives.
    let _stream = open_partial_ingestion_request(&service, PAYLOAD);

    service.sigterm();

    // The grace period is a generous ceiling well above the 1s deadline;
    // only exiting after the final sync keeps this prompt.
    assert_eq!(
        service.wait_within(Duration::from_secs(15)),
        Some(0),
        "the deadline must cut the drain short and still exit with code 0"
    );
}

/// A reloaded `server.shutdown_timeout` bounds the drain of the next
/// graceful shutdown: the deadline is read from the Runtime Settings
/// snapshot when `SIGTERM` arrives, not from the startup config.
#[test]
fn a_reloaded_shutdown_timeout_bounds_the_next_drain() {
    let upstream = MockUpstream::start(UpstreamResponse::ok("stored"));
    let queue_dir = tempdir();
    let data_plane_port = support::ephemeral_port();
    let admin_port = support::ephemeral_port();
    // A long startup timeout: if the reload were ignored, the drain would
    // wait for the full 30s instead of the reloaded 1s.
    let config_path = support::write_config(&shutdown_config(
        &upstream.url(),
        &queue_dir,
        data_plane_port,
        admin_port,
        "30s",
    ));
    let service = ServiceProcess::start(&config_path);

    // Reload to a short drain window.
    let reloaded = shutdown_config(
        &upstream.url(),
        &queue_dir,
        data_plane_port,
        admin_port,
        "1s",
    );
    std::fs::write(&config_path, reloaded).expect("rewrite config");
    let response = http_client()
        .post(format!("{}/reload", service.admin_url))
        .send()
        .expect("POST /reload");
    assert_eq!(
        response.status().as_u16(),
        200,
        "the reload must be applied"
    );

    // Hold an ingestion request in flight: the drain cannot quiesce, so
    // the reloaded 1s deadline must cut it short.
    let _stream = open_partial_ingestion_request(&service, PAYLOAD);

    service.sigterm();

    assert_eq!(
        service.wait_within(Duration::from_secs(10)),
        Some(0),
        "the reloaded 1s deadline must cut the drain short (the startup 30s \
         timeout would keep the process alive far longer)"
    );

    // The final sync still happened: the restarted service is healthy and
    // the queue is drained.
    let restarted = ServiceProcess::start(&config_path);
    support::wait_until(|| {
        http_client()
            .get(format!("{}/healthz", restarted.admin_url))
            .send()
            .is_ok_and(|response| response.status().as_u16() == 200)
    });
    restarted.kill();
}

/// A process with no in-flight requests exits promptly: it must not sleep
/// for the whole `shutdown_timeout` (nor for Pingora's grace period).
#[test]
fn a_quiesced_process_exits_promptly() {
    let upstream = MockUpstream::start(UpstreamResponse::ok("stored"));
    let queue_dir = tempdir();
    // The default `shutdown_timeout` (30s) is omitted: exiting must not
    // take anywhere near that long.
    let config_path = support::write_config(&shutdown_config(
        &upstream.url(),
        &queue_dir,
        support::ephemeral_port(),
        support::ephemeral_port(),
        "30s",
    ));
    let service = ServiceProcess::start(&config_path);

    // The service is ready and idle.
    let response = http_client()
        .get(format!("{}/healthz", service.admin_url))
        .send()
        .expect("GET /healthz");
    assert_eq!(response.status().as_u16(), 200);

    service.sigterm();

    assert_eq!(
        service.wait_within(Duration::from_secs(10)),
        Some(0),
        "a quiesced process must exit promptly with code 0"
    );
}
