//! Asynchronous batched delivery of `Ingestion Queue` records to the
//! `Upstream`.
//!
//! A dispatcher claims records from the queue and groups compatible
//! `/envelope/` records by `(project route, credentials)`. Groups are
//! flushed into outbound requests at `max_items`, `max_bytes` or
//! `flush_interval`. A pool of delivery workers sends each sealed batch to
//! the `Upstream`, retrying transient failures with exponential backoff and
//! pausing on `429` for the requested `Retry-After` duration (ADR-0002).
//! A shared token-bucket drain throttle bounds the outbound request rate;
//! the worker count bounds concurrency. Record completions flow back to the
//! dispatcher, which advances the durable checkpoint only over contiguous
//! prefixes so out-of-order retries never skip pending records.

use std::collections::HashMap;
use std::io::Write as _;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use flate2::write::GzEncoder;
use pingora::server::ShutdownWatch;
use pingora::services::background::BackgroundService;
use reqwest::StatusCode;
use tokio::sync::mpsc;

use crate::codec::{Envelope, Payload};
use crate::config::{SharedSettings, UpstreamTarget};
use crate::health::UpstreamHealthTracker;
use crate::ingestion::ForwardedMetadata;
use crate::metrics::{Metrics, status_class};
use crate::wal::lock_wal;
use crate::wal::{PendingRecord, Position, Wal};

/// Tuning knobs of the delivery retry strategy.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Backoff after the first retryable failure; doubles up to `max_backoff`.
    pub initial_backoff: Duration,
    /// Upper bound of the exponential backoff.
    pub max_backoff: Duration,
    /// Wait between polls while the queue is empty.
    pub empty_poll_interval: Duration,
    /// Upper bound for `Retry-After` pauses.
    pub retry_after_cap: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            empty_poll_interval: Duration::from_millis(100),
            retry_after_cap: Duration::from_secs(300),
        }
    }
}

/// How a single delivery attempt ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Decision {
    /// `2xx`, or an unrecoverable `4xx` whose records must be dropped.
    Commit,
    /// Transient failure (5xx, network error): try again later.
    Retry,
    /// `429 Too Many Requests`: pause for the given duration.
    Pause(Duration),
}

/// Errors surfaced when assembling the delivery worker pool.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryPoolError {
    #[error("failed to build the delivery client: {0}")]
    ClientBuild(#[source] reqwest::Error),
}

/// Forwards `Ingestion Queue` records to the `Upstream` through a bounded
/// worker pool with a shared drain-rate limit. Batch and queue-TTL
/// settings are read from the shared runtime settings snapshot on every
/// dispatch cycle, so hot-reloads apply without restarting the pool.
pub struct DeliveryPool {
    wal: Arc<Mutex<Wal>>,
    client: reqwest::Client,
    upstream: UpstreamTarget,
    policy: RetryPolicy,
    settings: SharedSettings,
    health: Arc<UpstreamHealthTracker>,
    metrics: Arc<Metrics>,
}

impl DeliveryPool {
    /// Builds the pool with a shared HTTP client honoring the configured
    /// `Upstream` timeout.
    ///
    /// # Errors
    ///
    /// Returns the setup error when the HTTP client cannot be constructed.
    pub fn new(
        wal: Arc<Mutex<Wal>>,
        upstream: UpstreamTarget,
        policy: RetryPolicy,
        settings: SharedSettings,
        health: Arc<UpstreamHealthTracker>,
        metrics: Arc<Metrics>,
    ) -> Result<Self, DeliveryPoolError> {
        let client = reqwest::Client::builder()
            .timeout(upstream.timeout)
            .build()
            .map_err(DeliveryPoolError::ClientBuild)?;
        Ok(Self {
            wal,
            client,
            upstream,
            policy,
            settings,
            health,
            metrics,
        })
    }

    /// Drains the queue until shutdown is requested, then flushes open
    /// batches and returns.
    pub async fn run(&self, mut shutdown: ShutdownWatch) {
        let (jobs_tx, jobs_rx) = mpsc::channel::<Job>(64);
        let (events_tx, mut events_rx) = mpsc::channel::<Event>(64);
        let throttle = Arc::new(DrainThrottle::new(
            self.settings.load().batch.max_requests_per_sec,
        ));
        let jobs_rx = Arc::new(tokio::sync::Mutex::new(jobs_rx));
        let mut health_rx = self.health.subscribe();
        let worker_context = Arc::new(WorkerContext {
            client: self.client.clone(),
            target: self.upstream.clone(),
            policy: self.policy.clone(),
            health: Arc::clone(&self.health),
            metrics: Arc::clone(&self.metrics),
        });
        let mut spawned_workers = 0;

        let mut dispatcher = Dispatcher {
            wal: Arc::clone(&self.wal),
            settings: Arc::clone(&self.settings),
            ledger: Ledger::default(),
            groups: HashMap::new(),
            seq: 0,
            jobs_tx,
        };
        let mut flush_interval = self.settings.load().batch.flush_interval;
        let mut interval = tokio::time::interval(flush_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            // Apply the current runtime settings snapshot: worker pool size,
            // drain throttle rate and the queue record TTL.
            let snapshot = self.settings.load_full();
            let desired_workers = snapshot.batch.workers.max(1);
            while spawned_workers < desired_workers {
                spawned_workers += 1;
                tokio::spawn(run_worker(
                    Arc::clone(&worker_context),
                    Arc::clone(&jobs_rx),
                    events_tx.clone(),
                    Arc::clone(&throttle),
                    shutdown.clone(),
                ));
            }
            throttle.set_rate(snapshot.batch.max_requests_per_sec);
            lock_wal(&self.wal).set_max_age(snapshot.queue_max_age);

            // While Upstream Health is Unhealthy, workers pause: records
            // stay buffered in the Ingestion Queue instead of being claimed
            // and delivered.
            let healthy = self.health.is_healthy();
            if healthy {
                dispatcher.claim_records();
            }
            tokio::select! {
                _ = shutdown.changed() => {
                    dispatcher.seal_all();
                    return;
                }
                event = events_rx.recv() => match event {
                    Some(event) => dispatcher.on_event(event),
                    None => return,
                },
                _ = interval.tick() => {
                    if healthy {
                        dispatcher.seal_all();
                    }
                    if snapshot.batch.flush_interval != flush_interval {
                        flush_interval = snapshot.batch.flush_interval;
                        interval = tokio::time::interval(flush_interval);
                        interval.set_missed_tick_behavior(
                            tokio::time::MissedTickBehavior::Delay,
                        );
                    }
                }
                changed = health_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

#[async_trait]
impl BackgroundService for DeliveryPool {
    async fn start(&self, shutdown: ShutdownWatch) {
        self.run(shutdown).await;
    }
}

/// One sealed outbound unit delivered by a worker as a single HTTP request.
struct Job {
    ids: Vec<usize>,
    request: OutboundRequest,
}

#[derive(Debug)]
struct OutboundRequest {
    url: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

/// Completion report flowing from workers back to the dispatcher.
#[derive(Debug)]
enum Event {
    Done(Vec<usize>),
}

/// The dispatcher owns claim/group/ledger state for one `run` invocation.
struct Dispatcher {
    wal: Arc<Mutex<Wal>>,
    settings: SharedSettings,
    ledger: Ledger,
    groups: HashMap<GroupKey, Vec<Claim>>,
    seq: usize,
    jobs_tx: mpsc::Sender<Job>,
}

/// A record claimed from the queue and pending delivery.
struct Claim {
    seq: usize,
    position: Position,
    record: QueuedRecord,
}

/// The grouping key of compatible envelope records: identical route
/// (project) and verbatim credentials. The credential identity is the
/// full `X-Sentry-Auth` header value, or the `sentry_key` query
/// parameter when the header is absent — a merged request forwards only
/// the first record's headers, so records whose credentials differ in
/// any way must never share a group (ADR-0002).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct GroupKey {
    route: String,
    credential: String,
}

/// A queued record split into its raw parts and its parsed envelope form.
struct QueuedRecord {
    route: String,
    metadata: ForwardedMetadata,
    body: Vec<u8>,
    envelope: Option<Envelope>,
}

impl Dispatcher {
    /// Claims records from the queue while the job channel has capacity.
    fn claim_records(&mut self) {
        while self.jobs_tx.capacity() > 0 {
            let pending = { lock_wal(&self.wal).next_record() };
            let pending = match pending {
                Ok(Some(pending)) => pending,
                Ok(None) => return,
                Err(error) => {
                    crate::log_error!("delivery", "failed to read the ingestion queue: {error}");
                    return;
                }
            };
            let claim = self.register(pending);
            self.add(claim);
        }
    }

    fn register(&mut self, pending: PendingRecord) -> Claim {
        let claim = Claim {
            seq: self.seq,
            position: pending.position,
            record: QueuedRecord {
                route: pending.record.route.clone(),
                metadata: ForwardedMetadata::decode(&pending.record.auth),
                envelope: parse_envelope(&pending.record.route, &pending.record.body),
                body: pending.record.body,
            },
        };
        self.seq += 1;
        self.ledger.register(claim.seq, claim.position);
        claim
    }

    /// Routes a claim into a merge group or straight into an individual job.
    fn add(&mut self, claim: Claim) {
        let settings = self.settings.load();
        if claim.record.envelope.is_some() {
            let key = GroupKey {
                route: claim.record.route.clone(),
                credential: claim
                    .record
                    .metadata
                    .credential_identity()
                    .unwrap_or_default()
                    .to_string(),
            };
            let group = self.groups.entry(key.clone()).or_default();
            group.push(claim);
            let items = group.len();
            let bytes: usize = group.iter().map(|claim| claim.record.body.len()).sum();
            if items >= settings.batch.max_items || bytes as u64 >= settings.batch.max_bytes {
                self.seal(&key);
            }
        } else {
            let job = build_singleton_job(claim);
            self.send(job);
        }
    }

    /// Seals every open group.
    ///
    /// Backpressure: sealing stops as soon as the worker job channel is
    /// full. The remaining groups stay open and are re-sealed on a later
    /// flush tick, so a saturated channel can never make the dispatcher
    /// drop a claimed record (which would orphan its ledger entry and stall
    /// the queue checkpoint forever).
    fn seal_all(&mut self) {
        let keys: Vec<GroupKey> = self.groups.keys().cloned().collect();
        for key in keys {
            if self.jobs_tx.capacity() == 0 {
                return;
            }
            self.seal(&key);
        }
    }

    fn seal(&mut self, key: &GroupKey) {
        let Some(mut claims) = self.groups.remove(key) else {
            return;
        };
        while !claims.is_empty() {
            if self.jobs_tx.capacity() == 0 {
                // The channel filled up mid-group: keep the remaining
                // claims in the group for a later tick instead of dropping
                // their jobs.
                self.groups.insert(key.clone(), claims);
                return;
            }
            let job = build_next_job(&key.route, &mut claims);
            self.send(job);
        }
    }

    fn send(&self, job: Job) {
        if let Err(error) = self.jobs_tx.try_send(job) {
            crate::log_error!("delivery", "failed to enqueue a batch: {error}");
        }
    }

    fn on_event(&mut self, event: Event) {
        match event {
            Event::Done(ids) => {
                if let Some(position) = self.ledger.apply(&ids)
                    && let Err(error) = lock_wal(&self.wal).commit(position)
                {
                    crate::log_error!("delivery", "failed to commit the queue checkpoint: {error}");
                }
            }
        }
    }
}

/// Parses an envelope-route record body; `None` for non-envelope routes or
/// records the codec cannot parse (they are delivered individually).
fn parse_envelope(route: &str, body: &[u8]) -> Option<Envelope> {
    if !route.ends_with("/envelope/") {
        return None;
    }
    match Payload::parse_envelope(body) {
        Payload::Envelope(envelope) => Some(envelope),
        _ => None,
    }
}

/// Builds a single-record job that is forwarded verbatim.
fn build_singleton_job(claim: Claim) -> Job {
    let Claim {
        seq,
        position: _,
        record:
            QueuedRecord {
                route,
                metadata,
                body,
                ..
            },
    } = claim;
    Job {
        ids: vec![seq],
        request: OutboundRequest {
            url: target_url(&route, &metadata),
            headers: metadata.headers.clone(),
            body,
        },
    }
}

/// Builds jobs for one sealed group: a merged, gzip-compressed job for
/// compatible envelope claims, plus verbatim singleton jobs for any claim
/// without a parseable envelope.
/// Builds one job from the front of `claims`, draining exactly the claims
/// that compose it: a run of envelope claims becomes one merged,
/// gzip-compressed job; a non-envelope claim becomes a verbatim singleton
/// job (defensive fallback: it cannot join a merge group, so it is
/// delivered verbatim rather than dropped).
///
/// Building one job at a time lets the caller stop between jobs when the
/// worker job channel is full and keep the not-yet-built claims in their
/// merge group.
fn build_next_job(route: &str, claims: &mut Vec<Claim>) -> Job {
    debug_assert!(!claims.is_empty(), "build_next_job called with no claims");
    // A single-record batch is forwarded verbatim: nothing to merge.
    if claims.len() == 1 || claims[0].record.envelope.is_none() {
        let claim = claims.remove(0);
        return build_singleton_job(claim);
    }
    let mut envelopes: Vec<Envelope> = Vec::new();
    let mut ids: Vec<usize> = Vec::new();
    let mut metadata: Option<ForwardedMetadata> = None;
    let mut index = 0;
    while index < claims.len() {
        if claims[index].record.envelope.is_some() {
            let claim = claims.remove(index);
            if metadata.is_none() {
                metadata = Some(claim.record.metadata.clone());
            }
            ids.push(claim.seq);
            if let Some(envelope) = claim.record.envelope {
                envelopes.push(envelope);
            }
        } else {
            // A fallback claim stays in the list for a later singleton job.
            index += 1;
        }
    }
    let metadata = metadata.unwrap_or_default();
    let body = gzip(Envelope::merge(&envelopes).to_bytes());
    Job {
        ids,
        request: OutboundRequest {
            url: target_url(route, &metadata),
            headers: merged_headers(&metadata),
            body,
        },
    }
}

/// Headers for a merged request: credentials and framing headers, no
/// hop-by-hop content framing from the original requests.
fn merged_headers(metadata: &ForwardedMetadata) -> Vec<(String, String)> {
    let mut headers = vec![
        (
            "Content-Type".to_string(),
            "application/x-sentry-envelope".to_string(),
        ),
        ("Content-Encoding".to_string(), "gzip".to_string()),
    ];
    for (name, value) in &metadata.headers {
        let is_framing = name.eq_ignore_ascii_case("content-type")
            || name.eq_ignore_ascii_case("content-encoding")
            || name.eq_ignore_ascii_case("content-length");
        if !is_framing && !name.eq_ignore_ascii_case("host") {
            headers.push((name.clone(), value.clone()));
        }
    }
    headers
}

/// Gzips `bytes`; returns the input unchanged when compression fails.
fn gzip(bytes: Vec<u8>) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), flate2::Compression::default());
    if encoder.write_all(&bytes).is_err() {
        return bytes;
    }
    encoder.finish().unwrap_or(bytes)
}

/// Builds the URL path (with query) a record is forwarded to.
fn target_url(route: &str, metadata: &ForwardedMetadata) -> String {
    let mut target = route.to_string();
    if !metadata.query.is_empty() {
        target.push('?');
        target.push_str(&metadata.query);
    }
    target
}

/// Shared context handed to every delivery worker.
struct WorkerContext {
    client: reqwest::Client,
    target: UpstreamTarget,
    policy: RetryPolicy,
    health: Arc<UpstreamHealthTracker>,
    metrics: Arc<Metrics>,
}

async fn run_worker(
    context: Arc<WorkerContext>,
    jobs_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<Job>>>,
    events_tx: mpsc::Sender<Event>,
    throttle: Arc<DrainThrottle>,
    mut shutdown: ShutdownWatch,
) {
    while let Some(job) = { jobs_rx.lock().await.recv().await } {
        let mut backoff = context.policy.initial_backoff;
        loop {
            // Pause outbound delivery while Upstream Health is Unhealthy;
            // resume as soon as active probes restore Healthy.
            if !context.health.is_healthy() && !context.health.wait_healthy(&mut shutdown).await {
                return;
            }
            throttle.acquire().await;
            match send(&context, &job.request, job.ids.len()).await {
                Decision::Commit => {
                    let _ = events_tx.send(Event::Done(job.ids.clone())).await;
                    break;
                }
                Decision::Retry => {
                    tokio::select! {
                        _ = shutdown.changed() => return,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(context.policy.max_backoff);
                }
                Decision::Pause(pause) => {
                    tokio::select! {
                        _ = shutdown.changed() => return,
                        _ = tokio::time::sleep(pause) => {}
                    }
                }
            }
        }
    }
}

/// Performs one delivery attempt, classifies the outcome, records the
/// outbound RED metrics (`upstream_requests_total`,
/// `upstream_request_duration_seconds`, `upstream_batch_items`), and
/// reports passive failures (transport errors, timeouts, `502`/`503`/
/// `504`) to the health tracker.
async fn send(context: &WorkerContext, request: &OutboundRequest, items: usize) -> Decision {
    let start = Instant::now();
    let url = format!(
        "{}{}",
        context.target.base_url(),
        context.target.prefixed_path(&request.url)
    );
    let mut http = context.client.post(&url);
    for (name, value) in &request.headers {
        http = http.header(name, value);
    }
    let response = match http.body(request.body.clone()).send().await {
        Ok(response) => response,
        Err(error) => {
            crate::log_warn!("delivery", "request to Upstream failed: {error}");
            context.health.report_passive_failure();
            context
                .metrics
                .record_upstream_attempt("error", start.elapsed());
            return Decision::Retry;
        }
    };
    if matches!(response.status().as_u16(), 502..=504) {
        context.health.report_passive_failure();
    }
    let retry_after = response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok());
    let status = response.status();
    let status_class = status_class(status.as_u16());
    let decision = classify_response(
        status,
        retry_after,
        context.policy.initial_backoff,
        context.policy.retry_after_cap,
    );
    context
        .metrics
        .record_upstream_attempt(status_class, start.elapsed());
    if matches!(decision, Decision::Commit) {
        context.metrics.record_upstream_batch(items);
        // An unrecoverable `4xx` (anything but `429`) drops the whole batch:
        // the records are counted and the checkpoint commits past them.
        if (400..=499).contains(&status.as_u16()) && status.as_u16() != 429 {
            context.metrics.record_upstream_4xx_drops(items as u64);
        }
    }
    decision
}

/// Contiguous-prefix completion ledger: records complete out of order, but
/// the durable checkpoint only advances over fully completed prefixes.
#[derive(Default)]
struct Ledger {
    positions: Vec<Option<Position>>,
    done: std::collections::HashSet<usize>,
    next: usize,
}

impl Ledger {
    fn register(&mut self, seq: usize, position: Position) {
        while self.positions.len() <= seq {
            self.positions.push(None);
        }
        self.positions[seq] = Some(position);
    }

    /// Marks `ids` complete and returns the next checkpoint to commit: the
    /// position of the highest record in the newly completed contiguous
    /// prefix, if the prefix advanced.
    fn apply(&mut self, ids: &[usize]) -> Option<Position> {
        for id in ids {
            self.done.insert(*id);
        }
        let mut last = None;
        while self.next < self.positions.len() && self.done.contains(&self.next) {
            last = self.positions[self.next];
            self.next += 1;
        }
        last
    }
}

/// Token-bucket throttle bounding the outbound request rate. The rate is
/// hot-reloadable: `set_rate` swaps it while the token state persists.
struct DrainThrottle {
    rate: Mutex<f64>,
    state: Mutex<ThrottleState>,
}

struct ThrottleState {
    tokens: f64,
    last: tokio::time::Instant,
}

impl DrainThrottle {
    fn new(rate: f64) -> Self {
        Self {
            rate: Mutex::new(rate),
            state: Mutex::new(ThrottleState {
                tokens: rate,
                last: tokio::time::Instant::now(),
            }),
        }
    }

    /// Replaces the refill rate without resetting the token state.
    fn set_rate(&self, rate: f64) {
        *self
            .rate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = rate;
    }

    async fn acquire(&self) {
        loop {
            let rate = *self
                .rate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let wait = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let now = tokio::time::Instant::now();
                let elapsed = now.duration_since(state.last).as_secs_f64();
                state.tokens = (state.tokens + elapsed * rate).min(rate);
                state.last = now;
                if state.tokens >= 1.0 {
                    state.tokens -= 1.0;
                    return;
                }
                (1.0 - state.tokens) / rate
            };
            tokio::time::sleep(Duration::from_secs_f64(wait)).await;
        }
    }
}

/// Maps an `Upstream` response to a delivery decision.
fn classify_response(
    status: StatusCode,
    retry_after: Option<&str>,
    default_throttle: Duration,
    cap: Duration,
) -> Decision {
    match status.as_u16() {
        200..=299 => Decision::Commit,
        429 => {
            let pause = parse_retry_after(retry_after, cap).unwrap_or(default_throttle);
            Decision::Pause(pause)
        }
        400..=499 => {
            crate::log_warn!(
                "delivery",
                "dropping record after unrecoverable {status} response"
            );
            Decision::Commit
        }
        _ => Decision::Retry,
    }
}

/// Parses the `Retry-After` header (seconds form), capped at `cap`.
fn parse_retry_after(value: Option<&str>, cap: Duration) -> Option<Duration> {
    let seconds = value?.trim().parse::<u64>().ok()?;
    Some(Duration::from_secs(seconds).min(cap))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_response_statuses() {
        use Decision::{Commit, Pause, Retry};

        let default_backoff = Duration::from_secs(1);
        let cap = Duration::from_secs(300);
        let classify = |status: u16, retry_after: Option<&str>| {
            classify_response(
                StatusCode::from_u16(status).expect("test status codes are valid"),
                retry_after,
                default_backoff,
                cap,
            )
        };

        assert_eq!(classify(200, None), Commit);
        assert_eq!(classify(201, None), Commit);
        assert_eq!(classify(400, None), Commit);
        assert_eq!(classify(401, None), Commit);
        assert_eq!(classify(500, None), Retry);
        assert_eq!(classify(503, None), Retry);
        assert_eq!(classify(429, Some("2")), Pause(Duration::from_secs(2)));
        // Without Retry-After the default throttle applies.
        assert_eq!(classify(429, None), Pause(default_backoff));
    }

    #[test]
    fn parses_and_caps_retry_after_seconds() {
        let cap = Duration::from_secs(300);
        assert_eq!(
            parse_retry_after(Some("30"), cap),
            Some(Duration::from_secs(30))
        );
        assert_eq!(parse_retry_after(None, cap), None);
        assert_eq!(parse_retry_after(Some("tomorrow"), cap), None);
        // Absurd values are capped.
        assert_eq!(
            parse_retry_after(Some("9999999"), cap),
            Some(Duration::from_secs(300))
        );
    }

    #[test]
    fn ledger_commits_only_contiguous_prefixes() {
        let mut ledger = Ledger::default();
        let positions = [
            (
                0,
                Position {
                    segment_id: 1,
                    offset: 10,
                },
            ),
            (
                1,
                Position {
                    segment_id: 1,
                    offset: 20,
                },
            ),
            (
                2,
                Position {
                    segment_id: 1,
                    offset: 30,
                },
            ),
        ];
        for (seq, position) in positions {
            ledger.register(seq, position);
        }

        // Completing seq 1 and 2 first must NOT advance anything: seq 0 is
        // still outstanding.
        assert!(ledger.apply(&[1, 2]).is_none());

        // Completing seq 0 releases the full 0..2 prefix.
        let commit = ledger.apply(&[0]);
        assert_eq!(
            commit,
            Some(Position {
                segment_id: 1,
                offset: 30
            }),
            "the prefix commits at the highest contiguous position"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn drain_throttle_bounds_the_request_rate() {
        let throttle = DrainThrottle::new(10.0);
        let start = tokio::time::Instant::now();
        for _ in 0..12 {
            throttle.acquire().await;
        }
        // A full bucket of 10 tokens is consumed instantly; the next two
        // acquires must wait for the refill.
        assert!(start.elapsed() >= Duration::from_millis(190));
    }
}
