# Operations

Day-2 operation of `vestibule`: the Admin Plane endpoints, metrics,
logging, configuration reloads, graceful shutdown, and a troubleshooting
table. Reference material for the configuration keys lives in the
[configuration reference](configuration.md).

## The Admin Plane

The Admin Plane is a separate listener (`server.admin_addr`, default
`:8081`) serving the operational endpoints. Keep it off the public
internet.

| Endpoint | Method | Purpose |
|---|---|---|
| `/healthz` | GET | Liveness: `200` while the process serves, `503` when the Ingestion Queue directory is inaccessible. |
| `/readyz` | GET | Readiness: `200` normally, `503` only while draining (graceful shutdown). Deliberately **independent of Upstream Health** ([ADR-0003](adr/0003-readiness-independent-of-upstream-health.md)): during a Sentry outage, Kubernetes keeps routing SDK traffic into the buffer. |
| `/status` | GET | JSON snapshot: Upstream Health, queue utilization, reload state. |
| `/metrics` | GET | Prometheus text exposition (version 0.0.4). |
| `/reload` | POST | Triggers a configuration reload (same path as the file watcher and `SIGHUP`). |

### `GET /status`

```json
{
  "upstream": { "health": "healthy" },
  "queue": {
    "pending_bytes": 1048576,
    "segments": 3,
    "pending_items": 42,
    "oldest_entry_age_seconds": 12.5
  },
  "config": {
    "status": "loaded",
    "version": 3,
    "reloads": 3,
    "last_reload_error": null
  }
}
```

- `config.version` is `0` for the startup file and increments by one per
  accepted reload; a rejected reload leaves it untouched.
  `config.reloads` is an alias of the same counter.
- `config.status` is `"reload-failed"` while the last reload attempt
  failed; `last_reload_error` carries the validation error.
- `queue.oldest_entry_age_seconds` is the fastest "is the queue
  draining?" signal during an incident.

## Metrics

`GET /metrics` exposes RED metrics for the two traffic directions plus
queue and reload state. Label cardinality is bounded at the source:
`project_id` keeps its own label only for projects configured in
`rate_limits.projects` (everything else is `"other"`), and `environment`
passes through only values listed in
`observability.environment_label_allowlist` (everything else, including
missing values, is `"other"`).

### Inbound (Data Plane port)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `vestibule_http_requests_total` | counter | `direction="inbound"`, `route_type` (`ingest`/`passthrough`), `project_id`, `environment`, `status_class` | Every request accepted on the Data Plane port, counted exactly once. |
| `vestibule_http_request_duration_seconds` | histogram | `route_type` | Latency of Data Plane requests. |
| `vestibule_ingest_items_total` | counter | `project_id`, `environment`, `category` (`event`/`transaction`/`other`), `action` (`accepted`/`throttled`) | Per-item rate-limit outcomes. |

`status_class` buckets statuses as `1xx`/`2xx`/`3xx`/`4xx`/`5xx`.

### Outbound (delivery to the Upstream)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `vestibule_upstream_requests_total` | counter | `status_class` | Delivery attempts, by response class. |
| `vestibule_upstream_request_duration_seconds` | histogram | `status_class` | Delivery latency. |
| `vestibule_upstream_batch_items` | histogram | — | Queued records carried per completed outbound batch. |

### Queue, health and reload (scrape-time gauges)

| Metric | Type | Meaning |
|---|---|---|
| `vestibule_upstream_healthy` | gauge | `1` while Upstream Health is `Healthy`, `0` while `Unhealthy`. |
| `vestibule_queue_bytes` | gauge | On-disk bytes pending beyond the checkpoint. |
| `vestibule_queue_items` | gauge | Records pending beyond the checkpoint. |
| `vestibule_queue_segments` | gauge | Segment files on disk. |
| `vestibule_queue_oldest_age_seconds` | gauge | Age of the oldest pending record; `0` when drained. |
| `vestibule_queue_dropped_total` | counter | Records dropped, by `reason`: `ttl` (expired), `overflow` (evicted), `upstream_4xx` (rejected by Sentry), `corrupt` (unreadable frames). |
| `vestibule_config_reload_success` | gauge | `1` while the last reload succeeded, `0` after a rejected reload. |

### Suggested alerts

- `vestibule_upstream_healthy == 0` for > 1m — Sentry is unreachable;
  delivery is paused, the queue is growing.
- `rate(vestibule_queue_dropped_total{reason="overflow"}[5m]) > 0` — the
  disk budget is exhausted; increase `queue.max_bytes` or expect oldest
  data loss.
- `rate(vestibule_queue_dropped_total{reason="upstream_4xx"}[5m]) > 0` —
  Sentry is permanently rejecting deliveries (bad credentials, disabled
  project); those records are dropped after retries.
- `vestibule_config_reload_success == 0` — the last config edit was
  rejected; check `GET /status` → `last_reload_error`.
- `vestibule_queue_oldest_age_seconds` trending up while
  `vestibule_upstream_healthy == 1` — delivery is not keeping up; tune
  `batch.*`.

## Logging

Logs are structured JSON on stderr, one object per record:

```json
{"timestamp":"2026-11-30T12:00:00Z","level":"info","target":"vestibule::reload","message":"configuration reloaded (version 3)"}
```

| Field | Meaning |
|---|---|
| `timestamp` | ISO-8601 UTC |
| `level` | `trace`, `debug`, `info`, `warn`, `error` — filtered by the hot-reloadable `observability.log_level` |
| `target` | the emitting module |
| `message` | the record text |

The level filter is read from the shared settings snapshot on every
record, so a reload applies to the very next line.

## Reloading the configuration

All three triggers go through the same Reload Manager: load the YAML,
validate it, and atomically swap in a new Runtime Settings snapshot — or
reject it and keep the previous settings active.

| Trigger | Behavior |
|---|---|
| File watcher | Registers two watches and debounces bursts of events: the config file's parent directory (Kubernetes `ConfigMap` updates atomically swap the `..data` symlink) and the config file itself (Docker single-file bind mounts share the file's inode, so host-side in-place edits reach the watch). `Access` events are filtered out — they would make each reload trigger the next one. |
| `SIGHUP` | Reloads immediately. |
| `POST /reload` | Reloads synchronously; answers `200 {"status":"reloaded"}` or `400 {"error":"..."}` with the validation failure. |

After a reload:

- hot-reloadable keys take effect immediately (see the per-key table in
  the [configuration reference](configuration.md));
- `config.version` increments by one; a rejected reload leaves it and
  the active settings untouched;
- startup-only keys (`server.*_addr`, `upstream.url`, `upstream.timeout`,
  `queue.dir`, `queue.max_bytes`, `queue.segment_size_bytes`,
  `queue.overflow_policy`, `queue.fsync_mode`, `queue.fsync_interval`)
  cannot take effect on a running process — the reload logs a warning
  naming them; restart the process to apply them;
- the rate limiter's bucket table survives reloads (bounds and rules
  change, buckets do not reset).

> **Docker bind-mount edit style**: with a single-file bind mount, Docker
> pins the file's inode at container-create time. **In-place edits**
> (`cat > file`, `open("w")`, `dd conv=notrunc`) fire the file watch and
> reload by themselves; **rename-based edits** (`mv`, `sed -i`, most
> editors' atomic save) point the path at a new inode the container never
> sees and kill the file watch. Pick one edit style — in-place — and
> stick to it for the lifetime of the container. Kubernetes `ConfigMap`
> mounts (atomic `..data` symlink swaps) are fully supported by the
> parent-directory watch. See [sample-apps/README.md](../sample-apps/README.md#hot-reload-editing-vestibuleyaml-without-a-restart)
> for the verified details.

## Graceful shutdown

On `SIGTERM`:

1. `/readyz` flips to `503` — the orchestrator stops routing new traffic;
2. new connections stop being accepted; in-flight ingestion requests
   finish appending within the hot-reloadable `server.shutdown_timeout`
   (default `30s`);
3. the Ingestion Queue and Checkpoint are flushed and fsynced;
4. the process exits `0`.

The orchestrator's termination grace period must exceed
`shutdown_timeout` **plus** the final fsync — otherwise its `SIGKILL`
can cut the final sync short and lose accepted telemetry:

- **Docker Compose**: `stop_grace_period` above `shutdown_timeout`
  (the sample stack uses `45s` against `30s`).
- **Kubernetes**: `terminationGracePeriodSeconds` above
  `shutdown_timeout`.

A quiesced process exits promptly; the timeout only bounds a busy drain.

## Upstream Health

Upstream Health (`Healthy`/`Unhealthy`) gates delivery: while
`Unhealthy`, queued telemetry is held; when probes recover, delivery
resumes automatically from the checkpoint.

- **Active probes**: `GET <upstream.url><healthcheck.path>` every
  `healthcheck.interval`, with `healthcheck.timeout` per probe.
  `unhealthy_threshold` consecutive failures flip to `Unhealthy`;
  `healthy_threshold` consecutive successes restore `Healthy`
  (hysteresis, so a single blip cannot flap the state).
- **Passive failures**: delivery transport errors and timeouts also count
  toward `Unhealthy`.
- While `Unhealthy`, ingestion is **unaffected** — SDKs keep getting
  fast `201`s and the queue absorbs the traffic.

Point `healthcheck.path` at an endpoint that is cheap for Sentry but
meaningful for ingestion — the sample stack uses a dedicated
`/upstream-healthcheck` location in nginx.

## Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| SDKs receive `429` storms | Configured `rate` genuinely too low for a project; or an SDK retrying without honoring `Retry-After`; or many SDKs sharing one project id | Check `vestibule_ingest_items_total{action="throttled"}` per project/category; raise the project's rule or fix the retrying client. See [rate limiting](rate-limiting.md#what-the-sdk-sees). |
| `vestibule_queue_bytes` growing, `vestibule_upstream_healthy == 0` | Sentry is down or unreachable | Fix Sentry/Upstream connectivity; the queue buffers meanwhile. Verify the probe path answers `healthcheck.expected_statuses`. |
| Queue growing while Upstream is healthy | Delivery cannot keep up (batch too small, too few workers, drain rate limit too low) — or Sentry accepts slowly | Tune `batch.workers`, `batch.max_items`, `batch.max_requests_per_sec`; watch `vestibule_upstream_request_duration_seconds`. |
| `vestibule_queue_dropped_total{reason="overflow"}` increasing | Disk budget exhausted during a long outage | Increase `queue.max_bytes` (and the PVC), or accept oldest-first loss; check `queue.max_age` matches your replay window. |
| `vestibule_queue_dropped_total{reason="upstream_4xx"}` increasing | Sentry permanently rejects deliveries (revoked key, disabled project, malformed payload) | Inspect the delivery `4xx` status class in `vestibule_upstream_requests_total`; verify credentials for the affected project. |
| `/healthz` returns `503` | The queue directory is inaccessible (volume unmounted, disk failure) | Restore the volume; the orchestrator should restart the pod. |
| Reload rejected, `config.status: "reload-failed"` | YAML syntax or validation error in the edited file | Read `last_reload_error` from `GET /status` (or the `400` body of `POST /reload`); fix and reload again. Active settings are untouched meanwhile. |
| Reload applied but nothing changed | The edited keys are startup-only | The reload logged a warning naming them; restart the process. See the per-key Reload column in the [configuration reference](configuration.md). |
| Ingestion returns `413` | Body exceeds `ingest.max_compressed_body_bytes` (or the decompressed size exceeds `max_decompressed_body_bytes`) | Raise the limits, or find the SDK sending oversized payloads. |
| Hot reload not triggering on host-edited bind mount | The edit renamed the file (`mv`, `sed -i`, atomic save), re-pointing the mount path at a new inode and killing the file watch | Recreate the container (`docker compose up -d --force-recreate vestibule`) to re-pin the inode; then edit in place (`cat > file`). See the edit-style note above. |
| Kubernetes ConfigMap edit not reloaded yet | Normal: kubelet propagates the volume only on its sync period, so the reload lands up to about a minute and a half after the change (60–80 s measured on kind) | Wait; watch `config.reloads` in `GET /status` and confirm the pod's `startTime` is unchanged. Past that, check the ConfigMap is mounted as a directory, not through `subPath` (kubelet never updates a `subPath` mount). |
