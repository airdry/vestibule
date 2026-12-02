# Configuration reference

`vestibule` is configured with a single YAML file. This page is the full
reference of every supported key: type, default, validation rule, and
whether the key is **hot-reloadable** (applied without a restart) or
**startup-only** (requires a process restart).

New to Sentry or to the project? Start with [Concepts](concepts.md); the
meaning of every domain term (Upstream, Ingestion Queue, Rate Limit Rule,
…) is defined in [`GLOSSARY.md`](../GLOSSARY.md).

## Loading the configuration

The path is resolved in this order:

1. the `--config <path>` command-line argument;
2. the `VESTIBULE_CONFIG` environment variable.

The file is parsed and validated **once at startup**; an invalid
configuration aborts the process with a descriptive error naming the file
and the offending key.

### Environment variables

`VESTIBULE_CONFIG` is the **only** environment variable `vestibule`
reads. Everything else is configured in the YAML file and applied
through [hot reload](operations.md#reloading-the-configuration) — there
are no env overrides for individual settings.

This is deliberate: one configuration file is a single source of truth
(an operator debugging an incident reads one file instead of guessing
what the environment overrode), and hot reload can only work with a file
— the environment of a running process cannot be changed after startup.
Pass the file path declaratively (ConfigMap, bind mount, volume) and
tune the running service through reloads.

### Duration values

Every duration accepts either a whole number of **seconds** (`30`) or a
string with a unit suffix: `"500ms"`, `"30s"`, `"5m"`, `"2h"`, `"1d"`.
Zero durations are rejected wherever a duration is accepted.

### Unknown keys

Unknown keys are rejected (`deny_unknown_fields`): a typo in a key name is
a startup error, not a silently ignored setting.

### Hot-reloadable vs startup-only

Keys marked **hot-reloadable** take effect without a restart, through any
of the three reload triggers (file watcher, `SIGHUP`, `POST /reload` — see
[Operations](operations.md#reloading-the-configuration)). Keys marked
**startup-only** are read once; changing them in the file triggers a
reload that logs a warning and leaves the running value untouched.

`server.shutdown_timeout` is the one `server.*` key that *is*
hot-reloadable.

## `server` — listeners and shutdown

| Key | Type | Default | Validation | Reload |
|---|---|---|---|---|
| `server.data_plane_addr` | socket address | — (required) | valid `ip:port` | startup-only |
| `server.admin_addr` | socket address | — (required) | valid `ip:port` | startup-only |
| `server.shutdown_timeout` | duration | `30s` | > 0 | hot-reloadable |

- `data_plane_addr` — the listener SDKs and browsers talk to (the Data
  Plane).
- `admin_addr` — the listener for `/healthz`, `/readyz`, `/metrics`,
  `/status`, `POST /reload` (the Admin Plane). Keep it off the public
  internet.
- `shutdown_timeout` — the graceful-shutdown deadline for in-flight
  ingestion requests on `SIGTERM`. The orchestrator's termination grace
  period must exceed this **plus** the final queue fsync — see
  [Operations → Graceful shutdown](operations.md#graceful-shutdown).

The `server` section itself is required (at least the two addresses).

## `upstream` — where traffic goes

| Key | Type | Default | Validation | Reload |
|---|---|---|---|---|
| `upstream.url` | URL | — (required) | `http`/`https` URL with host and port | startup-only |
| `upstream.timeout` | duration | `10s` | > 0 | startup-only |
| `upstream.healthcheck.path` | string | `/` | must start with `/` | hot-reloadable |
| `upstream.healthcheck.expected_statuses` | list of ints | `[200]` | non-empty, each 100–599 | hot-reloadable |
| `upstream.healthcheck.interval` | duration | `10s` | > 0 | hot-reloadable |
| `upstream.healthcheck.timeout` | duration | `2s` | > 0 | hot-reloadable |
| `upstream.healthcheck.unhealthy_threshold` | int | `3` | ≥ 1 | hot-reloadable |
| `upstream.healthcheck.healthy_threshold` | int | `2` | ≥ 1 | hot-reloadable |

- `url` — the target Sentry reverse proxy (typically self-hosted Sentry's
  nginx in front of Relay). A path in the URL becomes a prefix applied to
  every forwarded request path (`http://host:80/sentry` forwards
  `/api/1/envelope/` as `/sentry/api/1/envelope/`).
- `timeout` — the per-request delivery timeout towards the Upstream,
  applied to pass-through requests and background delivery.
- `healthcheck.*` — the active probe driving **Upstream Health**: vestibule
  periodically issues `GET <url><path>` and flips `Healthy` ⇄ `Unhealthy`
  with hysteresis (`unhealthy_threshold` consecutive failures,
  `healthy_threshold` consecutive successes). Delivery failures count as
  passive failures. See [Operations → Upstream Health](operations.md#upstream-health).

The `upstream` section itself is required (`url` at minimum).

## `ingest` — request limits and acknowledgment

| Key | Type | Default | Validation | Reload |
|---|---|---|---|---|
| `ingest.success_status_code` | int | `201` | exactly `200` or `201` | hot-reloadable |
| `ingest.max_compressed_body_bytes` | int (bytes) | `10485760` (10 MiB) | > 0 | hot-reloadable |
| `ingest.max_decompressed_body_bytes` | int (bytes) | `52428800` (50 MiB) | > 0 | hot-reloadable |

- `success_status_code` — the HTTP status used to immediately acknowledge
  accepted ingestion requests (`201` by default; `200` for SDKs that
  insist on it).
- `max_compressed_body_bytes` — upper bound on the request body size as
  received; larger bodies are rejected with `413 Payload Too Large`
  before touching the Ingestion Queue. Also bounds the size of one WAL
  frame (see [the queue](queue.md#frame-layout)).
- `max_decompressed_body_bytes` — upper bound after decompression
  (`gzip`, `deflate`, `br`); protects against decompression bombs.

## `queue` — the disk Ingestion Queue

| Key | Type | Default | Validation | Reload |
|---|---|---|---|---|
| `queue.dir` | path | `queue` (relative to the working directory) | non-empty | startup-only |
| `queue.max_bytes` | int (bytes) | `1073741824` (1 GiB) | > 0 | startup-only |
| `queue.segment_size_bytes` | int (bytes) | `16777216` (16 MiB) | > 0 | startup-only |
| `queue.max_age` | duration | `24h` | > 0 | hot-reloadable |
| `queue.overflow_policy` | string | `drop_oldest` | exactly `drop_oldest` | startup-only |
| `queue.fsync_mode` | string | `periodic` | `periodic`, `buffered`, `every_write` | startup-only |
| `queue.fsync_interval` | duration | `200ms` | > 0 | startup-only |

Semantics, trade-offs and sizing math are covered in
[the queue](queue.md). In short:

- `dir` holds the WAL segment files and the consumer checkpoint; put it on
  a persistent volume.
- `max_bytes` is the total disk budget; when exceeded, the
  `drop_oldest` policy deletes the oldest whole closed segments,
  preserving the freshest telemetry.
- `max_age` is the record TTL: records older than this are skipped (and
  counted as dropped) during delivery.
- `fsync_mode` trades durability against latency: `every_write` survives a
  machine crash with zero loss but fsyncs on every request; `periodic`
  (default) fsyncs every `fsync_interval`; `buffered` relies on the OS
  page cache only.

## `rate_limits` — Rate Limit Rules

| Key | Type | Default | Validation | Reload |
|---|---|---|---|---|
| `rate_limits.max_buckets` | int | `10000` | > 0 | hot-reloadable |
| `rate_limits.bucket_ttl` | duration | `10m` | > 0 | hot-reloadable |
| `rate_limits.defaults` | scope | empty (unlimited) | see below | hot-reloadable |
| `rate_limits.projects.<project_id>` | scope | — | `project_id` is a positive integer | hot-reloadable |

A **scope** is:

```yaml
event:          # optional rule for error events
  rate: 5       # tokens per second, float > 0
  burst: 10     # bucket capacity, integer >= 1
transaction:    # optional rule for performance transactions
  rate: 2
  burst: 5
other:          # optional rule for every other item type
  rate: 10
  burst: 20
environments:   # optional per-environment overrides, same shape
  production:
    event:
      rate: 1
      burst: 2
```

Every rule requires `rate > 0` and `burst ≥ 1`; a category without a rule
is **unlimited** at that scope. How scopes are resolved, and what the SDK
sees when throttled, is documented in
[rate limiting](rate-limiting.md).

- `max_buckets` / `bucket_ttl` bound the in-memory bucket table (one
  bucket per `(project_id, environment, category)`): idle buckets older
  than `bucket_ttl` are evicted, and the least-recently-used bucket is
  evicted when the table is full. These bounds protect the process
  memory; reloading them does not reset active buckets.

## `batch` — outbound delivery

| Key | Type | Default | Validation | Reload |
|---|---|---|---|---|
| `batch.max_items` | int | `100` | > 0 | hot-reloadable |
| `batch.max_bytes` | int (bytes) | `10485760` (10 MiB) | > 0 | hot-reloadable |
| `batch.flush_interval` | duration | `100ms` | > 0 | hot-reloadable |
| `batch.workers` | int | `4` | > 0 | hot-reloadable |
| `batch.max_requests_per_sec` | float | `100` | > 0 | hot-reloadable |

Background workers claim queued records, merge compatible `/envelope/`
records sharing one `(route, credentials)` key into a single
gzip-compressed Envelope, and deliver to the Upstream:

- `max_items` / `max_bytes` — upper bounds on the records and raw body
  bytes merged into one outbound request.
- `flush_interval` — how long an incomplete batch waits for more records
  before being flushed anyway.
- `workers` — number of concurrent delivery workers.
- `max_requests_per_sec` — the drain rate limit towards the Upstream, so
  replaying a large backlog does not become a new spike.

## `observability` — logging and metric labels

| Key | Type | Default | Validation | Reload |
|---|---|---|---|---|
| `observability.log_level` | string | `info` | `trace`, `debug`, `info`, `warn`, `error` (case-insensitive; `warning` = `warn`) | hot-reloadable |
| `observability.environment_label_allowlist` | list of strings | `[stage, preprod, prod, production]` | non-empty | hot-reloadable |

- `log_level` — the structured JSON log verbosity; applied to the next log
  line after a reload.
- `environment_label_allowlist` — the `environment` values that keep their
  own Prometheus metric label; every other value (including missing ones)
  maps to `"other"` to bound metric cardinality. List the environment
  names your SDKs actually send. See
  [Operations → Metrics](operations.md#metrics).

## A complete annotated example

[`sample-apps/vestibule.yaml`](../sample-apps/vestibule.yaml) is a
complete, commented configuration exercising every section, and
[`docs/examples/`](examples/) ships copy-pasteable configurations for
common deployment shapes:

| File | Scenario |
|---|---|
| [`minimal.yaml`](examples/minimal.yaml) | the smallest valid configuration |
| [`production-single-tenant.yaml`](examples/production-single-tenant.yaml) | one Sentry, one team, production defaults |
| [`multi-project.yaml`](examples/multi-project.yaml) | several projects and environments with per-project overrides |
| [`high-volume.yaml`](examples/high-volume.yaml) | large disk budget and aggressive batching for heavy telemetry |

Every example is validated by a test against the real parser, so the
documentation cannot drift from the code.
