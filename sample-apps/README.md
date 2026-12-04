# Sample applications for vestibule

Three intentionally small applications used to exercise `vestibule`
with different Sentry SDKs, languages, and HTTP frameworks, plus the rate
limiter itself. Docker Compose starts five containers on one internal network:

| Service              | Project | Purpose                                                         |
| -------------------- | ------- | --------------------------------------------------------------- |
| `vestibule` | -       | Production image built from the repository-root `Dockerfile`    |
| `nginx`     | -       | Official self-hosted Sentry nginx config as the Upstream (stub) |
| `fastapi`            | `1`     | Python 3.13 + FastAPI + `sentry-sdk[fastapi]` 2.23.1            |
| `fastify`            | `2`     | Node.js 22 + Fastify 5 + `@sentry/node` 9.6.0                    |
| `fiber`              | `3`     | Go 1.24 + Fiber 2 + `sentry-go` v0.31.0                          |

The SDK versions are pinned to the releases that were current when
Sentry self-hosted **25.3.0** shipped (2025-03-17). The framework versions are
pinned to the same point in time as well.

Every sample application:

- exposes `GET /events` (error events) and `GET /transactions` (transactions);
- accepts `count` (1..1000) and `environment` query parameters;
- emits one JSON object per log line at `trace`/`debug` level, including
  Sentry SDK debug output and the event/transaction payload in the
  `before_send` hooks;
- flushes the SDK before answering, so the HTTP response tells you whether the
  delivery attempt completed.

## Run everything with Docker Compose

No Python, Node.js, Go, Rust, or Docker build dependencies are required on the
host. Compose builds the rate limiter from the root `Dockerfile` and each sample
application from its own `Dockerfile`.

```bash
cd sample-apps
docker compose up -d --build
docker compose ps          # five containers
```

From the repository root the same flow is available through `mise`:

```bash
mise run sample-apps        # docker compose up -d --build, five containers
mise run sample-apps-logs   # follow all container logs
mise run sample-apps-down   # stop the stack
```

Published ports by default:

- `vestibule` Data Plane: <http://localhost:8080>
- `vestibule` Admin Plane: <http://localhost:8081>
- FastAPI: <http://localhost:8001>
- Fastify: <http://localhost:8002>
- Fiber:   <http://localhost:8003>

Generate traffic:

```bash
curl 'http://localhost:8001/events?count=5&environment=production'
curl 'http://localhost:8002/transactions?count=5&environment=production'
curl 'http://localhost:8003/events?count=5'
curl 'http://localhost:8003/transactions?count=5'
```

Scale the number of generated items with `count`. The endpoints return the
captured event IDs / trace IDs and the result of the final SDK flush.

Inspect the rate limiter:

```bash
curl http://localhost:8081/healthz
curl http://localhost:8081/readyz
curl http://localhost:8081/status
curl http://localhost:8081/metrics
```

## Continuous traffic generator

[traffic.py](./traffic.py) is a [uv](https://docs.astral.sh/uv/) script with
inline dependencies (`httpx`), so `uv run` resolves everything on first use. It
sends `GET /events` and `GET /transactions` requests to all three sample apps in
rounds and prints one line per request (status, item count, `flushed`, latency).

```bash
cd sample-apps
uv run traffic.py                 # or: mise run sample-apps-traffic
```

`uv` is pinned in `mise.toml`, so `mise install` provides it; the script's
`httpx` dependency is resolved by `uv` on first run.

The three per-service variables control which endpoints each app receives:

| Variable          | Default                   | Meaning                         |
| ----------------- | ------------------------- | ------------------------------- |
| `FASTAPI_TRAFFIC` | `events=5,transactions=1` | request mix for the FastAPI app |
| `FASTIFY_TRAFFIC` | `events=5,transactions=1` | request mix for the Fastify app |
| `FIBER_TRAFFIC`   | `events=5,transactions=1` | request mix for the Fiber app   |

A mix is a comma-separated list of `kind` or `kind=weight`, where `kind` is
`events` or `transactions`; `off` disables the service. The weighted list is
cycled deterministically, so `events=5,transactions=1` sends five event
requests for every transaction request.

Per-service environments (cycled per round):

| Variable               | Default                    | Meaning                          |
| ---------------------- | -------------------------- | -------------------------------- |
| `FASTAPI_ENVIRONMENTS` | `stage,production`         | environments for the FastAPI app |
| `FASTIFY_ENVIRONMENTS` | `preprod,stage,production` | environments for the Fastify app |
| `FIBER_ENVIRONMENTS`   | `preprod,stage,production` | environments for the Fiber app   |

Global knobs:

| Variable           | Default                 | Meaning                               |
| ------------------ | ----------------------- | ------------------------------------- |
| `TRAFFIC_INTERVAL` | `1.0`                   | seconds between rounds                |
| `TRAFFIC_COUNT`    | `1`                     | items per request (1..1000)           |
| `TRAFFIC_DURATION` | `0`                     | run time in seconds; `0` until Ctrl+C |
| `TRAFFIC_TIMEOUT`  | `10.0`                  | per-request timeout in seconds        |
| `FASTAPI_URL`      | `http://127.0.0.1:8001` | FastAPI base URL                      |
| `FASTIFY_URL`      | `http://127.0.0.1:8002` | Fastify base URL                      |
| `FIBER_URL`        | `http://127.0.0.1:8003` | Fiber base URL                        |

Examples:

```bash
# only events from FastAPI, only transactions from Fiber, Fastify idle
FASTAPI_TRAFFIC=events FASTIFY_TRAFFIC=off FIBER_TRAFFIC=transactions \
  uv run traffic.py

# 10 items per request, one round every 200 ms, for 60 seconds
TRAFFIC_COUNT=10 TRAFFIC_INTERVAL=0.2 TRAFFIC_DURATION=60 uv run traffic.py

# send only production traffic from every app
FASTAPI_ENVIRONMENTS=production FASTIFY_ENVIRONMENTS=production \
  FIBER_ENVIRONMENTS=production uv run traffic.py
```

The default environment lists exercise all three runtime environments from
[vestibule.yaml](./vestibule.yaml): `preprod` (event rate
10/s), `stage` (5/s), and `production` (1/s, tightened per project). With
`TRAFFIC_COUNT=10` the production limits are hit almost immediately. Project
`3` (fiber) overrides its `stage` limit (event rate 20/s), so fiber's stage
traffic is accepted while its `preprod` and `production` traffic throttles.

Because each app reports to its own project, `http_requests_total` and
`ingest_items_total` are split by `project_id` (`1` = fastapi, `2` = fastify,
`3` = fiber) and by `environment` (`preprod`, `stage`, `production`).

Watch the effect on the rate limiter separately:

```bash
curl http://localhost:8081/metrics | rg 'http_requests_total|ingest_items_total'
curl http://localhost:8081/status
```

## Addresses inside the Compose network

The sample apps use the rate limiter's Compose service name, not a host-side
address. Each app reports to its own Sentry project, so the rate limiter keeps
per-project rules and metric labels:

| Service   | DSN inside the Compose network            | Project |
| --------- | ----------------------------------------- | ------- |
| `fastapi` | `http://public@vestibule:8080/1` | `1`     |
| `fastify` | `http://public@vestibule:8080/2` | `2`     |
| `fiber`   | `http://public@vestibule:8080/3` | `3`     |

The project number (the last path segment) becomes the `project_id` used by the
rate limiter's rules and metric labels. Override a single app's DSN only if you
want to send its SDK traffic somewhere else:

```bash
FASTIFY_SENTRY_DSN='http://public@another-host:8080/2' docker compose up
```

You can also override:

- `FASTAPI_SENTRY_DSN`, `FASTIFY_SENTRY_DSN`, `FIBER_SENTRY_DSN` - per-app DSNs;
- `SENTRY_ENVIRONMENT` - default Sentry environment (default `production`);
- `SENTRY_RELEASE` - default release name;
- `LOG_LEVEL` - `trace`, `debug`, `info`, `warn`, or `error` (default `debug`);
- `FASTAPI_PORT`, `FASTIFY_PORT`, `FIBER_PORT` - host-side app ports;
- `VESTIBULE_DATA_PORT`, `VESTIBULE_ADMIN_PORT` - host-side vestibule ports.

Per-request `environment` query parameters override the SDK environment in the
payload, which lets you exercise environment-scoped rate limit rules without
restarting a container.

## vestibule configuration

The Compose stack mounts [vestibule.yaml](./vestibule.yaml)
at `/etc/vestibule/config.yaml`. The file demonstrates every supported
section:

- `server` - Data Plane/Admin Plane listeners and shutdown timeout;
- `upstream` - Sentry/Relay target plus active health-check settings;
- `ingest` - accepted status code and body size limits;
- `queue` - segmented disk WAL settings;
- `batch` - asynchronous delivery batching and throttling;
- `rate_limits` - global and project/environment rules (projects `1`-`3` map
  to the three sample apps; `preprod`, `stage`, and `production` each have
  their own limits, and project `3` overrides its `stage` limit to show that a
  project can tune a single environment);
- `observability` - log level and metric label allowlist.

The Ingestion Queue is backed by the named volume
`vestibule-queue` mounted at `/var/lib/vestibule/queue`, so
buffered telemetry survives container recreation.

Editing the mounted file on the host does not always reach the container's
file watcher (the Compose mount is a single-file bind mount), so restart the
service after changing the rules:

```bash
docker compose restart vestibule
```

The rate limiter container has no Compose-level `healthcheck`: the distroless
image intentionally contains no shell or curl/wget. Use the Admin Plane
endpoints from the host, or the Kubernetes probes from ticket 09, to check it.

## Topology: apps → vestibule → nginx → *stub*

The sample stack does **not** run Sentry itself. The Upstream is the `nginx`
service, which runs the official `getsentry/self-hosted`
[nginx.conf](https://github.com/getsentry/self-hosted/blob/master/nginx.conf)
adapted for the sample stack ([nginx.conf](./nginx.conf); every deviation from
the original is called out with a `DEVIATION:` comment):

```text
sample apps (SDKs) → vestibule (Data Plane :8080) → nginx (:8080) → *stub*
```

**The nginx success responses are a test-only stub, not a Relay.** The
ingestion routes (`/api/{id}/envelope/`, `/api/store/`) answer `200` directly
from nginx without parsing the body, so the delivery path can be observed end
to end without a real Sentry installation. A dedicated `GET
/upstream-healthcheck` endpoint returns `200` for vestibule's active upstream
probes (see `upstream.healthcheck.path` in
[vestibule.yaml](./vestibule.yaml)); it is an exact-match location and can
never be captured by the ingestion route patterns. Everything that is not an
ingestion route answers `503`, which makes unexpected pass-through traffic
visible. To send telemetry to a real Sentry, point `upstream.url` at your
self-hosted Sentry/Relay instead.

The delivered ingestion routes show up in the nginx access log:

```bash
docker compose logs nginx | rg 'envelope|/api/store/'
```

While the stack is starting, vestibule still accepts SDK traffic and stores it
in the disk queue; `GET /status` shows the pending items and
`GET /metrics` exposes the queue and upstream-health gauges.

## Reading the logs

All containers write JSON logs to stdout. Follow one service at a time:

```bash
docker compose logs -f vestibule
docker compose logs -f nginx
docker compose logs -f fastapi
docker compose logs -f fastify
docker compose logs -f fiber
```

Sample-app messages:

- `http.request.started` / `http.request.finished` - request lifecycle;
- `sample.events.requested` / `sample.transactions.requested` - endpoint input;
- `sentry.capture.event` / `sentry.capture.transaction` - item handed to the SDK;
- `sentry.payload` - event/transaction handed to `before_send` (large internal
  fields such as the installed-packages map are omitted);
- `sentry.sdk` - Sentry SDK debug output (transport, rate-limit headers,
  retries, failures);
- `sentry.flush` - result of the final SDK flush before the response.

Set `LOG_LEVEL=trace` for the extra per-item detail emitted at trace level.

## Layout

```text
sample-apps/
├── compose.yaml
├── nginx.conf               # mounted into the nginx container (the Upstream)
├── vestibule.yaml           # mounted into the vestibule container
├── traffic.py               # uv traffic generator for the three apps
├── fastapi/                 # Python 3.13 + FastAPI + sentry-sdk 2.23.1
├── fastify/                 # Node.js 22 + Fastify 5 + @sentry/node 9.6.0
└── fiber/                   # Go 1.24 + Fiber 2 + sentry-go v0.31.0
```

The rate limiter image is built from the repository-root `Dockerfile` and
`gcr.io/distroless/static-debian13:nonroot`. Each sample app has its own
multi-stage `Dockerfile`, runs as a non-root user, and includes a `/health`
endpoint used by its container health check.

The FastAPI app is served with `uvicorn` directly instead of the `fastapi` CLI:
the CLI does not expose uvicorn's `log_config`, which is needed to keep uvicorn
and Sentry SDK output on the same JSON formatter.

## Container images

Every sample app uses a distroless runtime image, so the shipped image contains
only the language runtime, glibc, CA certificates, and the application itself:
no shell, package manager, `curl`, or `wget`.

| Service   | Runtime image                                  | Build stage                    |
| --------- | ---------------------------------------------- | ------------------------------ |
| `fastapi` | `gcr.io/distroless/python3-debian13:nonroot`   | `python:3.13-slim-trixie`       |
| `fastify` | `gcr.io/distroless/nodejs22-debian13:nonroot`  | `node:22.23.5-bookworm-slim`    |
| `fiber`   | `gcr.io/distroless/static-debian13:nonroot`    | `golang:1.24.1-bookworm`        |

Because there is no shell, the `HEALTHCHECK` instructions invoke the runtime
that is already in the image instead of `curl`/`wget`:

- `fastapi` runs `/usr/bin/python3 -c ...` against `http://127.0.0.1:8000/health`;
- `fastify` runs `/nodejs/bin/node -e ...` against `http://127.0.0.1:3000/health`;
- `fiber` runs its own binary with `-healthcheck`, which probes
  `http://127.0.0.1:8080/health`.

All images run as the distroless `nonroot` user (UID/GID `65532`) and work with
the Compose hardening (`read_only`, `cap_drop: ALL`, `no-new-privileges`).

Supported platforms follow the upstream distroless images:

- `static-debian13` and `base-debian13`: `amd64`, `arm64`, `arm`, `s390x`,
  `ppc64le`, `riscv64`;
- `nodejs22-debian13`: `amd64`, `arm64`, `arm`, `s390x`, `ppc64le`;
- `python3-debian13`: `amd64`, `arm64`, `riscv64`.

### Debugging a distroless container

There is no shell to `docker compose exec` into. Rebuild the affected service
with the `debug` variant of the same image (it adds BusyBox) when you need to
inspect the filesystem:

```bash
docker build --build-arg RUNTIME_IMAGE=gcr.io/distroless/python3-debian13:debug-nonroot \
  -t fastapi-debug ./fastapi
```

### Vulnerability scanning

The distroless base images carry no fixable OS packages, so Trivy reports only
the pinned application dependencies (the SDK and framework versions are
intentionally frozen to the Sentry 25.3.0 era):

```bash
cd sample-apps
docker compose build
trivy image --scanners vuln --ignore-unfixed \
  vestibule-sample-apps-fastapi:latest
trivy image --scanners vuln --ignore-unfixed \
  vestibule-sample-apps-fastify:latest
trivy image --scanners vuln --ignore-unfixed \
  vestibule-sample-apps-fiber:latest
```

## Hot reload: editing `vestibule.yaml` without a restart

vestibule reloads its configuration at runtime (see ticket 07 in the local
issue tracker): rate limits, `upstream.healthcheck`, `batch`, `queue.max_age`,
`ingest.success_status_code` and `observability.log_level` apply live;
`server.*` addresses and `queue.dir` are startup-only and are refused with a
warning. Invalid YAML is rejected — the previous valid configuration keeps
serving.

How to trigger a reload while the stack is running:

```bash
# edit sample-apps/vestibule.yaml on the host, then either wait for the
# file watcher (200 ms debounce) or force it:
curl -X POST http://localhost:8081/reload   # 200 = applied, 400 = rejected
kill -HUP $(docker inspect --format '{{.State.Pid}}' vestibule-sample-apps-vestibule-1)

# observe:
curl -s http://localhost:8081/status | jq .config   # reloads / version / last_reload_error
curl -s http://localhost:8081/metrics | grep config_reload_success
```

A successful reload logs nothing; use `/status` `config.reloads` as the signal.
Rejections log a `warn` and flip `config_reload_success` to `0`.

**Docker bind-mount caveat (ticket 39).** The Compose file mounts the config
as a *single file* (`./vestibule.yaml:/etc/vestibule/config.yaml:ro`). Docker
pins the file's inode at container-create time:

- **In-place edits work** (`cat > file`, `open("w")`, `dd conv=notrunc`): the
  container shares the inode and sees the new bytes immediately, and the
  watcher watches the config file's own inode, so the reload fires by itself
  (verified: exactly one reload per in-place edit, no `POST /reload` needed).
- **Rename-based edits do not** (`mv`, `rsync` without `--inplace`, `sed -i`,
  most editors' atomic save): the host path now points to a new inode the
  container will never see — the rename may fire one reload, but it re-reads
  the old inode, and all further in-place edits on the new inode are
  invisible. Worse, the unlink kills the watcher's file watch (the watched
  inode is gone), so even later in-place edits fire nothing until
  `docker compose up -d --force-recreate vestibule` re-pins the mount (this
  restarts the process). Rule of thumb: pick one edit style — in-place — and
  stick to it for the lifetime of the container.

Kubernetes ConfigMap mounts (atomic `..data` symlink swaps) are fully
supported by the parent-directory watcher.

**Automated verification (ticket 45).** `mise run sample-apps-bind-mount-reload-verify`
(`bind-mount-reload-verify.py`, a `uv run --script` script; needs the plain
stack from `mise run sample-apps` and the Docker CLI) proves the in-place
edit path end to end against the real single-file mount — the in-process
hardlink test cannot, because on a plain filesystem the parent-directory
watch sees the edit as well:

1. the vestibule container is recreated so the mount is pinned to the current
   host inode (a rename-based sync such as plain `rsync` leaves the container
   pinned to the old inode);
2. control: a sibling file created in the host config directory fires **no**
   reload — host-side parent-directory events do not cross the mount boundary;
3. an in-place append to `vestibule.yaml` on the host fires exactly one reload
   by itself (no `POST /reload`, no `SIGHUP`, no container restart), the
   counter then stays stable (no reload loop), and restoring the original
   content in place fires exactly one more reload.

The script restores `vestibule.yaml` byte for byte. Exit code 0 = the
behavior holds; non-zero with a `FAIL:` message otherwise.

**Kubernetes ConfigMap verification (ticket 41).** The ConfigMap mount is a
directory whose `..data` symlink kubelet swaps atomically on every update,
so the parent-directory watch carries the event and no inode re-pinning is
needed. `configmap-reload-verify.py` (plain `python3`, no dependencies)
proves it against a real cluster: run it on a host with a local Kubernetes
(for example `kind`) and a `vestibule` release installed with
`config.rolloutOnChange: false` and a stub Upstream that answers `201`. It
lifts a limit through the ConfigMap and sees it applied without a restart,
pushes invalid YAML (rejected, `vestibule_config_reload_success` flips to
`0`, the previous configuration keeps serving) and recovers, proves the
Token Bucket survives a reload that leaves its rule alone, and reports the
ConfigMap-change-to-reload latency (60–80 s observed on kind, bounded by
the kubelet sync period). Requests are sent from inside the cluster:
`kubectl port-forward` adds ~200 ms per request, which refills a token per
request at the default limits and hides the rate limit.

## Chaos: Upstream network latency via Toxiproxy (opt-in)

`chaos-testing.yaml` is a Compose override that inserts Shopify Toxiproxy
between vestibule and its Upstream (`vestibule -> toxiproxy:9090 -> nginx`).
The plain sample stack is untouched; chaos is strictly opt-in:

```bash
mise run sample-apps-chaos-up      # stack + toxiproxy (proxy pre-configured)
mise run sample-apps-traffic       # or any traffic you like
mise run sample-apps-chaos-verify  # automated latency scenario (see below)
mise run sample-apps-chaos-down    # back to nothing
```

Toxics are applied through the REST API published on `127.0.0.1:8474`
(proxy name: `nginx`):

```bash
# 12s downstream latency (longer than the 10s upstream timeout and the 2s
# healthcheck timeout -> passive failure):
curl -X POST http://localhost:8474/proxies/nginx/toxics \
  -H 'Content-Type: application/json' \
  -d '{"name":"chaos-latency","type":"latency","stream":"downstream","toxicity":1.0,"attributes":{"latency":12000}}'
curl -X DELETE http://localhost:8474/proxies/nginx/toxics/chaos-latency
```

`mise run sample-apps-chaos-verify` (`chaos-verify.py`, a `uv run --script` script) asserts the core
resilience contract end to end:

1. under a 12s latency toxic, SDK-facing ingestion stays fast (< 2s) while
   the disk Ingestion Queue accumulates (`vestibule_queue_items` grows) and
   `Upstream Health` flips to Unhealthy;
2. after removing the toxic, the queue drains back to zero **by itself** —
   no restart, no manual action — and `Upstream Health` recovers.
