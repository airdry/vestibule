# Deployment

How to run `vestibule` in front of your Sentry installation: Docker,
Docker Compose, TLS, and how to cut your SDKs over. (Kubernetes ships as
a Helm chart — see below.) New to the project? Read
[Concepts](concepts.md) first.

## Prerequisites

- A running self-hosted Sentry installation whose ingestion endpoint you
  can point at (typically its nginx in front of Relay).
- A host with Docker (or any container runtime) and a persistent disk for
  the queue (see [sizing](queue.md#sizing-the-disk)).
- The image is published on `ghcr.io` (see [Releases](release.md)).

## The DSN cutover

`vestibule` requires **zero SDK changes**: you only change the host in
each application's Sentry DSN.

Before:

```
https://examplePublicKey@sentry.example.com/42
```

After:

```
https://examplePublicKey@vestibule.example.com/42
```

The project id (`42`) and the public key stay exactly the same —
`vestibule` forwards the original credentials verbatim to the Upstream.
Roll the DSN change out application by application; `vestibule` accepts
traffic for any project id, so no server-side change is needed per app.

## Docker

```bash
docker run -d --name vestibule \
  -p 8080:8080 -p 8081:8081 \
  -v "$PWD/config.yaml:/etc/vestibule/config.yaml:ro" \
  -v vestibule-queue:/var/lib/vestibule \
  ghcr.io/airdry/vestibule:0.10
```

There is no `latest` tag — pin the release line you depend on; see
[Releases → Image tags](release.md#image-tags).

A minimal `config.yaml` to start with:

```yaml
server:
  data_plane_addr: "0.0.0.0:8080"
  admin_addr: "0.0.0.0:8081"
upstream:
  url: "http://sentry-nginx:80"
queue:
  dir: "/var/lib/vestibule/queue"
rate_limits:
  defaults:
    event:      { rate: 5, burst: 10 }
    transaction: { rate: 2, burst: 5 }
```

Every key is documented in the [configuration reference](configuration.md);
ready-made configurations live in [`docs/examples/`](examples/).

## Docker Compose

The [`sample-apps/`](../sample-apps/README.md) stack runs a full local
environment — three Sentry-SDK applications (Python/FastAPI,
Node/Fastify, Go/Fiber) reporting through `vestibule` to a stub Upstream —
and is the easiest way to see the system end to end:

```bash
cd sample-apps
docker compose up --build
```

For a production-shaped Compose deployment, the two details that matter:

- mount the config read-only and put the queue on a named volume or
  bind mount;
- set `stop_grace_period` **above** `server.shutdown_timeout` (the sample
  stack uses `45s` against `30s`) so the final queue fsync is never cut
  short by `SIGKILL` — see [Graceful shutdown](operations.md#graceful-shutdown).

## Kubernetes

Kubernetes deployment is packaged as a **Helm chart** in
[`charts/vestibule/`](../charts/vestibule/README.md): a StatefulSet (or
Deployment) with a PVC for the queue, a ConfigMap for the
hot-reloadable configuration, the probe/grace-period wiring and an
optional `ServiceMonitor`. Install it from GHCR:

```bash
helm upgrade --install vestibule oci://ghcr.io/airdry/charts/vestibule --version 0.1.0 \
  --namespace vestibule --create-namespace \
  --set priorityClassName=ingestion-critical \
  --set config.data.upstream.url=http://sentry-nginx.sentry.svc.cluster.local:80
```

The chart's README documents every value; the rest of this page
explains the operational contracts the chart encodes.

### StatefulSet is preferred; Deployment also works

`vestibule` has no clustering or peer discovery, so **both workload kinds
run correctly**. The difference is how the queue's disk is managed:

- **StatefulSet (preferred)** — a `volumeClaimTemplate` gives each pod its
  own PVC with a stable identity: the queue survives pod rescheduling,
  and buffered telemetry is replayed after any restart. This is what the
  Helm chart ships.
- **Deployment (also fine)** — perfectly valid when the queue lives on a
  volume that outlives the pod anyway: a `hostPath` on a pinned node, or
  a single pre-created PVC (`ReadWriteOnce`, one replica). What you must
  avoid is an `emptyDir` queue: accepted-but-undelivered telemetry dies
  with the pod, breaking the durability promise the SDKs were
  acknowledged under.

With more than one replica, remember that each instance has its own
in-memory rate limiter and its own queue — see [Scaling](#scaling).

The operational contracts the chart encodes, documented here so they are
not chart-magic:

- **Probes**: `/readyz` answers `200` while the process is normal and
  `503` only during graceful shutdown — it stays `200` while Sentry is
  down, so traffic keeps flowing into the buffer
  ([ADR-0003](adr/0003-readiness-independent-of-upstream-health.md)).
  `/healthz` additionally fails when the queue directory is inaccessible.
- **ConfigMap hot reload**: the ConfigMap is mounted as a directory,
  never through `subPath` (kubelet never updates a `subPath` mount); the
  file watcher detects the `..data` symlink swap kubelet performs on
  every update and reloads without a restart. The reload lands within the
  kubelet sync period — up to about a minute and a half after the change
  (60–80 s measured on kind) — so do not mistake that delay for a broken
  watcher. See [Operations → Reloading](operations.md#reloading-the-configuration)
  and the chart README for the measured numbers.
- **Grace period**: the pod's termination grace period must exceed
  `shutdown_timeout` plus the final fsync, or `SIGKILL` can cut the final
  sync short (see [Graceful shutdown](operations.md#graceful-shutdown)).

## TLS termination

`vestibule` itself speaks plain HTTP on both planes. Terminate TLS in
front of the Data Plane — your ingress controller, load balancer, or the
same nginx that fronts Sentry:

```
SDKs ──HTTPS──▶ ingress / LB (TLS) ──HTTP──▶ vestibule :8080 ──HTTP──▶ Sentry nginx
```

- Point the DSNs at the TLS endpoint (`https://vestibule.example.com/...`);
  Sentry SDKs require HTTPS for non-localhost hosts.
- Keep the Admin Plane (`:8081`) off the public internet — expose it only
  to your orchestrator and Prometheus (ClusterIP-only Service, network
  policy, or a separate internal listener).
- Between `vestibule` and Sentry inside the trust boundary, plain HTTP is
  typical; if that hop crosses an untrusted network, terminate TLS on
  both ends (the `upstream.url` supports `https`).

## Scaling

The rate limiter is in-process, in-memory state
([ADR-0001](adr/0001-local-in-memory-rate-limiting.md)), and the queue is
local disk — so a `vestibule` instance is a unit of both. For most
installations **one instance** is right: it keeps rate limiting exact and
the queue simple.

If you need more throughput or redundancy, run several instances behind
one Service/ingress and split SDK traffic across them (per-application
DSN host, or load balancing). Consequences to know:

- each instance has its own bucket table and its own queue — effective
  rate limits multiply by the instance count, and the disk budget divides
  by it;
- sticky routing per application (e.g. per project id) keeps buckets and
  queue contents coherent per project.

## Resource sizing

| Resource | Guidance |
|---|---|
| CPU | Ingestion is decompress + parse + append; delivery is gzip + HTTP. Start with 1 core per ~2k ingestion requests/sec, scale on the `vestibule_http_request_duration_seconds` histogram. |
| Memory | The bucket table (`max_buckets` × ~100 B) plus in-flight request bodies (bounded by `max_compressed_body_bytes` per request) plus batch buffers (`workers` × `max_bytes`). Defaults fit comfortably in 256 MiB; allow 512 MiB for headroom. |
| Disk | The queue budget (`queue.max_bytes`) plus ~10% for segment/checkpoint overhead. See [sizing the disk](queue.md#sizing-the-disk). Use SSD-backed storage — the ingestion path fsyncs. |
| Network | Inbound SDK traffic + outbound delivery ≈ inbound volume (merged batches compress it further). |

## Post-deployment checklist

1. `GET /healthz` on the Admin Plane returns `200`.
2. `GET /readyz` returns `200`.
3. `GET /status` shows `"upstream": {"health": "healthy"}`.
4. Send a test event from any SDK pointed at the new DSN; confirm `201`
   and that the event arrives in Sentry.
5. Scrape `/metrics` from Prometheus; see
   [Operations → Metrics](operations.md#metrics) for what to alert on.
