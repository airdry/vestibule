# vestibule

[![Build Status](https://github.com/airdry/vestibule/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/airdry/vestibule/actions)
[![License](https://img.shields.io/github/license/airdry/vestibule?labelColor=gray)](LICENSE)
[![Release](https://img.shields.io/github/v/release/airdry/vestibule?sort=semver&labelColor=gray)](https://github.com/airdry/vestibule/releases)
[![Docker Image](https://img.shields.io/badge/image-ghcr.io-blue?labelColor=gray)](https://github.com/airdry/vestibule/pkgs/container/vestibule)
[![Helm Chart](https://img.shields.io/badge/helm-ghcr.io-blue?labelColor=gray)](https://github.com/airdry/vestibule/pkgs/container/charts%2Fvestibule)

An HTTP rate-limiting and buffering proxy that sits in front of a
self-hosted [Sentry](https://sentry.io) installation and protects its
ingestion pipeline from SDK traffic spikes.

Point your Sentry DSNs at `vestibule` instead of Sentry — **no SDK
changes required**.

```
SDKs ──▶ vestibule ──▶ Sentry
          │
          └─ durable disk queue: spikes are buffered, not dropped
```

## Why

Self-hosted Sentry degrades when many applications emit a sudden burst of
telemetry: Relay and the processing workers saturate, and once processing
starts failing, Sentry's own rate limits can no longer take effect. The
only remaining lever is reconfiguring the SDKs of every application,
which is slow and operationally infeasible — so a single noisy service
can blind the whole organization.

`vestibule` puts a controllable gate in front of Sentry:

- **Rate limits live in one YAML file**, not in hundreds of SDK
  deployments, and reload without a restart.
- **SDK latency is decoupled from Sentry**: accepted telemetry is written
  to a durable disk queue and acknowledged immediately, so a slow or
  broken Sentry never slows your applications down.
- **Nothing is lost during an outage**: telemetry accumulates on disk and
  is replayed automatically once Sentry recovers.

New to Sentry or to the project? Start with
[**Concepts**](docs/concepts.md) — Sentry and vestibule explained in five
minutes, no prior knowledge assumed.

## How it works

One process, two HTTP listeners:

| Plane | Example port | Purpose |
| --- | --- | --- |
| Data Plane | `8080` | Reverse proxy for all Sentry traffic. Ingestion routes (`/api/{project_id}/...`, `/api/store/`) are inspected, rate-limited and queued; everything else (UI, static assets, `/js-sdk/`, `/api/0/relays/`) is passed through untouched. |
| Admin Plane | `8081` | `/healthz`, `/readyz`, `/metrics` (Prometheus), `/status`, `POST /reload`. |

For every ingestion request `vestibule`:

1. decompresses the body (`gzip`, `deflate`, `br`) and parses the Sentry
   Envelope;
2. classifies each Item as `event`, `transaction` or `other` and reads
   its environment;
3. applies a token-bucket Rate Limit Rule, resolved from the most
   specific scope (`project_id` + environment + category) down to global
   defaults;
4. strips only the throttled items, rebuilds a valid Envelope, appends it
   to the disk queue and acknowledges the SDK (`201 Created`, or `429 Too
   Many Requests` with `X-Sentry-Rate-Limits` when everything was
   throttled).

Background workers merge compatible queued Envelopes into gzip batches
and drain them to Sentry with bounded concurrency, pausing while Sentry
is unhealthy and resuming automatically on recovery. `/readyz` stays
`200 OK` during a Sentry outage, so Kubernetes keeps routing SDK traffic
into the buffer.

## Architecture

One process, two planes, one durable queue — the whole system at a
glance:

```mermaid
flowchart LR
    subgraph SDKS["Your applications"]
        SDK["Sentry SDKs\n(DSN pointed at vestibule)"]
    end

    subgraph VEST["vestibule (one process)"]
        DP["Data Plane :8080\ninspect · rate-limit · queue"]
        AP["Admin Plane :8081\n/healthz /readyz /metrics\n/status /reload"]
        Q[("Ingestion Queue\ndisk WAL + Checkpoint")]
        DWP["Delivery Workers\nmerge · gzip · backoff"]
        RL{{"Rate Limiter\n(in-memory)"}}
        DP --- RL
        DP --> Q
        Q --> DWP
    end

    subgraph SENTRY["Self-hosted Sentry"]
        NGINX["nginx (Upstream)\n→ Relay → Kafka → …"]
    end

    SDK -->|"POST /api/{project_id}/envelope/"| DP
    DWP -->|"batched, health-gated"| NGINX
    PROM["Prometheus"] -->|"scrape"| AP
    K8S["kubelet"] -->|"liveness / readiness"| AP
```

The full two-cluster Kubernetes topology — every edge labeled with its
concrete transport, the Envelope walk through Sentry's pipeline, and the
operational contract (probes, PVC, hot reload) — is in
[**docs/architecture.md**](docs/architecture.md), together with the
request-lifecycle table and the [ADRs](docs/adr/) behind each decision.

## Quick start

```bash
docker run --rm -p 8080:8080 -p 8081:8081 \
  -v "$PWD/config.yaml:/etc/vestibule/config.yaml:ro" \
  -v vestibule-queue:/var/lib/vestibule \
  ghcr.io/airdry/vestibule:0.11
```

There is no `latest` tag — every release is pinned explicitly; the tag
scheme is documented in [Releases](docs/release.md#image-tags).

Or from source:

```bash
cargo run --release -- --config config.yaml
```

The configuration path can also be supplied through `VESTIBULE_CONFIG`.

### Minimal configuration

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
    event:
      rate: 5      # items per second
      burst: 10    # bucket capacity
    transaction:
      rate: 2
      burst: 5
```

Every other setting has a default. Copy-pasteable configurations for
common deployment shapes live in [`docs/examples/`](docs/examples/), and
[`sample-apps/`](sample-apps/README.md) runs a full local stack (FastAPI,
Fastify and Fiber apps reporting through `vestibule`).

## Documentation

| I want to… | Read |
| --- | --- |
| Understand what this is and how it fits Sentry | [Concepts](docs/concepts.md) |
| Deploy it (Docker, Compose, TLS) | [Deployment](docs/deployment.md) |
| Tune every configuration key | [Configuration reference](docs/configuration.md) |
| Set or debug rate limits | [Rate limiting](docs/rate-limiting.md) |
| Size and trust the disk queue | [The Ingestion Queue](docs/queue.md) |
| Monitor, reload, and troubleshoot | [Operations](docs/operations.md) |
| Understand the architecture | [Architecture](docs/architecture.md) |
| See the full docs index | [docs/README.md](docs/README.md) |

Project docs:

- [`GLOSSARY.md`](GLOSSARY.md) — the domain language used across the
  codebase and docs;
- [`docs/adr/`](docs/adr/) — architectural decisions (in-memory rate
  limiting, disk-backed queue, readiness independent of upstream health);
- [`docs/release.md`](docs/release.md) — the GitHub Actions quality
  gates, image build and the approval-gated `ghcr.io` release process.

## Community

- Bugs and feature requests: [open an issue](https://github.com/airdry/vestibule/issues).
- Contributions: see [CONTRIBUTING.md](CONTRIBUTING.md) — development is
  strictly test-first, and the quality gates are enforced in CI.
- Security vulnerabilities: follow [SECURITY.md](SECURITY.md) (private
  disclosure, no public issues).

## License

[Apache-2.0](LICENSE)
