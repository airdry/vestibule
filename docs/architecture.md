# Architecture

This document shows `vestibule` deployed on a worked example: two Kubernetes
clusters, every edge labelled with its concrete transport (route path,
protocol, port, or K8s Service name). The Sentry cluster side is modelled
after the official
[application overview](https://develop.sentry.dev/application-architecture/overview/)
("High level overview"); components that `vestibule` never talks to are kept
for fidelity with the source diagram and marked as **prune candidates**.

Terminology follows [`GLOSSARY.md`](../GLOSSARY.md).

## Deployment topology

```mermaid
graph TB
    subgraph APPCLUSTER["☸️ Kubernetes cluster: cluster"]
        subgraph APPNS["namespace: apps"]
            subgraph SAMPLE["sample-apps — Sentry SDKs, one per language"]
                FASTAPI["🐍 fastapi<br/>sentry-sdk (Python)"]
                FASTIFY["🟩 fastify<br/>sentry-sdk (Node.js)"]
                FIBER["🐹 fiber<br/>sentry-sdk (Go)"]
            end

            VESTSVC["Service: vestibule<br/>ClusterIP :8080"]

            subgraph VEST["⚙️ vestibule (StatefulSet)"]
                DP["Data Plane :8080<br/>Ingestion Route inspection<br/>+ rate limiting"]
                AP["Admin Plane :8081<br/>/healthz /readyz<br/>/metrics /status /reload"]
                DWP["Delivery Worker Pool<br/>batched, gzip, health-gated"]
                HP["Health Prober"]
                CW["Config Watcher<br/>+ SIGHUP Reloader"]
                RL{{"Rate Limiter<br/>(in-memory)"}}
            end

            PVC[("💾 PVC: vestibule-queue<br/>Ingestion Queue<br/>WAL segments + Checkpoint")]
            CM["📝 ConfigMap: vestibule-config<br/>YAML, hot-reloadable"]
        end
    end

    ELB{{"🌐 ELB (cloud load balancer)<br/>sentry.example.com"}}

    subgraph SENTRYCLUSTER["☸️ Kubernetes cluster: sentry"]
        subgraph SENTRYNS["namespace: sentry"]
            NGINX["🌐 nginx (Upstream)"]
            RELAY["Relay"]
            KAFKA[("📨 kafka")]
            WEB["Sentry (web)"]
            WORKER["Sentry (worker)"]
            SNUBA["Snuba"]
            CH[("💾 clickhouse")]
            PG[("💾 postgres")]
            REDIS[("⚡ redis")]
            MEMC[("⚡ memcached")]
            SYM["symbolicator"]
            SEER["seer"]
            LP["launchpad"]
        end
    end

    PROM["📊 Prometheus"]
    KUBELET["🔧 kubelet"]

    %% SDK ingestion: sample-apps -> vestibule (same namespace)
    FASTAPI -->|"POST /api/1/envelope/"| VESTSVC
    FASTIFY -->|"POST /api/2/envelope/"| VESTSVC
    FIBER -->|"POST /api/3/envelope/"| VESTSVC
    VESTSVC -->|"HTTP :8080"| DP

    %% vestibule internals
    DP -->|"WAL append + fsync"| PVC
    DWP -->|"Claim + Checkpoint commit"| PVC
    DP -->|"token bucket check"| RL
    CM -.->|"file watch / SIGHUP / POST /reload"| CW

    %% cross-cluster delivery
    DWP -->|"POST /api/&#123;project_id&#125;/envelope/<br/>merged + gzip"| ELB
    HP -->|"GET /upstream-healthcheck<br/>(Upstream Health probe)"| ELB

    %% ELB (cloud resource) terminates into the Sentry cluster's nginx;
    %% nginx (Upstream) then publishes envelope traffic to Relay and
    %% UI/API traffic to Sentry web
    ELB -->|"sentry.example.com (all traffic)"| NGINX
    NGINX -->|"sentry.example.com/api/0/envelope/"| RELAY
    NGINX -->|"sentry.example.com"| WEB

    %% Sentry internals (official overview)
    RELAY --> KAFKA
    RELAY --> REDIS
    WEB --> SNUBA
    WEB --> MEMC
    WEB --> PG
    WEB --> REDIS
    WEB --> KAFKA
    WEB --> WORKER
    SNUBA --> REDIS
    SNUBA --> CH
    SNUBA --> KAFKA
    WORKER --> MEMC
    WORKER --> REDIS
    WORKER --> PG
    WORKER --> SYM
    WORKER --> LP
    WORKER --> SEER
    SEER --> PG

    %% K8s operational contract
    KUBELET -->|"GET /healthz (liveness)"| AP
    KUBELET -->|"GET /readyz (readiness,<br/>503 while draining)"| AP
    PROM -->|"GET /metrics (scrape)"| AP

    classDef sdk fill:#FFE4B5,stroke:#333,stroke-width:2px,color:black
    classDef vestibule fill:#90EE90,stroke:#333,stroke-width:2px,color:darkgreen
    classDef storage fill:#E6E6FA,stroke:#333,stroke-width:2px,color:darkblue
    classDef cache fill:#87CEEB,stroke:#333,stroke-width:2px,color:darkblue
    classDef edge fill:#87CEEB,stroke:#333,stroke-width:2px,color:darkblue
    classDef k8s fill:#F0E68C,stroke:#333,stroke-width:2px,color:black
    classDef prune fill:#F0E68C,stroke:#333,stroke-width:1px,color:black,stroke-dasharray: 5 5

    class FASTAPI,FASTIFY,FIBER sdk
    class DP,AP,DWP,HP,CW,RL vestibule
    class PVC,PG,CH,KAFKA storage
    class REDIS,MEMC cache
    class NGINX,RELAY,WEB,WORKER,SNUBA edge
    class ELB edge
    class VESTSVC,CM,PROM,KUBELET k8s
    class SYM,SEER,LP,MEMC prune
```

**Legend**

- **Solid edges** — telemetry or request flow; every label is the concrete
  transport (HTTP route, port, or K8s Service).
- **Dashed edges** — control plane (hot reload, K8s probes, metrics scrape).
- **Dashed node borders** (`symbolicator`, `seer`, `launchpad`, `memcached`) —
  **prune candidates**: present in the official overview but never touched by
  `vestibule` traffic; they will be pruned from this diagram in a later
  revision (decision recorded in ticket 30 comments).
- `RL` (Rate Limiter) is drawn with a hexagon to mark it as in-process state,
  not a network hop.

### Kubernetes operational contract

| Concern | Mechanism | Diagram nodes |
|---|---|---|
| Liveness | kubelet probe `GET /healthz` on the Admin Plane | `KUBELET` → `AP` |
| Readiness | kubelet probe `GET /readyz`; answers `503` while draining (graceful shutdown), independent of `Upstream Health` (ADR-0003) | `KUBELET` → `AP` |
| Metrics | Prometheus scrape `GET /metrics` (RED metrics) | `PROM` → `AP` |
| Durable queue | `queue.dir` on a PVC; WAL segments + Checkpoint survive pod restarts | `PVC` |
| Hot reload | ConfigMap-mounted YAML; file watcher, `SIGHUP`, and `POST /reload` all go through the same Reload Manager | `CM` ⇢ `CW` |
| Graceful shutdown | `terminationGracePeriodSeconds` **must exceed** the hot-reloadable `shutdown_timeout` plus the final queue fsync, or `SIGKILL` can cut the final sync short | `VEST` |
| Upstream Health | active `GET /upstream-healthcheck` probes from the Health Prober to the Sentry cluster, plus passive delivery failures | `HP` → `ELB` |

The workload is drawn as a **StatefulSet** (preferred: a per-pod PVC keeps
the Ingestion Queue across rescheduling). A plain Deployment also works
when the queue volume outlives the pod — see
[Deployment → StatefulSet is preferred](deployment.md#statefulset-is-preferred-deployment-also-works).

## One Envelope through the system

The walk below references the nodes of the topology diagram and follows a
single Envelope from a sample app to Clickhouse.

```mermaid
sequenceDiagram
    autonumber
    participant SDK as Sentry SDK<br/>(fastapi / fastify / fiber)
    participant DP as vestibule Data Plane
    participant RL as Rate Limiter
    participant WAL as Ingestion Queue (PVC)
    participant DWP as Delivery Worker Pool
    participant ELB as ELB (cloud LB)
    participant NG as nginx (Upstream)
    participant REL as Relay
    participant K as kafka
    participant S as Snuba
    participant CH as clickhouse

    SDK->>DP: POST /api/{project_id}/envelope/
    DP->>RL: classify Items (event / transaction / other),<br/>match Rate Limit Rule
    alt rate limited
        RL-->>SDK: 429 (Retry-After)
    else accepted
        DP->>WAL: append record + fsync
        WAL-->>DP: durable
        DP-->>SDK: 201 (ingest.success_status_code)
    end
    DWP->>WAL: Claim records, Merge Group by (route, credentials)
    DWP->>WAL: Checkpoint commit (contiguous prefix)
    DWP->>ELB: POST /api/{project_id}/envelope/ (merged, gzip)<br/>X-Sentry-Auth forwarded
    ELB->>NG: forward (sentry.example.com)
    NG->>REL: publish envelope to Relay
    REL->>K: produce ingest message
    K->>S: consumers → store tasks
    S->>CH: write events / transactions
```

### Prose walk

1. **Accept** — a sample app's Sentry SDK sends
   `POST /api/{project_id}/envelope/` to the `vestibule` Service (`VESTSVC`)
   in namespace `apps`. The Data Plane (`DP`) matches the request against the
   Ingestion Route patterns (`/api/{project_id}/...`, `/api/store/`); UI and
   other Pass-Through Traffic would be forwarded to Upstream untouched.
2. **Rate limit** — the Rate Limiter (`RL`) classifies each Item Category
   (`event`, `transaction`, `other`) and matches the most specific Rate Limit
   Rule (project → environment → category → global default). Throttled
   requests get `429`; accepted requests continue.
3. **Queue** — the Envelope is appended to the Ingestion Queue on the PVC
   (`WAL`): a WAL record plus `fsync` (periodic or per-write, per config).
   Only then does the SDK receive `201`. Nothing accepted is ever lost to a
   crash: uncommitted Claims are replayed at-least-once after a restart.
4. **Batch** — the Delivery Worker Pool (`DWP`) claims queued records, groups
   `/envelope/` records sharing one `(route, credentials)` key into a Merge
   Group, and merges them into a single gzip-compressed Envelope, gated on
   `Upstream Health`.
5. **Deliver** — the Delivery Worker Pool sends
   `POST /api/{project_id}/envelope/` across the cluster boundary to the ELB
   (`sentry.example.com`). The ELB is a cloud resource: it forwards all
   traffic to nginx (Upstream) in the `sentry` cluster, and nginx publishes
   the envelope to Relay. The Health Prober (`HP`) keeps probing
   `GET /upstream-healthcheck` through the same ELB and nginx; failures flip
   `Upstream Health` to `Unhealthy` and delivery
   holds until the Checkpoint can advance again.
6. **Sentry pipeline** — Relay validates and produces to `kafka`; consumers
   and background tasks hand events to Snuba (`S`), which writes to
   `clickhouse` (`CH`). Browser/UI traffic to `sentry.example.com` reaches
   Sentry (web) through the ELB and nginx and never passes through
   `vestibule`.

## Request lifecycle

The stages every request passes through, with the design decision behind
each. The sequence diagram above shows the happy path for one Envelope;
this is the complete map, including the branches.

| # | Stage | What happens | Decision |
|---|---|---|---|
| 1 | **Route classification** | The Data Plane matches the path: `/api/{project_id}/...` (positive numeric id) or `/api/store/` is an Ingestion Route; everything else is Pass-Through Traffic forwarded to the Upstream untouched. | — |
| 2 | **Body capture** | The body is read with the compressed-size limit enforced up front (`413` past it), then decompressed (`gzip`, `deflate`, `br`) with a decompressed-size cap; corrupt or unsupported encodings fail open and the raw bytes are preserved. | — |
| 3 | **Codec parse** | The payload is parsed into an Envelope (or a legacy store event); each Item is classified `event` / `transaction` / `other` with its environment. | — |
| 4 | **Rate limiting** | Each Item is checked against the most specific Rate Limit Rule (project → environment → category → global default) in the in-memory token-bucket limiter. | [ADR-0001](adr/0001-local-in-memory-rate-limiting.md) |
| 5 | **Acknowledge or throttle** | All items allowed → the original bytes are appended to the queue and the SDK gets `201` immediately. Some throttled → the throttled items are stripped, a valid rebuilt envelope is queued, the SDK gets `201` + `X-Sentry-Rate-Limits`. All throttled → `429` + `X-Sentry-Rate-Limits` + `Retry-After`, nothing queued. | — |
| 6 | **Durable queue** | The record (route, auth metadata, payload) is appended to the WAL segment with the configured fsync policy; only then is the SDK acknowledged. | [ADR-0002](adr/0002-async-disk-backed-ingestion-queue.md) |
| 7 | **Batch & deliver** | Delivery workers claim records, merge `/envelope/` records sharing one `(route, credentials)` key into a gzip batch, and POST to the Upstream — gated on Upstream Health, with exponential backoff on transient failures and a bounded drain rate. | [ADR-0002](adr/0002-async-disk-backed-ingestion-queue.md) |
| 8 | **Checkpoint** | After confirmed delivery of a contiguous prefix, the Checkpoint advances atomically; uncommitted claims replay at-least-once after a restart. | [ADR-0002](adr/0002-async-disk-backed-ingestion-queue.md) |
| 9 | **Health gating** | Active probes (`GET /upstream-healthcheck`) plus passive delivery failures drive Upstream Health with hysteresis; while `Unhealthy`, delivery holds and the queue absorbs traffic — ingestion is unaffected. | [ADR-0003](adr/0003-readiness-independent-of-upstream-health.md) |

Operational detail for each stage — the exact response contract, the WAL
frame layout, the retry policy — lives in
[rate limiting](rate-limiting.md), [the queue](queue.md) and
[operations](operations.md).

## Source fidelity and pruning plan

The `sentry` cluster side reproduces the official
[High level overview](https://develop.sentry.dev/application-architecture/overview/)
node-for-node (nginx, Relay, kafka, Sentry web, Sentry worker, Snuba,
clickhouse, postgres, redis, memcached, symbolicator, seer, launchpad) so
reviewers can diff against the source. One deliberate deviation: in the
source diagram the load balancer points at Relay and Sentry web directly,
while here the ELB (a cloud resource) forwards all traffic to nginx
(Upstream), and nginx publishes envelope traffic to Relay and UI/API traffic
to Sentry web — matching the self-hosted Sentry topology where nginx fronts
Relay. Components `vestibule` traffic never
touches — `symbolicator`, `seer`, `launchpad`, `memcached` — are drawn with
dashed borders as prune candidates. When the diagram is pruned to "only what
vestibule's traffic touches", record the decision in the ticket comments.
