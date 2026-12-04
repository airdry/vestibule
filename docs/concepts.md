# Concepts: Sentry and vestibule in five minutes

This page explains everything you need to understand the rest of the
documentation — even if you have never used [Sentry](https://sentry.io)
before. Terminology follows [`GLOSSARY.md`](../GLOSSARY.md).

## What is Sentry?

Sentry is an application monitoring service: your applications (web
backends, mobile apps, scripts) report errors and performance data to it,
and it stores, aggregates and shows them. You can use the hosted
[sentry.io](https://sentry.io) service or run your own copy — the
self-hosted option. `vestibule` exists for the self-hosted option.

## How applications talk to Sentry

Every application that reports to Sentry is configured with a **DSN**
(Data Source Name) — a URL that looks like this:

```
https://examplePublicKey@o0.ingest.sentry.example.com/42
```

It has three parts:

| Part | Meaning |
|---|---|
| `examplePublicKey` | the auth key identifying the application |
| `ingest.sentry.example.com` | the host telemetry is sent to |
| `42` | the **project id** — one Sentry "project" per application |

The application's Sentry SDK serializes each report into an **Envelope** —
a newline-delimited payload containing a small header and one or more
**Items** (an error `event`, a performance `transaction`, a `session`, an
attachment, and so on) — and sends it with an HTTP `POST` to a path like
`/api/42/envelope/` on the DSN host. That is the entire integration: the
SDK only knows the DSN URL.

## The problem vestibule solves

Self-hosted Sentry is a large distributed system (nginx, Relay, Kafka,
ClickHouse, workers…). When many applications emit a sudden burst of
telemetry — a deploy gone wrong, a retry storm, an incident that makes
every service log errors at once — the ingestion pipeline saturates:

- SDK requests time out or fail, which **slows down or breaks your
  applications** (Sentry SDKs retry and buffer, but they are not built to
  absorb unbounded outages);
- once Sentry is overloaded, its own rate limiting can no longer take
  effect, so the flood continues;
- the only remaining lever — reconfiguring the rate limits inside hundreds
  of SDK deployments — is slow and operationally infeasible.

One noisy service can effectively blind error monitoring for the whole
organization.

## What vestibule does

`vestibule` is a single binary (a proxy) that you point your DSNs at
**instead of Sentry**. No SDK changes are required — you only change the
host in the DSN:

```
https://examplePublicKey@vestibule.example.com/42
```

It then:

1. **Rate-limits** telemetry per project, environment and item type using
   rules in one YAML file, hot-reloadable without a restart
   ([rate limiting](rate-limiting.md));
2. **Buffers** accepted telemetry in a durable disk queue and acknowledges
   the SDK immediately, so a slow or broken Sentry never slows your
   applications down ([the queue](queue.md));
3. **Delivers** the queued telemetry to Sentry in merged, compressed
   batches in the background, pausing while Sentry is unhealthy and
   resuming automatically on recovery — nothing accepted is lost during an
   outage;
4. **Passes everything else through** untouched: the Sentry web UI,
   static assets, and other non-ingestion traffic are forwarded to Sentry
   as-is, so vestibule can sit in front of a whole Sentry installation.

The result: your applications always get a fast acknowledgment, Sentry's
pipeline receives a controlled, smoothed stream, and spikes accumulate on
disk instead of taking Sentry down.

## The two HTTP listeners

One `vestibule` process exposes two HTTP ports:

| Plane | Default port | What it serves |
|---|---|---|
| **Data Plane** | `8080` | Everything SDKs and browsers send: ingestion routes are inspected, rate-limited and queued; all other traffic is passed through to Sentry. |
| **Admin Plane** | `8081` | Operational endpoints for humans and orchestrators: health probes, Prometheus metrics, status, config reload. See [operations](operations.md). |

## Where to go next

- [Quick start and deployment recipes](deployment.md)
- [Full configuration reference](configuration.md)
- [How rate limiting works](rate-limiting.md)
- [How the disk queue works](queue.md)
- [Running and troubleshooting](operations.md)
- [Architecture (two-cluster diagram, request lifecycle)](architecture.md)
- [Design decisions (ADRs)](adr/0001-local-in-memory-rate-limiting.md)
