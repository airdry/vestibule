# Rate limiting

`vestibule` enforces **Rate Limit Rules** with local in-memory token
buckets (per [ADR-0001](adr/0001-local-in-memory-rate-limiting.md)): no
external state, no network hop, microsecond decisions on the hot path.
This page explains how items are classified, how rules are resolved, what
the SDK sees when throttled, and how the buckets behave over time.

## What gets rate-limited

Only **Ingestion Route** requests are inspected — paths matching
`/api/{project_id}/...` (with a positive numeric project id) or the legacy
`/api/store/`. Everything else (Sentry UI, static assets, `/js-sdk/`,
`/api/0/relays/`) is Pass-Through Traffic and is never rate-limited.

Each request body is decompressed (`gzip`, `deflate`, `br`) and parsed
into a Sentry **Envelope** (or a legacy store event). Every **Item** in
the envelope is classified into an **Item Category**:

| Category | Items |
|---|---|
| `event` | error events |
| `transaction` | performance transactions |
| `other` | everything else: `session`, `replay_event`, `profile`, `attachment`, `client_report`, … |

The environment of an item is read from the envelope item headers (for
store events, from the event payload itself).

## Rule resolution: most specific scope wins

Rules are configured per **scope**: a scope may define rules for the three
categories and per-environment overrides. For each item, vestibule
resolves the rule from the most specific scope to the global default, and
the first match wins:

1. `project_id` + `environment` + category
2. `project_id` + any environment + category
3. global defaults + `environment` + category
4. global defaults + any environment + category

If no rule matches at any scope, the item is **unlimited** — it is always
accepted and consumes no tokens.

### Worked example

Given this configuration:

```yaml
rate_limits:
  defaults:
    event:      { rate: 5,  burst: 10 }
    transaction: { rate: 2,  burst: 5 }
    environments:
      production:
        event:  { rate: 1,  burst: 2 }
  projects:
    42:
      event:    { rate: 3,  burst: 6 }
      environments:
        staging:
          event: { rate: 20, burst: 40 }
```

…these items resolve as follows:

| Project | Environment | Category | Matched scope | Rule |
|---|---|---|---|---|
| 42 | staging | event | project + env + category | 20 rps, burst 40 |
| 42 | staging | transaction | project + any env + category | — (unlimited) |
| 42 | production | event | project + any env + category | 3 rps, burst 6 |
| 42 | unknown-env | event | project + any env + category | 3 rps, burst 6 |
| 7 | production | event | defaults + env + category | 1 rps, burst 2 |
| 7 | staging | event | defaults + any env + category | 5 rps, burst 10 |
| 7 | staging | transaction | defaults + any env + category | 2 rps, burst 5 |
| 7 | staging | session (`other`) | — | unlimited |
| — (`/api/store/`) | prod | event | defaults + any env + category | 5 rps, burst 10 |

Note the two subtleties: a project-level category rule shadows the global
environment rule for that project (row 4), and a category without any
matching rule is unlimited even when other categories are limited
(rows 2 and 8).

## Token bucket semantics

Each `(project_id, environment, category)` triple has one bucket:

- **`rate`** — the refill speed in tokens per second (fractional values
  allowed, e.g. `0.25` = one token every 4 seconds).
- **`burst`** — the bucket capacity: the maximum number of items that can
  be accepted at once, and the maximum accumulation during idle time.

Every accepted item consumes one token. When the bucket is empty, the
item is throttled and vestibule computes the exact time until one token
refills (`deficit / rate`, rounded up, minimum 1 second).

Buckets live in a bounded LRU/TTL table:

- buckets idle longer than `rate_limits.bucket_ttl` (default `10m`) are
  evicted and start full next time;
- when the table reaches `rate_limits.max_buckets` (default `10000`), the
  least-recently-used bucket is evicted — under extreme project
  cardinality this makes the limiter approximate (some buckets reset),
  but never lets memory grow unbounded.

The bucket table survives configuration reloads: reloading changes the
bounds and the rules but does not reset active buckets.

## What the SDK sees

Rate limiting is applied **per item, not per request**. One envelope can
be partially accepted:

| Outcome | Response |
|---|---|
| All items accepted | `201 Created` (or `ingest.success_status_code`), body `{"id": "<event_id>"}` when the envelope carried one. The envelope is queued for delivery. |
| Some items throttled | Same success status, plus an `X-Sentry-Rate-Limits` header. Only the throttled items are stripped; a valid envelope of the remaining items is queued. |
| All items throttled | `429 Too Many Requests` with `X-Sentry-Rate-Limits` and `Retry-After`. Nothing is queued. |
| Body too large | `413 Payload Too Large`. Nothing is queued. |

### The `X-Sentry-Rate-Limits` header

The header follows the Sentry convention — a semicolon-separated list of
`<retry_after>:<category>:<project_id>` entries, one per throttled
`(category, project)` pair, with the largest `retry_after` seen for that
pair:

```
X-Sentry-Rate-Limits: 3:event:42;1:transaction:42
```

The project segment is empty when no project id is known (the global
`/api/store/` route): `5:event:`.

### The `Retry-After` header

On a full `429`, `Retry-After` carries the largest computed retry delay
across all throttled items, in whole seconds. SDKs honoring it will back
off instead of hammering the proxy.

## Observing the limiter

- `vestibule_ingest_items_total{project_id, environment, category,
  action}` — counters per classification outcome (`action` is `accepted`
  or `throttled`). See [Operations → Metrics](operations.md#metrics).
- `429` responses appear in `vestibule_http_requests_total` under
  `status_class="4xx"`.

A burst of `429`s usually means the configured `rate` is genuinely too
low for a project — or that a misbehaving SDK is retrying without
honoring `Retry-After`; see the
[troubleshooting table](operations.md#troubleshooting).
