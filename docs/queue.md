# The Ingestion Queue

The Ingestion Queue is the durable, disk-backed store-and-forward queue
between HTTP ingestion and background delivery (per
[ADR-0002](adr/0002-async-disk-backed-ingestion-queue.md)). It is what
makes the two decoupled: an SDK request is acknowledged the moment its
payload is durably on disk, and delivery to the Upstream happens later,
in merged batches, at a controlled rate.

This page explains the on-disk layout, the tuning knobs and their
trade-offs, how to size the disk, and what happens across restarts and
crashes.

## On-disk layout

Everything lives in `queue.dir`:

```
queue.dir/
├── wal-00000000000000000001.log   # segment files, append-only
├── wal-00000000000000000002.log
├── wal-00000000000000000003.log   # the active segment
└── checkpoint                     # 16 bytes: segment id + byte offset
```

- **Segments** are numbered, append-only files named
  `wal-<20-digit-id>.log`. The newest segment is *active* and receives
  all appends; when it reaches `queue.segment_size_bytes` it is rotated
  into a closed segment and a new one starts.
- **Frames** are fixed-layout records inside a segment (see below).
- The **Checkpoint** is the durable consumer position: every record
  *before* it is fully handled (delivered, dropped by TTL, or dropped by
  the overflow policy). It is updated atomically (write to
  `checkpoint.tmp`, rename over `checkpoint`) only after confirmed
  delivery of a contiguous prefix.

### Frame layout

Each frame is:

| Field | Size | Purpose |
|---|---|---|
| length prefix | 8 bytes, little-endian `u64` | total frame size |
| CRC32 checksum | 4 bytes | integrity of the payload |
| enqueue timestamp | 8 bytes, Unix epoch ms | drives `queue.max_age` TTL |
| route | length-prefixed string | e.g. `/api/42/envelope/` |
| auth metadata | length-prefixed string | query string + forwarded headers (`X-Sentry-Auth`, `Content-Type`, `Content-Encoding`) |
| payload | the rest | the raw request body bytes |

The maximum frame size is derived, not configured: the compressed body
limit (`ingest.max_compressed_body_bytes`) plus 1 KiB of metadata
headroom. The frame scanner uses this bound to reject a corrupted length
prefix without allocating the declared size.

## Tuning knobs and trade-offs

| Key | Default | Trade-off |
|---|---|---|
| `queue.max_bytes` | 1 GiB | The total disk budget. Larger = longer survivable Upstream outages (see sizing below). When exceeded, the `drop_oldest` policy deletes the oldest whole *closed* segments, preserving the freshest telemetry. |
| `queue.segment_size_bytes` | 16 MiB | Rotation threshold. Smaller segments make overflow eviction and checkpoint advancement finer-grained; larger segments mean fewer files and slightly less metadata overhead. |
| `queue.max_age` | 24h | Record TTL. Records older than this are skipped during delivery and counted in `vestibule_queue_dropped_total{reason="ttl"}`. Set it to how long you are willing to keep replaying old telemetry after a long outage. |
| `queue.fsync_mode` | `periodic` | Durability vs latency, see below. |
| `queue.fsync_interval` | 200ms | The fsync period for `periodic` mode. |

### Choosing an fsync mode

| Mode | Behavior | Durability | Cost |
|---|---|---|---|
| `periodic` (default) | fsync every `fsync_interval` | up to `fsync_interval` of accepted telemetry can be lost on an OS/machine crash (process crash loses nothing — the OS still holds the pages) | near-zero |
| `every_write` | fsync after every appended record | zero loss on machine crash | one fsync per ingestion request; the strictest option |
| `buffered` | rely on the OS page cache | loses recent writes on machine crash | none |

For most deployments `periodic` with the default 200 ms is the right
balance: it survives process crashes losslessly and bounds machine-crash
loss to a fraction of a second of telemetry.

## Sizing the disk

The queue absorbs an Upstream outage. The disk budget must cover the
worst outage you are willing to tolerate:

```
required_bytes ≈ ingest_rate_bytes_per_sec × expected_outage_seconds × safety_factor
```

Worked example: your applications emit 2 MiB/s of envelope traffic on
average, you want to survive a 1-hour Sentry outage, and you add a 2×
safety factor for bursts:

```
2 MiB/s × 3600 s × 2 ≈ 14 GiB   →  queue.max_bytes: 15032385536
```

Two caveats:

- **Overflow drops the oldest data, not the newest.** If the budget is
  exceeded anyway, `drop_oldest` deletes whole closed segments from the
  front — you lose the *oldest* telemetry, which is usually the right
  call during an ongoing incident. Watch
  `vestibule_queue_dropped_total{reason="overflow"}` to detect it.
- **TTL bounds the replay window.** With the default `max_age: 24h`,
  telemetry older than a day is dropped at delivery time even if it is
  still on disk. Keep `max_age` consistent with the outage duration your
  disk budget implies.

## Restarts and crashes

| Event | What happens |
|---|---|
| **Graceful shutdown** (`SIGTERM`) | `/readyz` flips to `503`, in-flight ingestion requests finish within `server.shutdown_timeout`, the queue and checkpoint are flushed and fsynced, exit `0`. Nothing is lost. |
| **Process crash / `kill -9`** | On restart, the WAL is scanned from the checkpoint: incomplete trailing frames (torn appends) are truncated; frames failing the CRC check are excised and counted as `{reason="corrupt"}`. Records claimed but not yet checkpointed are **replayed at-least-once** — Sentry deduplicates by event id, so redelivery is safe. |
| **Machine crash / power loss** | Same recovery, plus: with `fsync_mode: periodic`, appends since the last fsync are lost (bounded by `fsync_interval`). |
| **Corrupted mid-segment frame** (bit rot, partial write in the middle) | The frame is excised at startup, counted as `{reason="corrupt"}`, and delivery resumes after it. One bad frame never blocks the queue. |
| **Queue directory removed/unmounted** | `/healthz` reports `503` ("ingestion queue inaccessible") so the orchestrator restarts the pod; ingestion requests fail until the directory is back. |

The at-least-once guarantee is deliberate: vestibule never silently
drops accepted telemetry except through the three explicit, counted
paths — TTL expiry, overflow eviction, and unrecoverable `4xx` delivery
rejections (see [Operations → Metrics](operations.md#metrics)).

## Observing the queue

- `vestibule_queue_bytes`, `vestibule_queue_items`,
  `vestibule_queue_segments`, `vestibule_queue_oldest_age_seconds` —
  utilization gauges, also visible in `GET /status`.
- `vestibule_queue_dropped_total{reason="ttl"|"overflow"|"upstream_4xx"|"corrupt"}`
  — cumulative drops by reason.
- `GET /status` reports `pending_bytes`, `pending_items`, `segments` and
  the oldest pending record's age — the fastest way to answer "is the
  queue draining?" during an incident.
