# Security Policy

## Supported versions

Security fixes are applied to the latest release and the main branch.

| Version | Supported |
|---|---|
| latest release | ✅ |
| older releases | ❌ |

## Reporting a vulnerability

Do **not** open a public GitHub issue for security vulnerabilities.

Report privately via [GitHub Security Advisories](https://github.com/airdry/vestibule/security/advisories/new)
("Report a vulnerability"). Include:

- a description of the issue and its impact;
- step-by-step reproduction (config, request, logs — redact credentials);
- affected versions and, if known, a suggested fix.

You will receive an acknowledgment within 7 days. Please keep the report
confidential until a fixed release is published; we will credit you in the
advisory if you wish.

## Scope

In scope:

- the Data Plane and Admin Plane HTTP surfaces (request parsing,
  decompression, the Sentry Wire codec);
- the disk Ingestion Queue (frame parsing, recovery, checkpoint);
- the configuration loader and hot-reload path;
- the published container image and release pipeline.

Out of scope:

- vulnerabilities in self-hosted Sentry itself (report upstream to
  [Sentry](https://github.com/getsentry/sentry/security/advisories/new));
- denial of service by traffic volume that `vestibule` is explicitly
  designed to absorb on behalf of Sentry (rate limiting and queue
  overflow are documented, counted behaviors — see
  [`docs/queue.md`](docs/queue.md)).

## Design notes

`vestibule` is a proxy in front of Sentry and inherits a few deliberate
postures worth knowing when assessing reports:

- The Admin Plane is intended to be network-isolated; it serves no
  authentication by design. Deploy it off the public internet (see
  [`docs/deployment.md`](docs/deployment.md#tls-termination)).
- Decompression of untrusted bodies is bounded by
  `ingest.max_decompressed_body_bytes`; corrupt or unsupported encodings
  fail open (the raw bytes are preserved) rather than rejected.
- The WAL frame scanner rejects oversized declared frame lengths without
  allocating them.
