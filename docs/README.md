# Documentation

Documentation for `vestibule`, organized by what you are trying to do.
Start here if you are new; the root [README](../README.md) is the landing
page.

## Learn

| Page | What it covers |
|---|---|
| [Concepts](concepts.md) | Sentry and vestibule in five minutes — DSNs, Envelopes, why the proxy exists. Start here if you have never used Sentry. |
| [Architecture](architecture.md) | The two-cluster deployment topology and the request lifecycle, end to end. |
| [Rate limiting](rate-limiting.md) | How Rate Limit Rules are resolved, token-bucket semantics, and what the SDK sees. |
| [The Ingestion Queue](queue.md) | The disk queue: on-disk layout, tuning trade-offs, sizing math, crash behavior. |
| [Design decisions (ADRs)](adr/0001-local-in-memory-rate-limiting.md) | Why the rate limiter is in-memory, why the queue is a disk WAL, why readiness ignores upstream health. |

## Do

| Page | What it covers |
|---|---|
| [Deployment](deployment.md) | Docker, Docker Compose, TLS termination, the DSN cutover, sizing. |
| [Operations](operations.md) | Admin Plane endpoints, metrics and alerting, logging, reloads, graceful shutdown, troubleshooting. |
| [Sample apps](../sample-apps/README.md) | A full local stack: three Sentry-SDK applications reporting through vestibule. |

## Reference

| Page | What it covers |
|---|---|
| [Configuration](configuration.md) | Every YAML key: type, default, validation, hot-reloadable or startup-only. |
| [Examples](examples/) | Copy-pasteable configurations: minimal, production, multi-project, high-volume. |
| [Glossary](../GLOSSARY.md) | The domain language used across the codebase and docs. |
| [Release](release.md) | The GitHub Actions quality gates and the image release process. |

## Contribute

See [CONTRIBUTING](../CONTRIBUTING.md) for the development workflow and
[SECURITY](../SECURITY.md) for reporting vulnerabilities.
