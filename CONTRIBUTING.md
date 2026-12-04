# Contributing to vestibule

Thank you for considering a contribution. This document covers the
development workflow; the domain language is defined in
[`GLOSSARY.md`](GLOSSARY.md) and architectural decisions in
[`docs/adr/`](docs/adr/) — new code must follow both.

## Development setup

All tool versions and tasks are pinned with [mise](https://mise.jdx.dev/)
(`mise.toml`) — no manual toolchain setup:

```bash
mise install          # rust toolchain + cargo plugins
mise run              # list available tasks
mise run gates        # every quality gate, in CI order
```

## Workflow

Development is strictly test-first (red → green → refactor):

1. Pick or file an issue describing observable behavior.
2. Write a failing test for the next acceptance criterion — through the
   public seams: the localhost HTTP boundary with a mock Upstream, the
   config parser, or the WAL format. Run `mise run test` and confirm it
   fails for the expected reason.
3. Write the minimal production code that makes it pass.
4. Refactor while green, keeping the diff minimal.

## Quality gates

A contribution is complete only when every gate passes. One command runs
them all in CI order (compile-free checks before the expensive build):

```bash
mise run gates
```

The individual tasks, if you need to run one on its own:

| Task | Gate |
|---|---|
| `mise run fmt-check` | rustfmt |
| `mise run lint` | clippy with warnings denied |
| `mise run machete` | no unused dependencies |
| `mise run deny` | RustSec advisories, licenses, bans |
| `mise run test` | full test suite, zero failing or ignored tests |
| `mise run lint-test` | clippy + tests in one compilation pass |

No `.unwrap()` / `.expect()` in production code — propagate typed errors
(`thiserror` for domain errors, `anyhow` only at the binary boundary).

## Documentation

User-facing behavior changes must update the relevant page under
`docs/` (see [`docs/README.md`](docs/README.md) for the structure).
Configuration examples under `docs/examples/` are validated by a test
against the real parser — an example that fails validation breaks the
build.

To exercise the full local stack (three Sentry-SDK applications reporting
through `vestibule`), use the sample-apps tasks: `mise run sample-apps`
(start), `mise run sample-apps-traffic` (generate traffic),
`mise run sample-apps-logs` (follow logs), `mise run sample-apps-down`
(stop). The full list — including the chaos-scenario tasks
(`sample-apps-chaos-up`, `sample-apps-chaos-down`,
`sample-apps-chaos-verify`) — lives in `mise.toml` (`mise run` lists
them all) and is exercised in
[`sample-apps/README.md`](sample-apps/README.md); treat those as the
single source of truth rather than this enumeration.

## Pull requests

- Keep PRs atomic: one behavior change per PR.
- Write commit messages following [Conventional Commits](https://www.conventionalcommits.org/)
  (`feat:`, `fix:`, `docs:`, `refactor:`, `chore:`).
- Describe the observable behavior change, not the implementation.

## Reporting bugs and security issues

- Bugs and feature requests: open a GitHub issue with reproduction steps
  and the relevant `/status` output or logs (redact credentials).
- Security vulnerabilities: follow [SECURITY.md](SECURITY.md) — do not
  open a public issue.

## License

By contributing you agree that your contributions are licensed under the
[Apache-2.0 License](LICENSE).
