# CI and release process

`vestibule` is validated and published entirely by GitHub Actions. The workflows
live in [`.github/workflows/`](../.github/workflows/) and are deliberately thin:
they call the same [`mise`](https://mise.jdx.dev) tasks developers run locally, so
the pinned tool versions in `mise.toml` are the single source of truth.

## Workflows

| Workflow | File | Trigger | What it does |
| --- | --- | --- | --- |
| Quality gates | `quality-gates.yml` | Called by the two workflows below | Rust 1.100.0, `cargo-deny` 0.22.0, `cargo-machete` 0.10.1 and Helm 4.3.2 from `mise.toml`; runs `fmt-check`, `machete`, `deny`, `chart-lint`, `chart-test`, `lint-test` |
| CI | `ci.yml` | `pull_request` to `main`, `push` to `main`, manual | Runs the gates, checks that a change under `charts/` bumps the chart version, then builds the production `Dockerfile` **without publishing** and uploads the image as a workflow artifact |
| Release | `release.yml` | `push` to `main`, `v*` tags, manual | Reads the version from `Cargo.toml`, runs the gates, waits for approval of the `release` environment and pushes the image to GHCR (skipping versions that are already published), creates a GitHub Release and publishes the Helm chart (see below) |

All runners are GitHub-hosted `ubuntu-26.04` (`x64`). Currency of every
third-party action is a major-version pin, for example `actions/checkout@v7`.

## The gates

Identical to the quality gates in `AGENTS.md`, executed through `mise`:

| Gate | CI step | Local equivalent |
| --- | --- | --- |
| `rustfmt` | `mise run fmt-check` | `mise run fmt-check` |
| unused dependencies | `mise run machete` | `mise run machete` |
| advisories, licenses, bans, sources | `mise run deny` | `mise run deny` |
| `clippy` with warnings denied and the test suite | `mise run lint-test` | `mise run lint-test` |

`mise run gates` runs all of them in order. `lint-test` covers the clippy and
the test gate in a single compilation pass: `cargo clippy` only checks (rmeta),
so a following `cargo test` would rebuild every dependency for codegen, while
using `clippy-driver` as the workspace rustc wrapper lints the crate as it is
built for the tests. `mise run lint` and `mise run test` still run either gate on
its own. Every pull request against `main` must pass the `mise quality gates`
check, and the pull request itself never publishes anything: it only proves that
the image still builds.

## Pull requests

1. Push a branch and open a pull request against `main`.
2. `Quality gates` and `Build image (no publish)` run on every update. The gates
   are the required status check; the image build starts only after they pass.
3. The built image is available for seven days as the `vestibule-image-sha-<sha>`
   workflow artifact and can be inspected locally:
   ```bash
   gh run download --name vestibule-image-sha-<sha>
   docker load --input vestibule-image.tar
   docker run --rm vestibule:<version> --help
   ```
   The tarball carries two tags: `vestibule:<version>` from `Cargo.toml` and
   `vestibule:sha-<short sha>` for the commit it was built from.

Nothing reaches `ghcr.io` from a pull request.

## Vulnerability scan gate

Every image the pipeline builds — the unpublished CI build and the one about
to be pushed to GHCR — is scanned with [Trivy](https://trivy.dev)
(`aquasecurity/trivy-action@v0.36.0`) before the workflow finishes.

- **What is scanned:** the local docker tarball the workflow just built
  (`vestibule-image.tar`), via `trivy image --input` — no registry pull. The
  report, gate and report artifact live in the shared composite action
  ([.github/actions/trivy-scan](../.github/actions/trivy-scan/)) used by CI
  and Release alike. On the release path the published image *is* the
  scanned one: the tarball is built once with the exact publish tags and
  OCI labels, and the push step only loads that tarball and pushes its
  tags — there is no second build that could produce different layers.
- **Digest guarantee:** before publishing, the push step pushes the loaded
  image to a disposable local registry and records the manifest digest the
  tarball yields, then pushes the same tags to GHCR and requires the
  manifest digests to match. A mismatch fails the job, so the registry
  cannot serve an image that differs from the scanned one.
- **Failing policy:** the gate fails the job on `CRITICAL` or `HIGH`
  vulnerabilities (`vuln-type: os,library`) that have a fixed version
  available (`ignore-unfixed`). It is a hard gate (`exit-code: 1`), not
  advisory: a red scan blocks the merge-time image artifact from being
  called green and blocks the push to GHCR and the digest check that
  follows it.
- **Report artifact:** the full JSON report is uploaded as
  `trivy-report-sha-<sha>` (seven-day retention, uploaded even when the gate
  fails) alongside the human-readable table in the job log.
- **Database cache:** the Trivy vulnerability DB is cached by the action
  (daily cache key), so repeated runs skip the download.

### Triaging a finding

1. **Fix** — bump the dependency or base image so the fixed version lands in
   the image; this is the default answer.
2. **Pin** — constrain the version in `Cargo.toml`/`Dockerfile` until the fix
   is available.
3. **Waive** — only as a last resort: add a commented entry to a checked-in
   `.trivyignore` at the repo root (CVE id plus the reason and a review date).
   There is no blanket severity downgrade or ignore-unfixed-everything
   switch in the workflows.

## Releasing

The published artifact is the container image `ghcr.io/airdry/vestibule`, tagged
with the version from `Cargo.toml`. No separate binary archive is shipped and no
git tag is required to publish.

1. Bump `version` in `Cargo.toml` (refresh `Cargo.lock` with `cargo build
   --locked`) and merge the change into `main`.
2. The merge triggers `Release`. `Quality gates` must pass and `Read the crate
   version` reads the version from the merged `Cargo.toml`; when the run was
   started by a `v*` tag, the tag itself must match (`v1.0.0` ← `version =
   "1.0.0"`), so image tags cannot drift from the manifest.
3. `Publish image to GHCR` waits for the `release` environment approval. Merging
   is not enough: a reviewer must approve the deployment before anything is
   pushed.
4. After approval the scanned tarball is loaded and its tags pushed to
   `ghcr.io/airdry/vestibule` (with the digest check above verifying that
   the registry serves exactly the scanned image), the same image is
   attached as a `docker load`-able tarball to a generated GitHub Release,
   and the run summary lists the published tags with their verified
   digests.

**A version is published once.** Every merge to `main` runs the workflow, so the
`X.Y.Z` tag is checked against the registry first: when it already exists the
push is skipped with a notice, because an immutable release tag must not move to
a later commit. To republish deliberately, run `workflow_dispatch` with
`force: true` and the ref to publish.

The workflow can also be started for a specific tag or branch with
`workflow_dispatch` (input: `tag`, for example `v1.0.0`); it goes through the
same gates, version check and approval.

### Image tags

There is no `latest` tag. Every release is addressable explicitly: by its
version, by a moving minor or major tag, or by its commit. A consumer therefore
pins the line it depends on instead of silently following whatever was published
last.

For `version = "1.0.0"` the published tags are:

| Tag | Meaning |
| --- | --- |
| `1.0.0` | immutable release |
| `1.0` | tip of the minor line |
| `1` | tip of the major line |
| `sha-<short>` | the exact commit |

A pre-1.0 release is deliberately narrower. For `version = "0.11.0"` only these
are published:

| Tag | Meaning |
| --- | --- |
| `0.11.0` | immutable release |
| `0.11` | tip of the minor line |
| `sha-<short>` | the exact commit |

A 0.x line makes no stability promise, so it gets no major tag either: `0` would
suggest a moving major line that does not exist yet. Major tags start at `1`.

The image carries the standard OCI labels (`source`, `revision`, `version`,
`created`, `licenses`), so `org.opencontainers.image.revision` identifies the
commit no matter which tag was pulled.

### Helm chart

The `Publish Helm chart` job runs after the image: when the published
version is not yet the chart's `appVersion`, it sets `appVersion` to the
image version, bumps the chart's minor `version` (the default image
changed), commits both to `main` and publishes the chart. A chart-only
change bumps `version` by hand in its pull request — CI rejects a change
under `charts/` without one — and is published by the next push to
`main`. Chart versions are immutable like image tags: an already-published
version is never overwritten.

The chart is published in two forms:

- as an OCI artifact on GHCR, `oci://ghcr.io/airdry/charts/vestibule`
  (public, no login required to pull):

  ```bash
  helm show values oci://ghcr.io/airdry/charts/vestibule --version 0.1.0
  helm upgrade --install vestibule oci://ghcr.io/airdry/charts/vestibule --version 0.1.0
  ```

- as a `.tgz` attached to the GitHub Release of the image version it
  deploys.

### Pulling the image

```bash
docker pull ghcr.io/airdry/vestibule:1.0.0
```

The package is public: pulling requires no registry login. Only the initial
publish of a brand-new package may show it as private until its visibility is
switched to public once in the repository's *Packages* settings.

## One-time repository setup

These settings live in the GitHub UI, not in the repository, and are required
for the pipeline above:

- **Environment `release`** (*Settings → Environments*) with required reviewers —
  this is the approval gate in front of every publish. GitHub creates the
  environment on first use, but without reviewers the publish job runs
  immediately, so the reviewers are what actually gate the push.
- **Package visibility** (*Packages → vestibule → settings*) set to public, so the
  image can be pulled anonymously. The push itself does not depend on it: the
  image is in the registry either way, only anonymous pulls are affected.
- **Workflow permissions** (*Settings → Actions → General*) allowing GitHub
  Actions to create and approve pull requests is **not** required; the workflows
  rely only on the built-in `GITHUB_TOKEN` with `contents: read` by default and
  escalate to `contents: write` / `packages: write` solely in the publishing job.
- **Branch protection for `main`** requiring the `mise quality gates` check, so a
  pull request cannot merge while the gates are red.

## Scope

The initial release targets `linux/amd64`, matching the `Dockerfile`, which
cross-compiles `x86_64-unknown-linux-musl`. Multi-architecture images
(`linux/arm64`) are a follow-up.
