# vestibule Helm chart

Deploys [vestibule](https://github.com/airdry/vestibule), the HTTP
rate-limiting and buffering proxy in front of a self-hosted Sentry
installation. The chart references the released image from `ghcr.io` and
never builds it.

## Install

```bash
helm upgrade --install vestibule oci://ghcr.io/airdry/charts/vestibule --version 0.1.0 \
  --namespace vestibule --create-namespace \
  --set priorityClassName=ingestion-critical \
  --set config.data.upstream.url=http://sentry-nginx.sentry.svc.cluster.local:80
```

`priorityClassName` is required: the chart does not create a
`PriorityClass`, it runs the pods under one that already exists in the
cluster. Every other value has a default; see `values.yaml` for the full
reference.

To install from a source checkout instead of the registry:

```bash
helm upgrade --install vestibule ./charts/vestibule --set priorityClassName=...
```

## What it renders

| Resource | Purpose |
|---|---|
| `ConfigMap` | the complete runtime configuration (`config.data`) as `config.yaml` |
| `StatefulSet` (default) or `Deployment` | the proxy, chosen by `workload.kind` |
| `PersistentVolumeClaim` | the Ingestion Queue disk: one per StatefulSet pod (`volumeClaimTemplates`), or one shared PVC for a Deployment |
| `Service` | Data Plane (`data`, 8080) and Admin Plane (`admin`, 8081) ports; the routable entry point for ingress and SDK traffic |
| `Service` (headless, StatefulSet only) | `<fullname>-headless`, the StatefulSet's `serviceName` for per-pod DNS; carries no traffic |
| `ServiceMonitor` (optional) | Prometheus Operator scrape rule for `/metrics` |

The pod runs the distroless image as `nonroot` with a read-only root
filesystem, no capabilities, no privilege escalation and an emptyDir on
`/tmp`. It uses the namespace's default service account with
`automountServiceAccountToken: false`: the proxy never talks to the
Kubernetes API.

### StatefulSet or Deployment

`vestibule` has no clustering, so both kinds run correctly. The
difference is the queue disk:

- **StatefulSet** (default): each pod gets its own PVC with a stable
  identity, so buffered telemetry survives rescheduling. Scale by
  raising `replicas`; each pod has its own rate limiter and queue.
- **Deployment**: valid with one replica on a chart-created PVC
  (`persistence.enabled: true`), a pre-created PVC
  (`persistence.existingClaim`), a ReadWriteMany volume, or no
  persistence at all (`persistence.enabled: false`, an `emptyDir`
  queue that dies with the pod). The chart refuses to render a
  multi-replica Deployment on a ReadWriteOnce volume.

### Rollout

`strategy` controls the rollout: `RollingUpdate` with `maxSurge` /
`maxUnavailable` (Deployment) or `partition` / `maxUnavailable`
(StatefulSet, canary by ordinal), `OnDelete` (StatefulSet) or
`Recreate` (Deployment). The pod's `terminationGracePeriodSeconds`
defaults to 60 s so the final queue fsync is never cut short by
`SIGKILL` after the 30 s `shutdown_timeout`; set it to `null` to derive
it from the configured timeout plus 15 s instead. `minReadySeconds`
paces the roll (a new pod must stay ready that long before the next one
is created), and `topologySpreadConstraints` spreads replicas across
failure domains.

### Configuration changes

The ConfigMap is mounted as a directory, **never through `subPath`**: on
every update kubelet atomically swaps the `..data` symlink inside the
mount, which is the event vestibule's file watcher needs to hot-reload the
configuration. A `subPath` mount pins one file inode and is never updated
by kubelet, so the pod would keep serving the configuration it started with.

- `helm upgrade` with new `config.data` rolls the workload: the pod
  template carries a `checksum/config` annotation (the SHA-256 of the
  configuration), so startup-only keys (`server.*_addr`,
  `upstream.url`, `queue.dir`, `queue.max_bytes`, ...) take effect.
- Set `config.rolloutOnChange: false` to apply changes by hot reload
  only, without a restart. Hot-reloadable keys then apply within the
  kubelet sync period (1 minute by default) after the ConfigMap changes;
  startup-only keys need a manual restart.
- Editing the ConfigMap directly (`kubectl edit configmap`) is always
  hot-reloaded without a restart, within the same kubelet delay.

**Expected delay.** The kubelet propagates a ConfigMap change to the
mounted volume only on its sync period, so a reload lands **up to about a
minute and a half after the change** (measured on kind: 60–80 s from
`kubectl patch` to `config.reloads` incrementing; the watcher's own
debounce is 200 ms). Wait that long before concluding the watcher is
broken: `GET /status` → `config.reloads` is the signal, and the pod's
`startTime` must not change. The automated check is
`sample-apps/configmap-reload-verify.py`.

**After a direct edit, `helm upgrade` needs `--force-conflicts`.** `kubectl
patch`/`edit` makes the `kubectl-patch` field manager own
`data.config.yaml`, and Helm's server-side apply refuses to take it over
otherwise.

### Metrics

The pod carries `prometheus.io/scrape`, `prometheus.io/port` and
`prometheus.io/path` annotations for annotation-based scrapers. With
the Prometheus Operator, set `serviceMonitor.enabled: true` and
`serviceMonitor.labels` to the selector labels of your Prometheus
instance.

## Verifying

```bash
helm test vestibule --namespace vestibule   # /healthz and /readyz on the Admin Plane
kubectl --namespace vestibule port-forward svc/vestibule 8081:8081
curl -s localhost:8081/status
```

## Development

```bash
mise run chart-lint   # helm lint
mise run chart-test    # helm unittest (unit tests on the rendered templates)
```

The chart version in `Chart.yaml` is bumped on every chart change,
independently of the application version; `appVersion` follows the
published image tag and is updated by the release workflow.
