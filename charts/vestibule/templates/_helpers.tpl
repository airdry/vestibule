{{/*
Expand the name of the chart.
*/}}
{{- define "vestibule.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Fully qualified app name: the release name when it already contains the
chart name, otherwise `<release>-<chart>`, truncated to 63 characters.
*/}}
{{- define "vestibule.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Selector labels: immutable once the workload exists.
*/}}
{{- define "vestibule.selectorLabels" -}}
app.kubernetes.io/name: {{ include "vestibule.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
The headless Service that gives a StatefulSet its per-pod DNS identity
(`<pod>.<service>.<namespace>.svc.cluster.local`). Separate from the
client-facing Service, which keeps a routable ClusterIP for ingress and
SDK traffic.
*/}}
{{- define "vestibule.headlessServiceName" -}}
{{- printf "%s-headless" (include "vestibule.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels on every chart-managed resource.
*/}}
{{- define "vestibule.labels" -}}
helm.sh/chart: {{ include "vestibule.chart" . }}
{{ include "vestibule.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Chart label value: `<name>-<version>` unless the name is already in the version.
*/}}
{{- define "vestibule.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
The workload kind: `StatefulSet` (default) or `Deployment`.
*/}}
{{- define "vestibule.workloadKind" -}}
{{- $kind := .Values.workload.kind -}}
{{- if not (has $kind (list "StatefulSet" "Deployment")) -}}
{{- fail (printf "workload.kind must be one of [StatefulSet, Deployment], got %q" $kind) -}}
{{- end }}
{{- $kind -}}
{{- end }}

{{/*
The rollout strategy type, validated against the workload kind: a
StatefulSet rolls with `RollingUpdate` or waits for `OnDelete`, a
Deployment rolls with `RollingUpdate` or stops everything with `Recreate`.
*/}}
{{- define "vestibule.strategyType" -}}
{{- $type := .Values.strategy.type -}}
{{- if not (has $type (list "RollingUpdate" "OnDelete" "Recreate")) -}}
{{- fail (printf "strategy.type must be one of [RollingUpdate, OnDelete, Recreate], got %q" $type) -}}
{{- end }}
{{- $kind := include "vestibule.workloadKind" . -}}
{{- if and (eq $kind "StatefulSet") (eq $type "Recreate") -}}
{{- fail "strategy.type Recreate is only valid for a Deployment; a StatefulSet supports RollingUpdate or OnDelete" -}}
{{- end }}
{{- if and (eq $kind "Deployment") (eq $type "OnDelete") -}}
{{- fail "strategy.type OnDelete is only valid for a StatefulSet; a Deployment supports RollingUpdate or Recreate" -}}
{{- end }}
{{- $type -}}
{{- end }}

{{/*
The image reference: `<repository>:<tag>`, where an empty tag means the
chart's `appVersion`, so a chart release always deploys the image it was
cut for.
*/}}
{{- define "vestibule.image" -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) }}
{{- end }}

{{/*
The path of the mounted configuration file.
*/}}
{{- define "vestibule.configPath" -}}
{{- printf "%s/%s" .Values.config.mountPath .Values.config.fileName }}
{{- end }}

{{/*
The name of the ConfigMap holding the configuration: a pre-existing one or
the chart-managed `<fullname>`.
*/}}
{{- define "vestibule.configMapName" -}}
{{- .Values.config.existingConfigMap | default (include "vestibule.fullname" .) }}
{{- end }}

{{/*
A digest of the configuration document, carried as the `checksum/config`
pod annotation so any configuration change rolls the workload.
*/}}
{{- define "vestibule.configChecksum" -}}
{{- toYaml .Values.config.data | sha256sum }}
{{- end }}

{{/*
The pod's termination grace period in seconds. The orchestrator's grace
period must exceed `server.shutdown_timeout` (the SIGTERM drain deadline,
hot-reloadable) plus the final queue fsync, or SIGKILL can cut the final
sync short and lose acknowledged telemetry. Unless set explicitly, the
value is derived from the configured `shutdown_timeout` plus a fixed
margin, so it keeps tracking the timeout however it is changed.
*/}}
{{- define "vestibule.terminationGracePeriodSeconds" -}}
{{- if ne .Values.terminationGracePeriodSeconds nil -}}
{{- .Values.terminationGracePeriodSeconds -}}
{{- else -}}
{{- $timeout := .Values.config.data.server.shutdown_timeout | default 30 | toString -}}
{{- $seconds := float64 -1 -}}
{{- if regexMatch "^[0-9]+$" $timeout -}}
{{- $seconds = float64 $timeout -}}
{{- else if regexMatch "^[0-9]+(\\.[0-9]+)?(ms|s|m|h|d)$" $timeout -}}
{{- $unit := regexFind "[a-z]+$" $timeout -}}
{{- $amount := trimSuffix $unit $timeout | float64 -}}
{{- $seconds = mulf $amount (get (dict "ms" 0.001 "s" 1.0 "m" 60.0 "h" 3600.0 "d" 86400.0) $unit) -}}
{{- end -}}
{{- if lt $seconds (float64 0) -}}
{{- fail (printf "cannot parse config.server.shutdown_timeout %q: expected seconds or a value with a ms/s/m/h/d suffix" $timeout) -}}
{{- end }}
{{- int (ceil (addf $seconds (float64 .Values.shutdownGraceMarginSeconds))) -}}
{{- end -}}
{{- end }}

{{/*
The queue volume: a persistent claim (one per StatefulSet pod, or a single
one shared by a Deployment) or an ephemeral emptyDir.
*/}}
{{- define "vestibule.queueVolume" -}}
{{- if .Values.persistence.enabled -}}
persistentVolumeClaim:
  claimName: {{ .Values.persistence.existingClaim | default (include "vestibule.fullname" .) }}
{{- else if .Values.persistence.emptyDir.sizeLimit -}}
emptyDir:
  sizeLimit: {{ .Values.persistence.emptyDir.sizeLimit }}
{{- else -}}
emptyDir: {}
{{- end }}
{{- end }}
