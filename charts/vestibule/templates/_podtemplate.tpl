{{/*
The pod template shared by both workload kinds. Rendered inside
`spec.template` of the StatefulSet or Deployment.
*/}}
{{- define "vestibule.podTemplate" -}}
metadata:
  labels:
    {{- include "vestibule.selectorLabels" . | nindent 4 }}
    {{- with .Values.podLabels }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  annotations:
    {{- with .Values.podAnnotations }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
    # Prometheus scrape annotations target the Admin Plane `/metrics`.
    prometheus.io/scrape: "true"
    prometheus.io/port: {{ .Values.service.admin.port | quote }}
    prometheus.io/path: /metrics
    {{- if and .Values.config.rolloutOnChange (not .Values.config.existingConfigMap) }}
    # SHA-256 of the rendered ConfigMap: any configuration change rolls the
    # workload, so startup-only keys take effect. Disable
    # `config.rolloutOnChange` to apply changes by hot reload only.
    checksum/config: {{ include "vestibule.configChecksum" . }}
    {{- end }}
spec:
  {{- with .Values.imagePullSecrets }}
  imagePullSecrets:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  automountServiceAccountToken: false
  # The pod runs under an existing cluster PriorityClass (the chart does
  # not create one) so node-pressure eviction and preemption never silently
  # deprioritize the ingestion buffer.
  priorityClassName: {{ required "priorityClassName must be set: the name of an existing PriorityClass for the pods" .Values.priorityClassName }}
  {{- with .Values.podSecurityContext }}
  securityContext:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  # Must exceed `server.shutdown_timeout` (30s by default) plus the final
  # queue fsync: on SIGTERM the process drains in-flight ingestion and then
  # fsyncs the queue, and SIGKILL after this window would cut that final
  # sync short. Derived from the configured timeout unless set explicitly.
  terminationGracePeriodSeconds: {{ include "vestibule.terminationGracePeriodSeconds" . }}
  containers:
    - name: {{ .Chart.Name }}
      image: {{ include "vestibule.image" . }}
      imagePullPolicy: {{ .Values.image.pullPolicy }}
      args:
        - --config
        - {{ include "vestibule.configPath" . }}
      ports:
        - name: data
          containerPort: {{ .Values.service.data.port }}
          protocol: TCP
        - name: admin
          containerPort: {{ .Values.service.admin.port }}
          protocol: TCP
      {{- with .Values.livenessProbe }}
      livenessProbe:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.readinessProbe }}
      readinessProbe:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.resources }}
      resources:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.securityContext }}
      securityContext:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      volumeMounts:
        # The ConfigMap is mounted as a directory, never through `subPath`:
        # kubelet atomically swaps the `..data` symlink inside this directory
        # on every update, which is the event the parent-directory file
        # watcher needs to hot-reload the configuration. A `subPath` mount
        # pins one inode and is never updated by kubelet.
        - name: config
          mountPath: {{ .Values.config.mountPath }}
          readOnly: true
        - name: queue
          mountPath: {{ .Values.persistence.mountPath }}
        - name: tmp
          mountPath: /tmp
  volumes:
    - name: config
      configMap:
        name: {{ include "vestibule.configMapName" . }}
        defaultMode: 0444
    {{- if or (eq (include "vestibule.workloadKind" .) "Deployment") (not .Values.persistence.enabled) }}
    # A StatefulSet with persistence enabled gets this volume from its
    # `volumeClaimTemplates` instead (one PVC per pod, named `queue`).
    - name: queue
      {{- include "vestibule.queueVolume" . | nindent 6 }}
    {{- end }}
    - name: tmp
      emptyDir: {}
    {{- with .Values.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.tolerations }}
  tolerations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.affinity }}
  affinity:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.topologySpreadConstraints }}
  topologySpreadConstraints:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end }}
