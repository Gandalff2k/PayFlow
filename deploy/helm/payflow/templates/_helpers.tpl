{{/* The service's entry merged over the defaults. Call with (dict "root" $ "name" $name "svc" $svc). */}}
{{- define "payflow.svc" -}}
{{- $d := deepCopy .root.Values.defaults -}}
{{- toYaml (mustMergeOverwrite $d .svc) -}}
{{- end -}}

{{- define "payflow.labels" -}}
app.kubernetes.io/name: {{ .name }}
app.kubernetes.io/part-of: payflow
{{- end -}}

{{/* The container: image, env, Secrets. Shared by the Deployment and the migration Job. */}}
{{- define "payflow.container" -}}
image: {{ .root.Values.image.registry }}/{{ .root.Values.image.namePrefix }}{{ .name }}:{{ index .root.Values.image.tags .name | default .root.Values.image.tag }}
imagePullPolicy: {{ .root.Values.image.pullPolicy }}
env:
  {{- with .svc.database }}
  # Declared first: DATABASE_URL refers to them.
  - name: DB_USER
    valueFrom: {secretKeyRef: {name: pg-role-{{ . }}, key: username}}
  - name: DB_PASSWORD
    valueFrom: {secretKeyRef: {name: pg-role-{{ . }}, key: password}}
  # pool_max_conns is pgxpool's; migrations go through database/sql, which would send it to
  # Postgres as a setting.
  # connect_timeout: in a failover, a dial can go to the deleted primary's address, where the
  # SYN is dropped and retried to the same address until the kernel gives up after about two
  # minutes; the pool waits on that dial, and readiness with it.
  - name: DATABASE_URL
    {{- $host := ternary $.root.Values.pooler.host $.root.Values.platform.postgres (and $.root.Values.pooler.enabled (not $.migrate)) }}
    value: postgres://$(DB_USER):$(DB_PASSWORD)@{{ $host }}/{{ . }}?sslmode=require&connect_timeout=3{{ if and $.svc.dbPoolInURL (not $.migrate) }}&pool_max_conns={{ $.svc.dbPool }}{{ end }}
  {{- end }}
  {{- if .svc.kafka }}
  - name: KAFKA_BROKERS
    value: {{ .root.Values.platform.kafka }}
  {{- end }}
  {{- if .svc.redis }}
  - name: REDIS_URL
    value: redis://{{ .root.Values.platform.redis }}/0
  {{- end }}
  {{- with .root.Values.tracing.endpoint }}
  - name: OTEL_EXPORTER_OTLP_ENDPOINT
    value: {{ . }}
  {{- end }}
  {{- range $k, $v := .svc.env }}
  - name: {{ $k }}
    value: {{ $v | quote }}
  {{- end }}
{{- with .svc.secrets }}
envFrom:
  {{- range . }}
  - secretRef: {name: {{ . }}}
  {{- end }}
{{- end }}
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities: {drop: [ALL]}
volumeMounts:
  - {name: tmp, mountPath: /tmp}
{{- end -}}

{{- define "payflow.podSecurity" -}}
automountServiceAccountToken: false
{{- with .root.Values.image.pullSecrets }}
imagePullSecrets:
  {{- range . }}
  - name: {{ . }}
  {{- end }}
{{- end }}
securityContext:
  runAsNonRoot: true
  # distroless's nonroot user, named in the image, so the kubelet cannot check it by name.
  runAsUser: 65532
  runAsGroup: 65532
  seccompProfile: {type: RuntimeDefault}
volumes:
  - {name: tmp, emptyDir: {}}
{{- end -}}

{{- define "payflow.scalingBehavior" -}}
scaleUp:
  stabilizationWindowSeconds: 0
  policies: [{type: Percent, value: 100, periodSeconds: 30}]
scaleDown:
  stabilizationWindowSeconds: {{ .Values.autoscaling.scaleDownWindowSeconds }}
  policies: [{type: Pods, value: 1, periodSeconds: 60}]
{{- end -}}
