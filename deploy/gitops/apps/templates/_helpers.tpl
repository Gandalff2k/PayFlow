{{/* The head of an Application. Call with (dict "name" $ "wave" $). */}}
{{- define "apps.head" -}}
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: {{ .name }}
  namespace: argocd
  annotations:
    argocd.argoproj.io/sync-wave: {{ .wave | quote }}
{{- end -}}

{{/* Call with (dict "prune" bool "options" list). */}}
{{- define "apps.syncPolicy" -}}
syncPolicy:
  automated: {prune: {{ .prune }}, selfHeal: true}
  {{- with .options }}
  syncOptions: {{- toYaml . | nindent 4 }}
  {{- end }}
  # A failed sync is otherwise not tried again until git changes.
  retry:
    limit: 10
    backoff: {duration: 10s, factor: 2, maxDuration: 2m}
{{- end -}}
