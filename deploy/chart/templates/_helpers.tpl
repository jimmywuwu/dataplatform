{{- define "dp.s3Endpoint" -}}
{{- if .Values.s3.enabled -}}
http://{{ .Release.Name }}-s3.{{ .Release.Namespace }}.svc.cluster.local:9000
{{- else -}}
{{ required "s3.externalEndpoint is required when s3.enabled is false" .Values.s3.externalEndpoint }}
{{- end -}}
{{- end -}}
