{{- define "turnpike.name" -}}
{{- if contains .Chart.Name .Release.Name }}{{ .Release.Name | trunc 50 | trimSuffix "-" }}{{ else }}{{ printf "%s-%s" .Release.Name .Chart.Name | trunc 50 | trimSuffix "-" }}{{ end }}
{{- end }}

{{- define "turnpike.selector" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "turnpike.labels" -}}
{{ include "turnpike.selector" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end }}

{{- define "turnpike.secretName" -}}
{{- if .Values.secrets.external.enabled }}{{ include "turnpike.name" . }}
{{- else }}{{ required "secrets.existingSecret is required unless secrets.external is enabled" .Values.secrets.existingSecret }}
{{- end }}
{{- end }}

{{/*
A pod must live longer than the longest request it can hold: the lame-duck time, then the whole
routing and streaming time, then a margin to settle. Deriving it here means that raising
stream_max_s cannot silently start cutting streams on every rollout.
*/}}
{{- define "turnpike.gracePeriod" -}}
{{- $route := .Values.config.route_timeout_s | default 60 | ceil | int }}
{{- $stream := .Values.config.stream_max_s | default 300 | ceil | int }}
{{- add .Values.lameDuckSeconds $route $stream 10 }}
{{- end }}
