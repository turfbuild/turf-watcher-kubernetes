{{/* The chart's name. */}}
{{- define "turf-watcher.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
The release's full name: the release name alone when it already says what
this is (turf-watcher, or anything holding the chart's name), otherwise
<release>-<chart>.
*/}}
{{- define "turf-watcher.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := include "turf-watcher.name" . }}
{{- if or (contains $name .Release.Name) (hasPrefix .Release.Name $name) }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/* Cluster-scoped objects carry the namespace, so two releases cannot collide. */}}
{{- define "turf-watcher.clusterName" -}}
{{- printf "%s-%s" .Release.Namespace (include "turf-watcher.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "turf-watcher.selectorLabels" -}}
app.kubernetes.io/name: {{ include "turf-watcher.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "turf-watcher.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "turf-watcher.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "turf-watcher.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "turf-watcher.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- required "serviceAccount.name is required when serviceAccount.create is false" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* The token's subject, which the proxy admits. */}}
{{- define "turf-watcher.subject" -}}
{{- printf "system:serviceaccount:%s:%s" .Release.Namespace (include "turf-watcher.serviceAccountName" .) }}
{{- end }}

{{/* The token's audience: token.audience, or engine.url. */}}
{{- define "turf-watcher.audience" -}}
{{- default (required "engine.url is required" .Values.engine.url) .Values.token.audience }}
{{- end }}

{{- define "turf-watcher.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag }}
{{- if .Values.image.digest }}
{{- printf "%s:%s@%s" .Values.image.repository $tag .Values.image.digest }}
{{- else }}
{{- printf "%s:%s" .Values.image.repository $tag }}
{{- end }}
{{- end }}
