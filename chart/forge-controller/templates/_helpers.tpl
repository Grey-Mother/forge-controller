{{- define "forge-controller.name" -}}
{{- .Values.nameOverride | default .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
The name of every resource of the release. The release name alone when it already contains the
chart name, so a release called "forge-controller" is not named "forge-controller-forge-controller".
*/}}
{{- define "forge-controller.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := include "forge-controller.name" . }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "forge-controller.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}

{{- define "forge-controller.labels" -}}
{{ include "forge-controller.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* The labels the Deployment and the Service select pods by. They must not change between upgrades. */}}
{{- define "forge-controller.selectorLabels" -}}
app.kubernetes.io/name: {{ include "forge-controller.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "forge-controller.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- .Values.serviceAccount.name | default (include "forge-controller.fullname" .) }}
{{- else }}
{{- required "serviceAccount.name is required when serviceAccount.create is false" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
The Kafka brokers as the comma-separated list the controller reads: the chart's own value, or
the umbrella chart's global one. Each may be a list or an already comma-separated string.
*/}}
{{- define "forge-controller.kafkaBrokers" -}}
{{- $brokers := .Values.kafka.brokers | default (dig "kafka" "brokers" "" (.Values.global | default dict)) }}
{{- if not $brokers }}
{{- fail "kafka.brokers is required: the addresses (host:port) of your Kafka brokers. Kafka is a prerequisite; this chart does not install it" }}
{{- end }}
{{- if kindIs "string" $brokers }}
{{- $brokers }}
{{- else }}
{{- join "," $brokers }}
{{- end }}
{{- end }}

{{/*
"true" when the controller polls the forge API instead of reading Kafka, else empty. Any other
value fails here: it would otherwise run with Kafka unnoticed.
*/}}
{{- define "forge-controller.polls" -}}
{{- if eq .Values.runner.queue "poll" }}
{{- true }}
{{- else if ne .Values.runner.queue "kafka" }}
{{- fail "runner.queue must be kafka or poll" }}
{{- end }}
{{- end }}

{{/*
Kubernetes must not kill the pod before the controller's own shutdown is over: the delay, then
the wait for open requests, plus 10 seconds to close its clients.
*/}}
{{- define "forge-controller.terminationGracePeriodSeconds" -}}
{{- $shutdownMs := add (int64 .Values.shutdown.delayMs) (int64 .Values.shutdown.timeoutMs) }}
{{- add (div (add $shutdownMs 999) 1000) 10 }}
{{- end }}
