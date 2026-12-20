{{/* Chart name. */}}
{{- define "kassette.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Fully qualified app name. */}}
{{- define "kassette.fullname" -}}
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

{{- define "kassette.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kassette.labels" -}}
helm.sh/chart: {{ include "kassette.chart" . }}
{{ include "kassette.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "kassette.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kassette.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "kassette.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "kassette.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* Secret holding KASSETTE_SECRET_KEY etc. */}}
{{- define "kassette.authSecretName" -}}
{{- default (printf "%s-auth" (include "kassette.fullname" .)) .Values.auth.existingSecret }}
{{- end }}

{{/* Secret holding the Litestream S3 keys ("" = none, use the pod identity). */}}
{{- define "kassette.litestreamSecretName" -}}
{{- if .Values.litestream.replica.existingSecret }}
{{- .Values.litestream.replica.existingSecret }}
{{- else if .Values.litestream.replica.accessKeyId }}
{{- printf "%s-litestream" (include "kassette.fullname" .) }}
{{- end }}
{{- end }}

{{/* "true" when the Litestream sidecar runs as a native sidecar. */}}
{{- define "kassette.nativeSidecar" -}}
{{- $v := toString .Values.litestream.nativeSidecar }}
{{- if eq $v "auto" }}
{{- semverCompare ">=1.29-0" .Capabilities.KubeVersion.Version }}
{{- else }}
{{- eq $v "true" }}
{{- end }}
{{- end }}

{{/* PVC name: the existing claim or the StatefulSet template's. */}}
{{- define "kassette.dataVolumeName" -}}
data
{{- end }}

{{/* Guards. */}}
{{- define "kassette.validate" -}}
{{- if ne (int .Values.replicaCount) 1 }}
{{- fail "replicaCount must be 1: Kassette stores everything in one SQLite file (single writer). Scale up with resources instead." }}
{{- end }}
{{- if and (not .Values.auth.existingSecret) (not .Values.auth.secretKey) }}
{{- fail "set auth.secretKey (openssl rand -base64 32) or auth.existingSecret" }}
{{- end }}
{{- if and .Values.litestream.enabled (not .Values.litestream.replica.url) }}
{{- fail "litestream.enabled needs litestream.replica.url (e.g. s3://bucket/kassette.db)" }}
{{- end }}
{{- if and .Values.litestream.replica.accessKeyId (not .Values.litestream.replica.secretAccessKey) }}
{{- fail "litestream.replica.accessKeyId is set but secretAccessKey is empty" }}
{{- end }}
{{- if contains "Many" .Values.persistence.accessMode }}
{{- fail "persistence.accessMode must be ReadWriteOnce (or ReadWriteOncePod): shared file systems are not supported" }}
{{- end }}
{{- end }}

{{/* Litestream credentials (args: secret). */}}
{{- define "kassette.litestreamEnv" -}}
{{- if .secret }}
envFrom:
  - secretRef:
      name: {{ .secret }}
{{- end }}
{{- end }}

{{/* Litestream replicate container (args: ctx, secret), after its name. */}}
{{- define "kassette.litestreamSidecar" -}}
{{- $v := .ctx.Values -}}
image: "{{ $v.litestream.image.repository }}:{{ $v.litestream.image.tag }}"
imagePullPolicy: {{ $v.litestream.image.pullPolicy }}
args: ["replicate", "-config", "/etc/litestream.yml"]
{{- include "kassette.litestreamEnv" (dict "secret" .secret) }}
ports:
  - { name: ls-metrics, containerPort: 9090, protocol: TCP }
securityContext:
  {{- toYaml $v.securityContext | nindent 2 }}
resources:
  {{- toYaml $v.litestream.resources | nindent 2 }}
volumeMounts:
  - { name: data, mountPath: /data }
  - { name: litestream-config, mountPath: /etc/litestream.yml, subPath: litestream.yml }
  - { name: tmp, mountPath: /tmp }
{{- end }}
