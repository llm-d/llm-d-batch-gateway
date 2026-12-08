{{/*
Expand the name of the chart.
*/}}
{{- define "batch-gateway.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "batch-gateway.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "batch-gateway.labels" -}}
helm.sh/chart: {{ include "batch-gateway.chart" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/* ========== File Storage Helpers ========== */}}

{{/*
Volume for shared file storage.
- "fs": mounts a PersistentVolumeClaim; global.fileClient.fs.pvcName must be set.
- "s3", "gcs", "mock": no volume needed.
*/}}
{{- define "batch-gateway.filesStorage.volume" -}}
{{- if eq .Values.global.fileClient.type "fs" }}
{{- if not .Values.global.fileClient.fs.pvcName }}
{{- fail "global.fileClient.fs.pvcName must be set when global.fileClient.type is \"fs\"" }}
{{- end }}
- name: files-storage
  persistentVolumeClaim:
    claimName: {{ .Values.global.fileClient.fs.pvcName }}
{{- end }}
{{- end }}

{{/*
VolumeMount for shared file storage. Only rendered when type is "fs".
*/}}
{{- define "batch-gateway.filesStorage.volumeMount" -}}
{{- if eq .Values.global.fileClient.type "fs" }}
- name: files-storage
  mountPath: {{ .Values.global.fileClient.fs.basePath }}
{{- end }}
{{- end }}

{{/* ========== TLS Validation Helper ========== */}}

{{/*
Validate TLS configuration for a component.
Ensures exactly one TLS mode is active: secretName or certManager.
Usage: {{ include "batch-gateway.validateTLS" (dict "tls" .Values.apiserver.tls "component" "apiserver") }}
*/}}
{{- define "batch-gateway.validateTLS" -}}
{{- if .tls.enabled -}}
  {{- if and .tls.secretName .tls.certManager.enabled -}}
    {{- fail (printf "%s.tls: secretName and certManager are mutually exclusive — set only one" .component) -}}
  {{- end -}}
  {{- if not (or .tls.secretName .tls.certManager.enabled) -}}
    {{- fail (printf "%s.tls: enabled but neither secretName nor certManager is configured" .component) -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{/* ========== API Server Helpers ========== */}}

{{/*
API Server fullname
*/}}
{{- define "batch-gateway.apiserver.fullname" -}}
{{- if .Values.apiserver.fullnameOverride }}
{{- .Values.apiserver.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.apiserver.nameOverride }}
{{- if contains $name .Release.Name }}
{{- printf "%s-apiserver" .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s-apiserver" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
API Server labels
*/}}
{{- define "batch-gateway.apiserver.labels" -}}
{{ include "batch-gateway.labels" . }}
app.kubernetes.io/name: {{ include "batch-gateway.name" . }}-apiserver
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: apiserver
{{- end }}

{{/*
API Server selector labels
*/}}
{{- define "batch-gateway.apiserver.selectorLabels" -}}
app.kubernetes.io/name: {{ include "batch-gateway.name" . }}-apiserver
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: apiserver
{{- end }}

{{/*
API Server service account name
*/}}
{{- define "batch-gateway.apiserver.serviceAccountName" -}}
{{- if .Values.apiserver.serviceAccount.create }}
{{- default (include "batch-gateway.apiserver.fullname" .) .Values.apiserver.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.apiserver.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
API Server image string
*/}}
{{- define "batch-gateway.apiserver.image" -}}
{{- if .Values.apiserver.image.digest -}}
{{- printf "%s@%s" .Values.apiserver.image.repository .Values.apiserver.image.digest }}
{{- else -}}
{{- $tag := .Values.apiserver.image.tag | default .Chart.AppVersion -}}
{{- printf "%s:%s" .Values.apiserver.image.repository $tag }}
{{- end -}}
{{- end }}

{{/* ========== Processor Helpers ========== */}}

{{/*
Processor fullname
*/}}
{{- define "batch-gateway.processor.fullname" -}}
{{- if .Values.processor.fullnameOverride }}
{{- .Values.processor.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.processor.nameOverride }}
{{- if contains $name .Release.Name }}
{{- printf "%s-processor" .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s-processor" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Processor labels
*/}}
{{- define "batch-gateway.processor.labels" -}}
{{ include "batch-gateway.labels" . }}
app.kubernetes.io/name: {{ include "batch-gateway.name" . }}-processor
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: processor
{{- end }}

{{/*
Processor selector labels
*/}}
{{- define "batch-gateway.processor.selectorLabels" -}}
app.kubernetes.io/name: {{ include "batch-gateway.name" . }}-processor
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: processor
{{- end }}

{{/*
Processor selector labels as a flat comma-separated string for label selectors.
*/}}
{{- define "batch-gateway.processor.selectorLabelsFlat" -}}
app.kubernetes.io/name={{ include "batch-gateway.name" . }}-processor,app.kubernetes.io/instance={{ .Release.Name }},app.kubernetes.io/component=processor
{{- end }}

{{/*
Processor service account name
*/}}
{{- define "batch-gateway.processor.serviceAccountName" -}}
{{- if .Values.processor.serviceAccount.create }}
{{- default (include "batch-gateway.processor.fullname" .) .Values.processor.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.processor.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Processor image string
*/}}
{{- define "batch-gateway.processor.image" -}}
{{- if .Values.processor.image.digest -}}
{{- printf "%s@%s" .Values.processor.image.repository .Values.processor.image.digest }}
{{- else -}}
{{- $tag := .Values.processor.image.tag | default .Chart.AppVersion -}}
{{- printf "%s:%s" .Values.processor.image.repository $tag }}
{{- end -}}
{{- end }}

{{/* ========== Garbage Collector Helpers ========== */}}

{{/*
GC fullname
*/}}
{{- define "batch-gateway.gc.fullname" -}}
{{- if contains .Chart.Name .Release.Name }}
{{- printf "%s-gc" .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s-gc" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{/*
GC labels
*/}}
{{- define "batch-gateway.gc.labels" -}}
{{ include "batch-gateway.labels" . }}
app.kubernetes.io/name: {{ include "batch-gateway.name" . }}-gc
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: gc
{{- end }}

{{/*
GC selector labels
*/}}
{{- define "batch-gateway.gc.selectorLabels" -}}
app.kubernetes.io/name: {{ include "batch-gateway.name" . }}-gc
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: gc
{{- end }}

{{/*
GC service account name
*/}}
{{- define "batch-gateway.gc.serviceAccountName" -}}
{{- if .Values.gc.serviceAccount.create }}
{{- default (include "batch-gateway.gc.fullname" .) .Values.gc.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.gc.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
GC image string
*/}}
{{- define "batch-gateway.gc.image" -}}
{{- if .Values.gc.image.digest -}}
{{- printf "%s@%s" .Values.gc.image.repository .Values.gc.image.digest }}
{{- else -}}
{{- $tag := .Values.gc.image.tag | default .Chart.AppVersion -}}
{{- printf "%s:%s" .Values.gc.image.repository $tag }}
{{- end -}}
{{- end }}

{{/*
Update strategy of a Deployment or StatefulSet: .strategy from the values
merged over .default, so a release whose values predate the key or set only
part of it (helm upgrade --reuse-values) still gets a complete strategy.
rollingUpdate is rendered only for RollingUpdate, because the API rejects it
with any other type.
*/}}
{{- define "batch-gateway.updateStrategy" -}}
{{- $strategy := mergeOverwrite (deepCopy .default) (.strategy | default dict) -}}
type: {{ $strategy.type }}
{{- if eq $strategy.type "RollingUpdate" }}
{{- with $strategy.rollingUpdate }}
rollingUpdate:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Seconds in a Go duration string such as "30s", "1m30s" or "500ms", rounded up.
Accepts what time.ParseDuration accepts for a duration written with units and
no "-" sign; a bare number fails. Each part is cut to whole nanoseconds, as
ParseDuration does, and computed exactly in integers: the fraction digit by
digit from the last one, n = (digit * unit + n) / 10. That is the result of
ParseDuration for fractions of up to 13 digits. ParseDuration computes the
fraction in float64, so with 14 or more digits after the point it can be one
nanosecond off the written value ("0.00000040000000m" is read as 23999 ns,
"0.0000004m" as 24000 ns), and off this result. A value too large for
ParseDuration is not detected here; the processor rejects it.
*/}}
{{- define "batch-gateway.durationSeconds" -}}
{{- $d := toString . -}}
{{- $number := "([0-9]+(\\.[0-9]*)?|\\.[0-9]+)" -}}
{{- $unitNames := "(ns|us|µs|μs|ms|s|m|h)" -}}
{{- if not (regexMatch (printf "^\\+?(%s%s)+$" $number $unitNames) $d) -}}
{{- fail (printf "%q is not a duration such as \"30s\" or \"2m\"" $d) -}}
{{- end -}}
{{- $unit := dict "ns" 1 "us" 1000 "µs" 1000 "μs" 1000 "ms" 1000000 "s" 1000000000 "m" 60000000000 "h" 3600000000000 -}}
{{- $total := 0 -}}
{{- range regexFindAll (printf "%s%s" $number $unitNames) $d -1 -}}
{{- $n := regexFind (printf "^%s" $number) . -}}
{{- $perUnit := get $unit (trimPrefix $n .) -}}
{{- $whole := regexFind "^[0-9]+" $n | default "0" | atoi -}}
{{- $fraction := 0 -}}
{{- range regexFind "\\.[0-9]+" $n | trimPrefix "." | splitList "" | reverse -}}
{{- $fraction = div (add (mul (atoi .) $perUnit) $fraction) 10 -}}
{{- end -}}
{{- $total = add $total (mul $whole $perUnit) $fraction -}}
{{- end -}}
{{- add (div $total 1000000000) (ternary 1 0 (gt (mod $total 1000000000) 0)) -}}
{{- end -}}
