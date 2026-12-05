{{/*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
*/}}

{{- define "kvrocks.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Truncated to 52 characters: StatefulSet pods get a controller-revision-hash label
built from the name, and Services append suffixes such as "-headless".
*/}}
{{- define "kvrocks.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 52 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "kvrocks.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "kvrocks.labels" -}}
helm.sh/chart: {{ include "kvrocks.chart" . }}
{{ include "kvrocks.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "kvrocks.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kvrocks.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "kvrocks.image" -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) }}
{{- end }}

{{- define "kvrocks.headlessServiceName" -}}
{{- printf "%s-headless" (include "kvrocks.fullname" .) }}
{{- end }}

{{- define "kvrocks.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "kvrocks.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "kvrocks.secretName" -}}
{{- default (include "kvrocks.fullname" .) .Values.auth.existingSecret }}
{{- end }}

{{- define "kvrocks.secretPasswordKey" -}}
{{- if .Values.auth.existingSecret }}
{{- .Values.auth.existingSecretPasswordKey }}
{{- else -}}
password
{{- end }}
{{- end }}

{{/*
Number of pods in the StatefulSet: one master plus the configured replicas.
*/}}
{{- define "kvrocks.podCount" -}}
{{- if .Values.replication.enabled }}
{{- add 1 (int .Values.replication.replicas) }}
{{- else -}}
1
{{- end }}
{{- end }}

{{/*
Stable DNS name of the master pod (ordinal 0).
*/}}
{{- define "kvrocks.masterHost" -}}
{{- printf "%s-0.%s.%s.svc" (include "kvrocks.fullname" .) (include "kvrocks.headlessServiceName" .) .Release.Namespace }}
{{- end }}

{{/*
Render a kvrocks.conf value: booleans become yes/no, everything else is printed as is.
*/}}
{{- define "kvrocks.configValue" -}}
{{- if or (kindIs "map" .) (kindIs "slice" .) }}
{{- fail (printf "config values must be scalars, got %v. Escape dots in keys passed with --set, e.g. config.rocksdb\\.block_cache_size" .) }}
{{- else if kindIs "bool" . }}
{{- ternary "yes" "no" . }}
{{- else if and (kindIs "float64" .) (eq (float64 (int64 .)) .) }}
{{- int64 . }}
{{- else }}
{{- . }}
{{- end }}
{{- end }}

{{/*
Environment variable with the password, shared by all containers that talk to Kvrocks.
*/}}
{{- define "kvrocks.passwordEnv" -}}
{{- if .Values.auth.enabled -}}
- name: KVROCKS_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ include "kvrocks.secretName" . }}
      key: {{ include "kvrocks.secretPasswordKey" . }}
{{- end }}
{{- end }}
