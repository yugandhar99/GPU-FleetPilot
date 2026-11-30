{{- define "fleetpilot.name" -}}
{{- printf "%s-fleetpilot" .Release.Name | trunc 54 | trimSuffix "-" -}}
{{- end -}}
{{- define "fleetpilot.selector" -}}
app.kubernetes.io/name: fleetpilot
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}
{{- define "fleetpilot.validate" -}}
{{- if ne (int .Values.replicaCount) 1 -}}
{{- fail "SQLite requires exactly one FleetPilot replica" -}}
{{- end -}}
{{- if eq .Release.Namespace "fleetpilot-lab" -}}
{{- fail "Install the control plane in a separate namespace from the Stage 4 workload lab" -}}
{{- end -}}
{{- if and .Values.lab.enabled (not (regexMatch "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$" .Values.lab.namespaceUID)) -}}
{{- fail "lab.enabled requires the exact dedicated workload namespace UID" -}}
{{- end -}}
{{- if and .Values.lab.enabled .Values.networkPolicy.enabled (not .Values.networkPolicy.kubeApiCidrs) -}}
{{- fail "configure the dedicated API CIDRs for lab egress" -}}
{{- end -}}
{{- if and (ne .Values.image.pullPolicy "Never") (not .Values.image.digest) -}}
{{- fail "registry image delivery requires a sha256 digest" -}}
{{- end -}}
{{- end -}}
