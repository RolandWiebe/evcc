{{ define "knx-connection" -}}
mode: {{ .knxtransport }}
{{- if .host }}
host: {{ .host }}
{{- end }}
port: {{ .port }}
multicast: {{ .knxgroup }}
{{- if .interface }}
interface: {{ .interface }}
{{- end }}
timeout: {{ .knxtimeout }}
{{- end }}
