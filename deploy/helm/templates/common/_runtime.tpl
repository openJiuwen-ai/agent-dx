{{/* Static process files rendered at Helm time; secrets and Pod UID come from container env. */}}
{{- define "adx.runtime.profile" -}}
{{- $payload := .payload -}}
{{- $type := "erofs" -}}
{{- $root := $payload -}}
{{- if and .split (not .digest) -}}{{ fail "execd_split_init requires execd_bind_sha256" }}{{- end -}}
{{- $entry := ternary "/__adx_init/adx-init" "/__adx/usr/local/bin/adx-execd" (.split | default false) -}}
{{- with .digest -}}
{{- $type = "bind" -}}
{{- $root = printf "/opt/adx/runtime/execd/%s" . -}}
{{- end -}}
{{- $execdToken := .execdToken -}}
{{- dict "rootfs" (dict "runtime_class" "runsc" "type" "local" "path" $payload "readonly" false) "bootstrap" (dict "type" $type "root" $root "target" "/__adx" "entrypoint" (list $entry)) "env" (dict "PATH" "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" "EXECD_HTTP_PORT" "50090" "EXECD_HTTP_TOKEN" $execdToken) | toJson -}}
{{- end -}}

{{- define "adx.runtime.controlEnv" -}}
{{- $v := .config -}}
{{- $env := list (dict "name" "POD_UID" "valueFrom" (dict "fieldRef" (dict "apiVersion" "v1" "fieldPath" "metadata.uid"))) -}}
{{- range $name, $key := dict "ADX_REDIS_PASSWORD" "redis-key" "ADX_EXECD_HTTP_TOKEN" "execd-token" -}}
{{- $env = append $env (dict "name" $name "valueFrom" (dict "secretKeyRef" (dict "name" $v.secrets.runtime "key" $key))) -}}
{{- end -}}
{{ $env | toJson }}
{{- end -}}

{{- define "adx.runtime.tls" -}}
{{- if eq .mode "network" -}}
{{- dict "mode" "network" | toJson -}}
{{- else -}}
{{- dict "ca" "/secrets/ca.pem" "certificate" (printf "/secrets/%s.pem" .name) "private_key" (printf "/secrets/%s.key" .name) "server_name" "adx.internal" "peers" .peers | toJson -}}
{{- end -}}
{{- end -}}

{{- define "adx.runtime.controlFiles" -}}
{{- $v := .config -}}{{- $role := .role -}}
{{- $files := dict -}}{{- $services := list -}}
{{- if eq $role "ingress" -}}
{{- $runtime := include "adx.runtime.ingressFilesAndService" . | fromJson -}}
{{- $files = $runtime.files -}}{{- $services = list $runtime.service -}}
{{- else -}}
{{- $service := include (printf "adx.runtime.%sService" $role) . | fromJson -}}
{{- if and (eq $role "apiserver") (eq $v.ingress.mode "embedded") -}}
{{- $ingressRuntime := include "adx.runtime.ingressFilesAndService" . | fromJson -}}
{{- $files = $ingressRuntime.files -}}
{{- $services = list $service $ingressRuntime.service -}}
{{- else -}}
{{- $services = list $service -}}
{{- end -}}
{{- end -}}
{{- $logging := dict "enabled" true "max_file_bytes" 16777216 "rotate_seconds" 3600 "compress" false "max_files" 3 "max_age_seconds" 86400 "max_total_bytes" 67108864 -}}
{{- $profile := include "adx.runtime.profile" (dict "payload" $v.runtime_payload_path "digest" $v.execd_bind_sha256 "split" $v.execd_split_init "execdToken" "${ADX_EXECD_HTTP_TOKEN}") | fromJson -}}
{{- $deployment := dict "schema_version" 1 "package_dir" "/opt/adx" "state_dir" "/work/supervisor-${POD_UID}" "redis_url" (printf "redis://%s/" $v.dependencies.redis_host) "redis_password_env" "ADX_REDIS_PASSWORD" "namespace" $v.platform_namespace "restart_delay_ms" 1000 "stop_timeout_seconds" 30 "services" $services "runtime_profile" $profile "logging" $logging -}}
{{- $_ := set $files "deployment.yaml" ($deployment | toPrettyJson) -}}
{{ $files | toJson }}
{{- end -}}
