{{- define "adx.runtime.coordinatorService" -}}
{{- $v := .config -}}{{- $s := .settings -}}
{{- $peers := dict "apiserver" "/secrets/apiserver.der" "ingress" "/secrets/ingress.der" -}}
{{- range $i := until (int $v.node_identities.capacity) }}{{ $_ := set $peers (printf "node:adx-node-%d" $i) (printf "/node-peers/adx-node-%d.der" $i) }}{{ end -}}
{{- $tls := include "adx.runtime.tls" (dict "name" "coordinator" "peers" $peers "mode" $v.internal_security) | fromJson -}}
{{- $unauth := dig "auth" "unauthenticated_tenant" "" $v -}}
{{- $credentials := list (dict "key_file" "/secrets/admin-key" "tenant_id" "admin" "administrator" true "expires_at_unix_seconds" 0) -}}
{{- if ne $unauth "" }}{{ $credentials = list }}{{ end -}}
{{- $config := dict "listen" "0.0.0.0:17000" "readiness_listen" "0.0.0.0:17091" "advertised_address" "auto" "scheduler_shards" 1 "placement" $v.scheduling.placement "rpc_timeout_seconds" 60 "tls" $tls "bootstrap_credentials" $credentials "metrics_listen" "0.0.0.0:17090" -}}
{{- if eq $v.scheduling.image_affinity false }}{{ $_ := set $config "image_affinity" false }}{{ end -}}
{{- with $v.coordinator.metrics -}}
{{- if .export_environment_labels }}{{ $_ := set $config "metrics" . }}{{ end -}}
{{- end -}}
{{- if $v.coordinator.autoscaling_listen }}{{ $_ := set $config "autoscaling_listen" $v.coordinator.autoscaling_listen }}{{ end -}}
{{- if and (hasKey $v.coordinator "access_control") (kindIs "map" $v.coordinator.access_control) -}}
{{- $_ := set $config "access_control" $v.coordinator.access_control -}}
{{- end -}}
{{- if eq $v.internal_security "network" -}}
{{- $_ := set $config "advertised_address" "http://${POD_IP}:17000" -}}
{{- end -}}
{{- if ne $unauth "" }}{{ $_ := set $config "unauthenticated_tenant" $unauth }}{{ end -}}
{{- range $key := list "storage_domains" "checkpoint_reclaimers" }}{{ if hasKey $v $key }}{{ $_ := set $config $key (index $v $key) }}{{ end }}{{ end -}}
{{- $service := dict "id" "coordinator" "role" "coordinator" "config" $config "env" (dict) -}}
{{ $service | toJson }}
{{- end -}}

{{- define "adx.runtime.apiserverService" -}}
{{- $v := .config -}}{{- $s := .settings -}}
{{- $config := dict "listen" "0.0.0.0:8888" "readiness_listen" "0.0.0.0:18888" "loopback_http" false "ingress_mode" (ternary "embedded" "standalone" (eq $v.ingress.mode "embedded")) "internal_security" $v.internal_security "rpc_timeout_seconds" 120 "cache_entries" 1000 "auth_cache_ttl_seconds" 10 -}}
{{- if eq $v.internal_security "network" -}}
{{- $_ := set $config "allow_http_credentials" true -}}
{{- else -}}
{{- $_ := merge $config (dict "ca" "/secrets/ca.pem" "certificate" "/secrets/apiserver.pem" "private_key" "/secrets/apiserver.key" "server_name" "adx.internal") -}}
{{- end -}}
{{- $unauth := dig "auth" "unauthenticated_tenant" "" $v -}}
{{- if ne $unauth "" }}{{ $_ := set $config "unauthenticated_tenant" $unauth }}{{ end -}}
{{- $_ := set $config "oversubscription_file" "/etc/adx-oversubscription/oversubscription.json" -}}
{{- with $v.allowed_host_paths -}}
{{- $_ := set $config "allowed_host_paths" . -}}
{{- end -}}
{{- $service := dict "id" "api" "role" "apiserver" "config" $config "env" (dict) -}}
{{ $service | toJson }}
{{- end -}}
