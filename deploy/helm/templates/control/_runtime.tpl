{{- define "adx.runtime.coordinatorService" -}}
{{- $v := .config -}}{{- $s := .settings -}}
{{- $peers := dict "apiserver" "/secrets/apiserver.der" "ingress" "/secrets/ingress.der" -}}
{{- range $i := until (int $v.node_identities.capacity) }}{{ $_ := set $peers (printf "node:adx-node-%d" $i) (printf "/node-peers/adx-node-%d.der" $i) }}{{ end -}}
{{- $tls := include "adx.runtime.tls" (dict "name" "coordinator" "peers" $peers) | fromJson -}}
{{- $unauth := dig "auth" "unauthenticated_tenant" "" $v -}}
{{- $credentials := list (dict "key_file" "/secrets/admin-key" "tenant_id" "admin" "administrator" true "expires_at_unix_seconds" 0) -}}
{{- if ne $unauth "" }}{{ $credentials = list }}{{ end -}}
{{- $config := dict "listen" "0.0.0.0:17000" "readiness_listen" "0.0.0.0:17091" "advertised_address" "auto" "scheduler_shards" 1 "placement" $v.scheduling.placement "rpc_timeout_seconds" 60 "tls" $tls "bootstrap_credentials" $credentials "metrics_listen" "0.0.0.0:17090" -}}
{{- if ne $unauth "" }}{{ $_ := set $config "unauthenticated_tenant" $unauth }}{{ end -}}
{{- range $key := list "storage_domains" "checkpoint_reclaimers" }}{{ if hasKey $v $key }}{{ $_ := set $config $key (index $v $key) }}{{ end }}{{ end -}}
{{- $service := dict "id" "coordinator" "role" "coordinator" "config" $config "env" (dict) -}}
{{ $service | toJson }}
{{- end -}}

{{- define "adx.runtime.apiserverService" -}}
{{- $v := .config -}}{{- $s := .settings -}}
{{- $config := dict "listen" "0.0.0.0:8888" "readiness_listen" "0.0.0.0:18888" "loopback_http" false "ingress_mode" (ternary "embedded" "standalone" (eq $v.ingress.mode "embedded")) "internal_security" "mtls" "ca" "/secrets/ca.pem" "certificate" "/secrets/apiserver.pem" "private_key" "/secrets/apiserver.key" "server_name" "adx.internal" "rpc_timeout_seconds" 120 "cache_entries" 1000 "auth_cache_ttl_seconds" 10 -}}
{{- $unauth := dig "auth" "unauthenticated_tenant" "" $v -}}
{{- if ne $unauth "" }}{{ $_ := set $config "unauthenticated_tenant" $unauth }}{{ end -}}
{{- if kindIs "map" $v.oversubscription -}}
{{- $_ := set $config "oversubscription" $v.oversubscription -}}
{{- end -}}
{{- with $v.allowed_host_paths -}}
{{- $_ := set $config "allowed_host_paths" . -}}
{{- end -}}
{{- $service := dict "id" "api" "role" "apiserver" "config" $config "env" (dict) -}}
{{ $service | toJson }}
{{- end -}}
