{{- define "adxrun.runtime.activatorFiles" -}}
{{- $v := .config -}}
{{- $registration := dict "instance_id_env" "POD_NAME" "advertise_ip_env" "POD_IP" "advertise_port" 8091 "lease_seconds" 15 "heartbeat_seconds" 5 -}}
{{- $activator := dict "listen" "0.0.0.0:8091" "redis_url" (printf "redis://%s/%v" $v.run.redis_host $v.run.redis_db) "redis_password_env" "ADX_REDIS_PASSWORD" "namespace" $v.run.namespace "environment_url" $v.core.apiserver_url "allow_plaintext_transport" true "request_timeout_seconds" ($v.run.timeout_seconds | int) "registration" $registration -}}
{{- if ne $v.core.internal_security "network" -}}
{{- $_ := set $activator "environment_ca_file" "/secrets/ca.pem" -}}
{{- end -}}
{{- $shared := $v.run.shared_pool | default dict -}}
{{- if $shared.prometheus_image -}}
{{- if or $shared.prometheus_url $shared.prometheus_token -}}
{{- fail "prometheus_image cannot be combined with prometheus_url or prometheus_token" -}}
{{- end -}}
{{- $_ := set $shared "prometheus_url" "http://adx-run-prometheus:9090" -}}
{{- end -}}
{{- if and $shared.prometheus_token (not $shared.prometheus_url) -}}{{- fail "prometheus_token requires prometheus_url" -}}{{- end -}}
{{- if $shared.prometheus_url -}}
{{- $prometheusPlain := hasPrefix "http://" $shared.prometheus_url -}}
{{- if and $prometheusPlain (not $shared.prometheus_allow_plaintext) -}}
{{- fail "HTTP Prometheus requires run.shared_pool.prometheus_allow_plaintext=true" -}}
{{- end -}}
{{- $metrics := dict "url" $shared.prometheus_url "allow_plaintext" ($shared.prometheus_allow_plaintext | default false) -}}
{{- if $shared.prometheus_token -}}{{- $_ := set $metrics "token_env" "ADX_RUN_PROMETHEUS_TOKEN" -}}{{- end -}}
{{- $_ := set $activator "service_metrics" $metrics -}}
{{- end -}}
{{- $network := $v.sandbox_network -}}
{{- if dig "enabled" true $network -}}
{{- $priority := $network.priorities -}}
{{- $allow := list -}}
{{- if dig "public_egress" false $network -}}
{{- $allow = append $allow (dict "cidr" "0.0.0.0/0" "protocol" "any" "priority" $priority.public_allow) -}}
{{- end -}}
{{- range $rule := default (list) $network.egress_allow -}}
{{- $allow = append $allow (mergeOverwrite (pick $rule "cidr" "protocol" "ports") (dict "priority" $priority.platform_allow)) -}}
{{- end -}}
{{- $deny := list -}}
{{- $reserved := include "adxrun.network.reservedCIDRs" . | fromJsonArray -}}
{{- $internal := default (list) $network.internal_cidrs | uniq -}}
{{- range $cidr := $reserved -}}
{{- if not (has $cidr $internal) -}}
{{- $deny = append $deny (dict "cidr" $cidr "protocol" "any" "priority" $priority.reserved_deny) -}}
{{- end -}}
{{- end -}}
{{- range $cidr := $internal -}}
{{- $deny = append $deny (dict "cidr" $cidr "protocol" "any" "priority" $priority.internal_deny) -}}
{{- end -}}
{{- range $cidr := (default (list) $network.sandbox_cidrs) | uniq -}}
{{- $deny = append $deny (dict "cidr" $cidr "protocol" "any" "priority" $priority.sandbox_deny) -}}
{{- end -}}
{{- if gt (add (len $allow) (len $deny)) 64 -}}
{{- fail "sandbox_network exceeds the Activator limit of 64 compiled egress rules" -}}
{{- end -}}
{{- $_ := set $activator "egress_isolation" (dict "template_priority" $priority.template "egress" (dict "allow" $allow "deny" $deny)) -}}
{{- end -}}
{{ dict "activator.json" ($activator | toPrettyJson) | toJson }}
{{- end -}}

{{- define "adxrun.runtime.ingressFiles" -}}
{{- $v := .config -}}
{{- $tls := dict "ca" "/secrets/ca.pem" "certificate" "/secrets/ingress.pem" "private_key" "/secrets/ingress.key" "server_name" "adx.internal" "peers" (dict "coordinator" "/secrets/coordinator.der") -}}
{{- if eq $v.core.internal_security "network" -}}{{- $tls = dict "mode" "network" -}}{{- end -}}
{{- $control := dict "redis_url" (printf "redis://%s/0" $v.core.redis_host) "redis_password_env" "ADX_REDIS_PASSWORD" "namespace" $v.core.platform_namespace "tls" $tls "rpc_timeout_seconds" 10 "refresh_seconds" 2 "auth_cache_seconds" 10 "auth_cache_entries" 1000 -}}
{{- $unauth := dig "core" "unauthenticated_tenant" "" $v -}}
{{- if ne $unauth "" }}{{ $_ := set $control "unauthenticated_tenant" $unauth }}{{ end -}}
{{- $agent := dict "timeout_seconds" ($v.run.timeout_seconds | int) "activator" (dict "discovery" (dict "redis_url" (printf "redis://%s/%v" $v.run.redis_host $v.run.redis_db) "redis_password_env" "ADX_REDIS_PASSWORD" "namespace" $v.run.namespace "refresh_seconds" 2) "token_env" "ADX_ACTIVATOR_SERVICE_TOKEN" "allow_plaintext" true) -}}
{{- if hasKey $v.run "shared_pool" -}}
{{- $_ := set $agent "session_store" (omit $agent.activator.discovery "refresh_seconds") -}}
{{- end -}}
{{- $filesAccess := dict "port" 50090 "token_env" "ADX_EXECD_HTTP_TOKEN" -}}
{{ dict "ingress-control.json" ($control | toPrettyJson) "agent.json" ($agent | toPrettyJson) "environment-files.json" ($filesAccess | toPrettyJson) | toJson }}
{{- end -}}
