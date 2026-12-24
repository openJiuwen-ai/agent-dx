{{- define "adx.runtime.nodeFiles" -}}
{{- $v := .config -}}{{- $n := $v.node -}}
{{- $execdToken := "${ADX_NODE_EXECD_TOKEN}" -}}
{{- $tls := dict "ca" "/secrets/ca.pem" "certificate" "/node-identity/tls.pem" "private_key" "/node-identity/tls.key" "server_name" "adx.internal" "peers" (dict "coordinator" "/secrets/coordinator.der" "apiserver" "/secrets/apiserver.der") -}}
{{- $node := dict "node_id" "${POD_NAME}" "listen" "0.0.0.0:17001" "advertised_address" "${ADX_NODE_HOST}:17001" "proxy_address" "${ADX_NODE_HOST}:18443" "tls" $tls "sandboxd_socket" "/work/sandboxd/sandboxd.sock" "proxy_socket" "/work/proxy/route.sock" "resource_source" (dict "kind" "auto" "disk_path" "/work" "valid_for_seconds" 30) "report_interval_seconds" 5 "rpc_timeout_seconds" 120 "execd_port" 50090 "execd_env" (dict "EXECD_HTTP_TOKEN" $execdToken) "runtime_logs" (dict "directory" "/work/runtime-logs") "metrics_listen" "0.0.0.0:17091" -}}
{{- if hasKey $n "pressure" -}}
{{- $pressure := omit $n.pressure "sandbox_cgroup_root" -}}
{{- if dig "disk_enabled" true $pressure -}}
{{- $seen := dict -}}
{{- range $path := $pressure.disk_paths -}}
{{- $key := clean $path -}}
{{- if hasKey $seen $key -}}
{{- fail (printf "node.pressure.disk_paths contains duplicate path %q" $path) -}}
{{- end -}}
{{- $_ := set $seen $key true -}}
{{- end -}}
{{- end -}}
{{- if dig "memory_enabled" true $pressure -}}
{{- $_ := set $pressure "sandbox_cgroup_root" (include "adx.runtime.sandboxCgroupRoot" $v) -}}
{{- end -}}
{{- $_ := set $node "pressure" $pressure -}}
{{- end -}}
{{- if hasKey $n "runtime_control_port" -}}
{{- $_ := set $node "runtime_control" (dict "listen" (printf "0.0.0.0:%v" $n.runtime_control_port) "advertised_address" (printf "http://${ADX_NODE_HOST}:%v" $n.runtime_control_port)) -}}
{{- end -}}
{{- if hasKey $n "storage_mounts" }}{{ $_ := set $node "storage_mounts" $n.storage_mounts }}{{ end -}}
{{- if and (hasKey $n "checkpoint_storage") (dig "checkpoint_storage" "enabled" true $n) }}{{ $_ := set $node "checkpoint_storage" (omit $n.checkpoint_storage "enabled") }}{{ end -}}
{{- range $key := list "checkpoint_runtime_binaries" "max_concurrent_checkpoints" "execd_cache_bytes" -}}
{{- if hasKey $n $key }}{{ $_ := set $node $key (index $n $key) }}{{ end -}}
{{- end -}}
{{- $egressEnv := dict -}}
{{- if hasKey $n "egress" -}}
{{- $eg := deepCopy $n.egress -}}
{{- $_ := set $eg "endpoint" (include "adx.runtime.egressEndpoint" $eg) -}}
{{- if eq $n.mode "standalone" -}}
{{- $nodeEgress := dict -}}
{{- if hasKey $eg "control_socket" -}}
{{- $_ := set $nodeEgress "control_socket" $eg.control_socket -}}
{{- end -}}
{{- $_ := set $node "egress" $nodeEgress -}}
{{- $_ := set $egressEnv "ADX_EGRESS_ENDPOINT" $eg.endpoint -}}
{{- if hasKey $eg "control_socket" -}}
{{- $_ := set $egressEnv "ADX_EGRESS_CONTROL_SOCKET" $eg.control_socket -}}
{{- end -}}
{{- if hasKey $eg "lease_tick_seconds" -}}
{{- $_ := set $egressEnv "ADX_EGRESS_LEASE_TICK_SECONDS" (printf "%v" $eg.lease_tick_seconds) -}}
{{- end -}}
{{- if hasKey $eg "head_read_timeout_seconds" -}}
{{- $_ := set $egressEnv "ADX_EGRESS_HEAD_READ_TIMEOUT_SECONDS" (printf "%v" $eg.head_read_timeout_seconds) -}}
{{- end -}}
{{- if hasKey $eg "internal_endpoints" -}}
{{- $_ := set $egressEnv "ADX_EGRESS_INTERNAL_ENDPOINTS" (join "," $eg.internal_endpoints) -}}
{{- end -}}
{{- else -}}
{{- $_ := set $node "egress" $eg -}}
{{- end -}}
{{- end -}}
{{- $env := dict "ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE" "mtls" "ADX_DATA_PLANE_RELAY_BIND" "0.0.0.0:18443" "ADX_DATA_PLANE_RELAY_ADVERTISE_ADDRESS" "${ADX_NODE_HOST}:18443" "ADX_DATA_PLANE_RELAY_HEALTH_BIND" "0.0.0.0:19443" "ADX_DATA_PLANE_ALLOWED_TARGET_CIDRS" $n.sandbox_target_cidr "ADX_DATA_PLANE_ALLOWED_INGRESS_CIDRS" "0.0.0.0/0" "ADX_DATA_PLANE_RELAY_TLS_CERT" "/node-identity/tls.pem" "ADX_DATA_PLANE_RELAY_TLS_KEY" "/node-identity/tls.key" "ADX_DATA_PLANE_RELAY_MTLS_CLIENT_CA" "/secrets/ca.pem" "ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR" "/work/proxy" -}}
{{- if eq $v.internal_security "network" -}}
{{- $_ := set $node "tls" (dict "mode" "network") -}}
{{- $_ := set $env "ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE" "network" -}}
{{- $env = omit $env "ADX_DATA_PLANE_RELAY_TLS_CERT" "ADX_DATA_PLANE_RELAY_TLS_KEY" "ADX_DATA_PLANE_RELAY_MTLS_CLIENT_CA" -}}
{{- end -}}
{{- $profile := include "adx.runtime.profile" (dict "payload" $v.runtime_payload_path "execdToken" $execdToken) | fromJson -}}
{{- $nodeService := dict "id" "node" "role" "adxlet" "config" $node "env" $env -}}
{{- $services := list $nodeService -}}
{{- if eq $n.mode "standalone" -}}
{{- $_ := set $node "proxy_mode" "standalone" -}}
{{- $_ := set $nodeService "env" (dict) -}}
{{- range $key, $value := $egressEnv -}}
{{- $_ := set $env $key $value -}}
{{- end -}}
{{- $services = append $services (dict "id" "relay" "role" "relay" "env" $env) -}}
{{- end -}}
{{- $deployment := dict "schema_version" 1 "package_dir" "/opt/adx" "state_dir" "/work/supervisor-${POD_UID}" "redis_url" "${ADX_NODE_REDIS_URL}" "namespace" $v.platform_namespace "restart_delay_ms" 1000 "stop_timeout_seconds" 90 "shutdown_mode" $n.shutdown_mode "runtime_profile" $profile "services" $services -}}
{{- $files := dict "config.toml" (include "adx.runtime.sandboxdConfig" $v) "resolv.conf" (include "adx.runtime.nodeResolver" $v) -}}
{{- with $n.artifacts -}}
{{- $_ := set $deployment "artifacts_file" "/etc/adx-iac/artifacts.yaml" -}}
{{- $_ := set $files "artifacts.yaml" (dict "components" . | toPrettyJson) -}}
{{- end -}}
{{- $_ := set $files "deployment.yaml" ($deployment | toPrettyJson) -}}
{{- $files | toJson -}}
{{- end -}}

{{- define "adx.runtime.nodeResolver" -}}
{{- with .node.dns_address }}{{ printf "nameserver %s\n" . }}{{ end -}}
{{- printf "search %s.svc.cluster.local svc.cluster.local cluster.local\n" .namespace -}}
{{- printf "options %s\n" (join " " .node.dns_options) -}}
{{- end -}}
