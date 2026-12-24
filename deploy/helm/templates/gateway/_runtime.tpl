{{- define "adx.runtime.ingressFilesAndService" -}}
{{- $v := .config -}}{{- $s := .settings -}}
{{- $tls := include "adx.runtime.tls" (dict "name" "ingress" "peers" (dict "coordinator" "/secrets/coordinator.der") "mode" $v.internal_security) | fromJson -}}
{{- $config := dict "tls" $tls "rpc_timeout_seconds" 10 "refresh_seconds" 2 "auth_cache_seconds" 10 "auth_cache_entries" 1000 -}}
{{- $unauth := dig "auth" "unauthenticated_tenant" "" $v -}}
{{- if ne $unauth "" }}{{ $_ := set $config "unauthenticated_tenant" $unauth }}{{ end -}}
{{- $access := dict "port" 50090 "token_env" "ADX_EXECD_HTTP_TOKEN" -}}
{{- $files := dict "environment-files.json" ($access | toPrettyJson) -}}
{{- $env := dict
  "ADX_ENVIRONMENT_FILES_CONFIG" "/etc/adx-iac/environment-files.json" "ADX_EXECD_HTTP_TOKEN" "${ADX_EXECD_HTTP_TOKEN}"
  "ADX_DATA_PLANE_INGRESS_TLS_BIND" "0.0.0.0:8443" "ADX_DATA_PLANE_INGRESS_PLAIN_BIND" "0.0.0.0:8080" "ADX_DATA_PLANE_INGRESS_HEALTH_BIND" "0.0.0.0:18080"
  "ADX_DATA_PLANE_INGRESS_TLS_CERT" "/secrets/ingress.pem" "ADX_DATA_PLANE_INGRESS_TLS_KEY" "/secrets/ingress.key" "ADX_DATA_PLANE_INGRESS_ALLOWED_CLIENT_CIDRS" "0.0.0.0/0"
  "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ADDRESS" "https://apiserver:8888" "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_CA_FILE" "/secrets/ca.pem"
  "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ROUTES" "prefix:/api/environment,prefix:/api/access,exact:/api/instances,exact:/global-scheduler/resources" "ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE" "mtls"
  "ADX_DATA_PLANE_INGRESS_NODE_TLS_CA" "/secrets/ca.pem" "ADX_DATA_PLANE_INGRESS_NODE_TLS_SERVER_NAME" "adx.internal" "ADX_DATA_PLANE_INGRESS_NODE_TLS_CLIENT_CERT" "/secrets/ingress.pem" "ADX_DATA_PLANE_INGRESS_NODE_TLS_CLIENT_KEY" "/secrets/ingress.key" -}}
{{- if eq $v.internal_security "network" -}}
{{- $listeners := list (dict "listen" "0.0.0.0:8080" "tls" false "allow_http_credentials" true) -}}
{{- $_ := set $env "ADX_DATA_PLANE_INGRESS_LISTENERS" ($listeners | toJson) -}}
{{- $_ := set $env "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ADDRESS" "http://apiserver:8888" -}}
{{- $_ := set $env "ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE" "network" -}}
{{- $env = omit $env
  "ADX_DATA_PLANE_INGRESS_PLAIN_BIND" "ADX_DATA_PLANE_INGRESS_TLS_BIND"
  "ADX_DATA_PLANE_INGRESS_TLS_CERT" "ADX_DATA_PLANE_INGRESS_TLS_KEY"
  "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_CA_FILE"
  "ADX_DATA_PLANE_INGRESS_NODE_TLS_CA" "ADX_DATA_PLANE_INGRESS_NODE_TLS_SERVER_NAME"
  "ADX_DATA_PLANE_INGRESS_NODE_TLS_CLIENT_CERT" "ADX_DATA_PLANE_INGRESS_NODE_TLS_CLIENT_KEY" -}}
{{- end -}}
{{- $service := dict "id" "ingress" "role" "ingress" "config" $config "env" $env -}}

{{ dict "files" $files "service" $service | toJson }}
{{- end -}}
