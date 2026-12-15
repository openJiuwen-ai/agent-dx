{{- define "adxrun.config" -}}
{{- $v := deepCopy .Values -}}
{{- $_ := set $v "namespace" .Release.Namespace -}}
{{- $_ := set $v.core "internal_security" (default "mtls" $v.core.internal_security) -}}
{{- $network := eq $v.core.internal_security "network" -}}
{{- $apiDefault := ternary "http://apiserver:8888" "https://apiserver:8888" $network -}}
{{- $apiURL := default $apiDefault $v.core.apiserver_url -}}
{{- if and $network (not (hasPrefix "http://" $apiURL)) -}}
{{- fail "core.apiserver_url must use http:// when core.internal_security is network" -}}
{{- end -}}
{{- $_ := set $v.core "apiserver_url" $apiURL -}}
{{- $platformNs := default (printf "%s-platform" .Release.Namespace) $v.core.platform_namespace -}}
{{- $_ := set $v.core "platform_namespace" $platformNs -}}
{{- $agentNs := default (printf "%s-run" .Release.Namespace) $v.run.namespace -}}
{{- $_ := set $v.run "namespace" $agentNs -}}
{{- $agentRedisHost := default $v.core.redis_host $v.run.redis_host -}}
{{- $_ := set $v.run "redis_host" $agentRedisHost -}}
{{- $_ := set $v.secrets "activator" (default $v.secrets.core $v.secrets.activator) -}}
{{- range $role := list "activator" "run-ingress" -}}
{{- $_ := set $v.images $role (default $v.images.run (index $v.images $role)) -}}
{{- end -}}
{{- $roles := list $v.deployment_component -}}
{{- if eq $v.deployment_component "index-rebuild" -}}{{- $roles = list "activator" -}}{{- end -}}
{{- if eq $v.deployment_component "all" -}}{{- $roles = list "activator" "run-ingress" -}}{{- end -}}
{{- range $role := $roles -}}
{{- $_ := required (printf "images.%s is required (or set images.run)" $role) (index $v.images $role) -}}
{{- end -}}
{{- if and $v.ssh.enabled (not $v.ssh.secret) -}}
{{- fail "ssh.secret is required when ssh.enabled is true" -}}
{{- end -}}
{{- $unauth := "" -}}
{{- with $v.core }}{{- with .unauthenticated_tenant }}{{- $unauth = . }}{{- end }}{{- end -}}
{{- if ne $unauth "" -}}
{{- if or (ne $unauth (trim $unauth)) (eq $unauth ".") (eq $unauth "..") (contains "/" $unauth) (contains "\\" $unauth) -}}
{{- fail "core.unauthenticated_tenant must be a valid tenant ID without surrounding whitespace or path separators" -}}
{{- end -}}
{{- end -}}
{{ $v | toYaml }}
{{- end -}}

{{- define "adxrun.network.reservedCIDRs" -}}
{{- list "0.0.0.0/8" "10.0.0.0/8" "100.64.0.0/10" "127.0.0.0/8" "169.254.0.0/16" "172.16.0.0/12" "192.0.0.0/24" "192.0.2.0/24" "192.168.0.0/16" "198.18.0.0/15" "198.51.100.0/24" "203.0.113.0/24" "224.0.0.0/4" "240.0.0.0/4" | toJson -}}
{{- end -}}
