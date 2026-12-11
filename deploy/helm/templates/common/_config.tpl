{{/* Module defaults and derived runtime settings have one source of truth. */}}
{{- define "adx.config" -}}
{{- $v := deepCopy .Values -}}
{{- $_ := set $v "internal_security" (default "mtls" $v.internal_security) -}}
{{- if not (hasKey $v.sandbox_network "pod_egress_policy_enabled") -}}
{{- $_ := set $v.sandbox_network "pod_egress_policy_enabled" (dig "enabled" true $v.sandbox_network) -}}
{{- end -}}
{{- if $v.sfs.server -}}
{{- $_ := set $v.node.sfs "server" $v.sfs.server -}}
{{- end -}}
{{- with $v.sfs.export_path }}{{ $_ := set $v.node.sfs "export_path" . }}{{ end -}}
{{- if dig "sfs" "enabled" true $v.node -}}
{{- if has $v.deployment_component (list "all" "adx-node") }}{{ $_ := required "sfs.server is required" $v.node.sfs.server }}{{ end -}}
{{- if $v.node.sfs.server -}}
{{- $backend := printf "%s:%s" $v.node.sfs.server $v.node.sfs.export_path -}}
{{- if not (hasKey (default (dict) .Values.node) "storage_mounts") }}{{ $_ := set $v.node "storage_mounts" (dict "sfs" (dict "backend_id" $backend "root" $v.node.sfs.mount_path)) }}{{ end -}}
{{- if not (hasKey .Values "storage_domains") }}{{ $_ := set $v "storage_domains" (dict "sfs" (dict "backend_id" $backend "dynamic_nodes" true "node_roots" (dict) "base_path" (printf "%s/workspaces" .Release.Namespace) "tenant_paths" (dict))) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- if and (hasKey .Values "namespace") (ne .Values.namespace .Release.Namespace) }}{{ fail "Release namespace must match values.namespace" }}{{ end -}}
{{- $_ := set $v "namespace" .Release.Namespace -}}
{{- $_ := set $v "platform_namespace" (default (printf "%s-platform" .Release.Namespace) $v.platform_namespace) -}}
{{- $ingressMode := $v.ingress.mode -}}
{{- if not (has $ingressMode (list "standalone" "embedded" "disabled")) }}{{ fail "ingress.mode must be standalone, embedded, or disabled" }}{{ end -}}
{{- $_ := set $v "ingress" (mergeOverwrite (default (dict) (index $v "ingress")) (dict "mode" $ingressMode)) -}}
{{- range $role := list "coordinator" "apiserver" "ingress" -}}
{{- $_ := set $v.images $role (default $v.images.control (index $v.images $role)) -}}
{{- end -}}
{{- $_ := set $v.images "adx-node" (default $v.images.node (index $v.images "adx-node")) -}}
{{- $roles := list $v.deployment_component -}}
{{- if eq $v.deployment_component "all" }}{{ $roles = list "coordinator" "apiserver" "ingress" "adx-node" }}{{ else if eq $v.deployment_component "control" }}{{ $roles = list "coordinator" "apiserver" "ingress" }}{{ end -}}
{{- range $role := $roles -}}
{{- if and (has $role (list "coordinator" "apiserver" "ingress" "adx-node")) (or (ne $role "ingress") (eq $v.ingress.mode "standalone")) }}
{{- $_ := required (printf "images.%s is required" $role) (index $v.images $role) -}}
{{- $_ := required "runtime_payload_path is required" $v.runtime_payload_path -}}
{{- if eq $role "adx-node" -}}
{{- $_ := required "node.shutdown_mode is required for Node upgrades; select preserve or drain and a matching Node image" $v.node.shutdown_mode -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $unauth := "" -}}
{{- with $v.auth }}{{- with .unauthenticated_tenant }}{{- $unauth = . }}{{- end }}{{- end -}}
{{- if ne $unauth "" -}}
{{- if or (ne $unauth (trim $unauth)) (eq $unauth ".") (eq $unauth "..") (contains "/" $unauth) (contains "\\" $unauth) -}}
{{- fail "auth.unauthenticated_tenant must be a valid tenant ID without surrounding whitespace or path separators" -}}
{{- end -}}
{{- end -}}
{{ $v | toYaml }}
{{- end -}}

{{- define "adx.network.reservedCIDRs" -}}
{{- list "0.0.0.0/8" "10.0.0.0/8" "100.64.0.0/10" "127.0.0.0/8" "169.254.0.0/16" "172.16.0.0/12" "192.0.0.0/24" "192.0.2.0/24" "192.168.0.0/16" "198.18.0.0/15" "198.51.100.0/24" "203.0.113.0/24" "224.0.0.0/4" "240.0.0.0/4" | toJson -}}
{{- end -}}
