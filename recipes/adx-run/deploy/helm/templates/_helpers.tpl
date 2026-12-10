{{- define "adxrun.workload" -}}
{{- $root := .root -}}
{{- $v := .config -}}
{{- $role := .role -}}
{{- $network := eq $v.core.internal_security "network" -}}
{{- $objects := .objects -}}
{{- $data := dict -}}
{{- if eq $role "activator" -}}
{{- $data = include "adxrun.runtime.activatorFiles" (dict "config" $v) | fromJson -}}
{{- else -}}
{{- $data = include "adxrun.runtime.ingressFiles" (dict "config" $v) | fromJson -}}
{{- end -}}
{{- $cm := printf "adx-run-%s-%s" $role ($data | toJson | sha256sum | trunc 16) -}}
{{- $sa := printf "adx-%s" $role -}}
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ $sa }}
  namespace: {{ $v.namespace }}
automountServiceAccountToken: false
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $cm }}
  namespace: {{ $v.namespace }}
immutable: true
data: {{ $data | toJson }}
{{ range $base := $objects }}
{{- if and (eq $base.kind "Deployment") (eq $base.metadata.name $role) }}
{{- $w := deepCopy $base -}}
{{- $_ := set $w.metadata "namespace" $v.namespace -}}
{{- $spec := $w.spec -}}
{{- $_ := set $spec "replicas" (index $v.components $role).replicas -}}
{{- $pod := $spec.template.spec -}}
{{- $_ := set $pod "serviceAccountName" $sa -}}
{{- $_ := set $pod "imagePullSecrets" (list (dict "name" $v.secrets.registry)) -}}
{{- if $v.kubernetes_scheduling.node_names -}}
{{- $terms := list -}}
{{- range $name := $v.kubernetes_scheduling.node_names -}}
{{- $field := dict "key" "metadata.name" "operator" "In" "values" (list $name) -}}
{{- $terms = append $terms (dict "matchFields" (list $field)) -}}
{{- end -}}
{{- $_ := set $pod "affinity" (dict "nodeAffinity" (dict "requiredDuringSchedulingIgnoredDuringExecution" (dict "nodeSelectorTerms" $terms))) -}}
{{- end -}}
{{- $c := first $pod.containers -}}
{{- $_ := set $c "image" (index $v.images $role) -}}
{{- $_ := set $c "resources" (index $v.components $role).resources -}}
{{- if eq $role "activator" -}}
{{- $_ := set $pod "terminationGracePeriodSeconds" (add (int $v.run.timeout_seconds) 30) -}}
{{- $_ := set $c "command" (list "/opt/adx/bin/adx-activator") -}}
{{- $_ := set $c "args" (list) -}}
{{- $_ := set $c "env" (concat $c.env (list
  (dict "name" "ADX_ACTIVATOR_CONFIG" "value" "/etc/adx-iac/activator.json")
  (dict "name" "ADX_REDIS_PASSWORD" "valueFrom" (dict "secretKeyRef" (dict "name" $v.secrets.core "key" "redis-key")))
  (dict "name" "ADX_ACTIVATOR_SERVICE_TOKEN" "valueFrom" (dict "secretKeyRef" (dict "name" $v.secrets.activator "key" "service-token"))))) -}}
{{- else -}}
{{- $_ := set $c "command" (list "/opt/adx/bin/adx-run-ingress") -}}
{{- $_ := set $c "args" (list) -}}
{{- $ingressEnv := list
  (dict "name" "ADX_INGRESS_CONTROL_CONFIG" "value" "/etc/adx-iac/ingress-control.json")
  (dict "name" "ADX_AGENT_CONFIG" "value" "/etc/adx-iac/agent.json")
  (dict "name" "ADX_ENVIRONMENT_FILES_CONFIG" "value" "/etc/adx-iac/environment-files.json")
  (dict "name" "ADX_REDIS_PASSWORD" "valueFrom" (dict "secretKeyRef" (dict "name" $v.secrets.core "key" "redis-key")))
  (dict "name" "ADX_DATA_PLANE_INGRESS_TLS_BIND" "value" "0.0.0.0:8443")
  (dict "name" "ADX_DATA_PLANE_INGRESS_PLAIN_BIND" "value" "0.0.0.0:8080")
  (dict "name" "ADX_DATA_PLANE_INGRESS_HEALTH_BIND" "value" "0.0.0.0:18080")
  (dict "name" "ADX_DATA_PLANE_INGRESS_TLS_CERT" "value" "/secrets/ingress.pem")
  (dict "name" "ADX_DATA_PLANE_INGRESS_TLS_KEY" "value" "/secrets/ingress.key")
  (dict "name" "ADX_DATA_PLANE_INGRESS_ALLOWED_CLIENT_CIDRS" "value" "0.0.0.0/0")
  (dict "name" "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ADDRESS" "value" $v.core.apiserver_url)
  (dict "name" "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_CA_FILE" "value" "/secrets/ca.pem")
  (dict "name" "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ROUTES" "value" "prefix:/api/environment,exact:/api/instances,exact:/global-scheduler/resources")
  (dict "name" "ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE" "value" $v.core.internal_security)
  (dict "name" "ADX_DATA_PLANE_INGRESS_NODE_TLS_CA" "value" "/secrets/ca.pem")
  (dict "name" "ADX_DATA_PLANE_INGRESS_NODE_TLS_SERVER_NAME" "value" "adx.internal")
  (dict "name" "ADX_DATA_PLANE_INGRESS_NODE_TLS_CLIENT_CERT" "value" "/secrets/ingress.pem")
  (dict "name" "ADX_DATA_PLANE_INGRESS_NODE_TLS_CLIENT_KEY" "value" "/secrets/ingress.key")
  (dict "name" "ADX_EXECD_HTTP_TOKEN" "valueFrom" (dict "secretKeyRef" (dict "name" $v.secrets.core "key" "execd-token")))
  (dict "name" "ADX_ACTIVATOR_SERVICE_TOKEN" "valueFrom" (dict "secretKeyRef" (dict "name" $v.secrets.activator "key" "service-token"))) -}}
{{- if $network -}}
{{- $listeners := list (dict "listen" "0.0.0.0:8080" "tls" false "allow_http_credentials" true) -}}
{{- $httpEnv := list (dict "name" "ADX_DATA_PLANE_INGRESS_LISTENERS" "value" ($listeners | toJson)) -}}
{{- range $entry := $ingressEnv -}}
{{- if not (or
  (hasPrefix "ADX_DATA_PLANE_INGRESS_TLS_" $entry.name)
  (hasPrefix "ADX_DATA_PLANE_INGRESS_NODE_TLS_" $entry.name)
  (has $entry.name (list "ADX_DATA_PLANE_INGRESS_PLAIN_BIND" "ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_CA_FILE"))) -}}
{{- $httpEnv = append $httpEnv $entry -}}
{{- end -}}
{{- end -}}
{{- $ingressEnv = $httpEnv -}}
{{- end -}}
{{- if $v.ssh.enabled -}}
{{- $ingressEnv = append $ingressEnv (dict "name" "ADX_SSH_CONFIG" "value" "/etc/adx/ssh/ssh.json") -}}
{{- $_ := set $c "ports" (append $c.ports (dict "containerPort" ($v.ssh.port | int) "protocol" "TCP")) -}}
{{- $_ := set $c "volumeMounts" (append $c.volumeMounts (dict "name" "ssh-config" "mountPath" "/etc/adx/ssh" "readOnly" true)) -}}
{{- $_ := set $pod "volumes" (append $pod.volumes (dict "name" "ssh-config" "secret" (dict "secretName" $v.ssh.secret "defaultMode" 288))) -}}
{{- end -}}
{{- $_ := set $c "env" (concat $c.env $ingressEnv) -}}
{{- end -}}
{{- $shared := $v.run.shared_pool -}}
{{- if $shared.route_probe_url -}}
{{- $secret := required "run.shared_pool.secret is required for a configured route probe" $shared.secret -}}
{{- $env := append $c.env (dict "name" "ADX_RUN_ROUTE_PROBE_TOKEN" "valueFrom" (dict "secretKeyRef" (dict "name" $secret "key" "route-probe-token"))) -}}
{{- if eq $role "activator" -}}
{{- if $shared.prometheus_token -}}
{{- $env = append $env (dict "name" "ADX_RUN_PROMETHEUS_TOKEN" "valueFrom" (dict "secretKeyRef" (dict "name" $secret "key" "prometheus-token"))) -}}
{{- end -}}
{{- else -}}
{{- $env = append $env (dict "name" "ADX_RUN_POOL_OPERATOR_TOKEN" "valueFrom" (dict "secretKeyRef" (dict "name" $secret "key" "pool-operator-token" "optional" true))) -}}
{{- if $shared.service_only_ingress -}}
{{- if $v.ssh.enabled -}}{{- fail "run.shared_pool.service_only_ingress requires ssh.enabled=false" -}}{{- end -}}
{{- $env = append $env (dict "name" "ADX_RUN_SERVICE_ONLY" "value" "true") -}}
{{- end -}}
{{- end -}}
{{- $_ := set $c "env" $env -}}
{{- end -}}
{{- $boot := "" -}}
{{- range $vol := $pod.volumes -}}
{{- if hasKey $vol "configMap" }}{{ $_ := set $vol.configMap "name" $cm }}{{ $boot = $vol.name }}{{ end -}}
{{- if and (hasKey $vol "secret") (eq $vol.name "credentials") -}}
{{- $_ := set $vol.secret "secretName" $v.secrets.core -}}
{{- if $network -}}
{{- $items := list -}}
{{- range $item := $vol.secret.items }}{{ if has $item.key (list "redis-key" "execd-token") }}{{ $items = append $items $item }}{{ end }}{{ end -}}
{{- $_ := set $vol.secret "items" $items -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $mount := $c.volumeMounts }}{{ if eq $mount.name "credentials" }}{{ $_ := set $mount "readOnly" true }}{{ end }}{{ end -}}
{{- $mounts := list -}}
{{- range $mount := $c.volumeMounts }}{{ if ne $mount.name $boot }}{{ $mounts = append $mounts $mount }}{{ end }}{{ end -}}
{{- $_ := set $c "volumeMounts" (append $mounts (dict "name" $boot "mountPath" "/etc/adx-iac" "readOnly" true)) -}}
---
{{ $w | toYaml }}
{{- end }}
{{- if and (eq $base.kind "Service") (eq $base.metadata.name $role) }}
{{- $service := deepCopy $base -}}
{{- $_ := set $service.metadata "namespace" $v.namespace -}}
{{- if and (eq $role "run-ingress") $v.ssh.enabled -}}
{{- $_ := set $service.spec "ports" (append $service.spec.ports (dict "name" "ssh" "port" ($v.ssh.port | int) "protocol" "TCP" "targetPort" ($v.ssh.port | int))) -}}
{{- end }}
---
{{ $service | toYaml }}
{{- end }}
{{- end }}
{{- end -}}
