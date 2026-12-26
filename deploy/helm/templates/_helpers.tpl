{{- define "adx.workload" -}}
{{- $root := .root -}}
{{- $v := .config -}}
{{- $role := .role -}}
{{- $network := eq $v.internal_security "network" -}}
{{- $sfs := and (hasKey $v.node "sfs") (dig "sfs" "enabled" true $v.node) -}}
{{- $obs := and (hasKey $v.node "checkpoint_storage") (dig "checkpoint_storage" "enabled" true $v.node) -}}
{{- $objects := .objects -}}
{{- $node := eq $role "adx-node" -}}
{{- $settings := pick $v "namespace" "platform_namespace" "dependencies" -}}
{{- if eq $role "coordinator" }}{{ $_ := set $settings "scheduling" $v.scheduling }}{{ if hasKey $v "storage_domains" }}{{ $_ := set $settings "storage_domains" $v.storage_domains }}{{ end }}{{ end -}}
{{- if and (eq $role "coordinator") (hasKey $v "checkpoint_reclaimers") }}{{ $_ := set $settings "checkpoint_reclaimers" $v.checkpoint_reclaimers }}{{ end -}}
{{- if or $node (eq $role "coordinator") }}{{ $_ := set $settings "node_identities" $v.node_identities }}{{ end -}}
{{- if $node }}{{ $_ := set $settings "node" $v.node }}{{ end -}}
{{- $data := dict -}}
{{- if $node -}}
{{- $data = dict "config.json" ($settings | toJson) -}}
{{- $_ := set $data "start.py" ($root.Files.Get "files/node/start.py") -}}
{{- $data = mergeOverwrite $data (include "adx.runtime.nodeFiles" (dict "config" $v) | fromJson) -}}
{{- $_ := set $data "registry.json" (dict "registry" (dict "scheme" "https" "skip_verify" false) "type" "registry" | toJson) -}}
{{- $_ := set $data "oss.json" (dict "oss" (dict) "type" "oss" | toJson) -}}
{{- $_ := set $data "oss_auths.json" "{}" -}}
{{- $_ := set $data "runsc-base-spec.json" ($root.Files.Get "files/node/runsc-base-spec.json") -}}
{{- else -}}
{{- $data = mergeOverwrite $data (include "adx.runtime.controlFiles" (dict "config" $v "settings" $settings "role" $role) | fromJson) -}}
{{- end -}}
{{- $cm := printf "adx-iac-%s-%s" $role ($data | toJson | sha256sum | trunc 16) -}}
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
{{- range $base := $objects -}}
{{- if and (has $base.kind (list "Deployment" "StatefulSet")) (eq $base.metadata.name $role) -}}
{{- $w := deepCopy $base -}}
{{- $_ := set $w.metadata "namespace" $v.namespace -}}
{{- if hasKey (default (dict) $w.metadata.labels) "adx.deployment" }}{{- $_ := set $w.metadata.labels "adx.deployment" $v.namespace }}{{- end }}
{{- $spec := $w.spec -}}
{{- if and $node (hasKey $v.node "start_ordinal") }}{{ $_ := set $spec "ordinals" (dict "start" (int $v.node.start_ordinal)) }}{{ end -}}
{{- if $node }}{{ $_ := unset $spec "replicas" }}{{ else }}{{ $_ := set $spec "replicas" (index $v.components $role).replicas }}{{ end -}}
{{- $pod := $spec.template.spec -}}
{{- if $node }}{{ $_ := set $pod "terminationGracePeriodSeconds" 150 }}{{ end -}}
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
{{- if $node -}}
{{- $_ := set $c "command" (list "/usr/bin/tini" "--" "python3" "/opt/adx/node-start.py") -}}
{{- $_ := set $c "args" (list) -}}
{{- else -}}
{{- $_ := set $c "command" (list "/opt/adx/bin/adxctl") -}}
{{- $_ := set $c "args" (list "run" "--config" "/etc/adx-iac/deployment.yaml") -}}
{{- $_ := set $c "env" (concat (default (list) $c.env) (include "adx.runtime.controlEnv" (dict "config" $v) | fromJsonArray)) -}}
{{- if eq $role "apiserver" -}}
{{- $token := dict "name" "ADX_ACTIVATOR_SERVICE_TOKEN" "valueFrom" (dict "secretKeyRef" (dict "name" $v.secrets.runtime "key" "service-token")) -}}
{{- $_ := set $c "env" (append (default (list) $c.env) $token) -}}
{{- end -}}
{{- if and (eq $role "apiserver") (eq $v.ingress.mode "embedded") -}}
{{- $_ := set $c "ports" (concat (default (list) $c.ports) (list (dict "containerPort" 8080 "protocol" "TCP") (dict "containerPort" 8443 "protocol" "TCP") (dict "containerPort" 18080 "protocol" "TCP"))) -}}
{{- end -}}
{{- end -}}
{{- if and $network (or (eq $role "ingress") (and (eq $role "apiserver") (eq $v.ingress.mode "embedded"))) -}}
{{- $ports := list -}}
{{- range $port := $c.ports }}{{ if ne (int $port.containerPort) 8443 }}{{ $ports = append $ports $port }}{{ end }}{{ end -}}
{{- $_ := set $c "ports" $ports -}}
{{- end -}}
{{- range $e := $c.env }}{{ if eq $e.name "ADX_RUNTIME_PAYLOAD" }}{{ $_ := set $e "value" $v.runtime_payload_path }}{{ end }}{{ end -}}
{{- $boot := "" -}}
{{- range $vol := $pod.volumes -}}
{{- if and (hasKey $vol "configMap") (not (hasKey $vol.configMap "name")) }}{{ $_ := set $vol.configMap "name" $cm }}{{ $boot = $vol.name }}{{ end -}}
{{- if hasKey $vol "secret" -}}
{{- if not (hasKey $vol.secret "secretName") -}}
{{- $key := index (dict "credentials" "runtime" "registry" "registry") $vol.name -}}
{{- $_ := set $vol.secret "secretName" (index $v.secrets $key) -}}
{{- end -}}
{{- if and $network (eq $vol.name "credentials") -}}
{{- $items := list -}}
{{- range $item := $vol.secret.items }}{{ if has $item.key (list "redis-key" "admin-key" "execd-token") }}{{ $items = append $items $item }}{{ end }}{{ end -}}
{{- $_ := set $vol.secret "items" $items -}}
{{- else if and (eq $vol.name "credentials") (or $node (eq $role "coordinator")) -}}
{{- $items := list -}}
{{- range $item := $vol.secret.items }}{{ if not (has $item.key (list "node.pem" "node.key" "node.der")) }}{{ $items = append $items $item }}{{ end }}{{ end -}}
{{- $_ := set $vol.secret "items" $items -}}
{{- end -}}
{{- if and (not $network) (eq $vol.name "credentials") (eq $role "apiserver") (eq $v.ingress.mode "embedded") -}}
{{- $extra := list (dict "key" "ingress.pem" "path" "ingress.pem") (dict "key" "ingress.key" "path" "ingress.key") (dict "key" "coordinator.der" "path" "coordinator.der") -}}
{{- $_ := set $vol.secret "items" (concat $vol.secret.items $extra) -}}
{{- end -}}{{- end -}}{{- end -}}
{{- range $mount := $c.volumeMounts }}{{ if has $mount.name (list "credentials" "registry") }}{{ $_ := set $mount "readOnly" true }}{{ end }}{{ end -}}
{{- $_ := set $c "volumeMounts" (append $c.volumeMounts (dict "name" $boot "mountPath" "/etc/adx-iac" "readOnly" true)) -}}
{{- if not $node -}}
{{- $mounts := list -}}
{{- range $mount := $c.volumeMounts }}{{ if ne $mount.name $boot }}{{ $mounts = append $mounts $mount }}{{ end }}{{ end -}}
{{- $_ := set $c "volumeMounts" (append $mounts (dict "name" $boot "mountPath" "/etc/adx-iac" "readOnly" true)) -}}
{{- end -}}
{{- if and (not $network) (or $node (eq $role "coordinator")) -}}
{{- $items := list -}}
{{- range $i := until (int $v.node_identities.capacity) -}}
{{- if $node -}}
{{- range $suffix := list "pem" "key" }}{{ $items = append $items (dict "key" (printf "adx-node-%d.%s" $i $suffix) "path" (printf "adx-node-%d/tls.%s" $i $suffix)) }}{{ end -}}
{{- else -}}
{{- $items = append $items (dict "key" (printf "adx-node-%d.der" $i) "path" (printf "adx-node-%d.der" $i)) -}}
{{- end -}}{{- end -}}
{{- $volume := ternary "node-identity" "node-peers" $node -}}
{{- $_ := set $pod "volumes" (append $pod.volumes (dict "name" $volume "secret" (dict "secretName" (ternary $v.node_identities.private_secret $v.node_identities.public_secret $node) "defaultMode" (ternary 256 292 $node) "items" $items))) -}}
{{- $mount := dict "name" $volume "mountPath" (ternary "/node-identity" "/node-peers" $node) "readOnly" true -}}
{{- if $node }}{{ $_ := set $mount "subPathExpr" "$(POD_NAME)" }}{{ end -}}
{{- $_ := set $c "volumeMounts" (append $c.volumeMounts $mount) -}}
{{- end -}}
{{- if and (eq $role "coordinator") (hasKey $v "checkpoint_reclaimers") -}}
{{- $obsItems := list (dict "key" "AWS_ACCESS_KEY_ID" "path" "AWS_ACCESS_KEY_ID") (dict "key" "AWS_SECRET_ACCESS_KEY" "path" "AWS_SECRET_ACCESS_KEY") -}}
{{- $_ := set $pod "volumes" (append $pod.volumes (dict "name" "obs-credentials" "secret" (dict "secretName" $v.secrets.obs "defaultMode" 256 "items" $obsItems))) -}}
{{- $_ := set $c "volumeMounts" (append $c.volumeMounts (dict "name" "obs-credentials" "mountPath" "/obs-credentials" "readOnly" true)) -}}
{{- range $key := list "AWS_ACCESS_KEY_ID" "AWS_SECRET_ACCESS_KEY" }}{{ $_ := set $c "env" (append $c.env (dict "name" $key "valueFrom" (dict "secretKeyRef" (dict "name" $v.secrets.obs "key" $key)))) }}{{ end -}}
{{- $_ := set $c "env" (concat $c.env (list (dict "name" "AWS_EC2_METADATA_DISABLED" "value" "true") (dict "name" "AWS_VIRTUAL_HOSTED_STYLE_REQUEST" "value" "true"))) -}}
{{- end -}}
{{- if $node -}}
{{- if eq (default "pvc" $v.node.data_storage) "emptyDir" -}}
{{- $_ := unset $spec "volumeClaimTemplates" -}}
{{- $_ := unset $spec "persistentVolumeClaimRetentionPolicy" -}}
{{- $_ := set $pod "volumes" (append $pod.volumes (dict "name" "data" "emptyDir" (dict "sizeLimit" $v.node.pvc_size))) -}}
{{- else -}}
{{- $claim := (first $spec.volumeClaimTemplates).spec -}}
{{- $_ := set $claim.resources.requests "storage" $v.node.pvc_size -}}
{{- $_ := set $claim "storageClassName" $v.node.storage_class -}}
{{- end -}}
{{- if $obs -}}
{{- $obsItems := list (dict "key" "AWS_ACCESS_KEY_ID" "path" "AWS_ACCESS_KEY_ID") (dict "key" "AWS_SECRET_ACCESS_KEY" "path" "AWS_SECRET_ACCESS_KEY") -}}
{{- $_ := set $pod "volumes" (append $pod.volumes (dict "name" "obs-credentials" "secret" (dict "secretName" $v.secrets.obs "defaultMode" 256 "items" $obsItems))) -}}
{{- $_ := set $c "volumeMounts" (append $c.volumeMounts (dict "name" "obs-credentials" "mountPath" "/obs-credentials" "readOnly" true)) -}}
{{- end -}}
{{- if $sfs -}}
{{- $_ := set $pod "volumes" (append $pod.volumes (dict "name" "sfs-workspaces" "persistentVolumeClaim" (dict "claimName" "sfs-workspaces" "readOnly" false))) -}}
{{- $_ := set $c "volumeMounts" (append $c.volumeMounts (dict "name" "sfs-workspaces" "mountPath" $v.node.sfs.mount_path "readOnly" false)) -}}
{{- $annotations := default (dict) $spec.template.metadata.annotations -}}
{{- with $v.node.sfs.share_id }}{{ $_ := set $annotations "adx.sfs-share-id" . }}{{ end -}}
{{- $_ := set $spec.template.metadata "annotations" $annotations -}}
{{- end -}}
{{- end }}
---
{{ $w | toYaml }}
{{- end -}}
{{- if and (eq $base.kind "Service") (eq $base.metadata.name $role) -}}
{{- $service := deepCopy $base -}}{{- $_ := set $service.metadata "namespace" $v.namespace }}
{{- if hasKey (default (dict) $service.metadata.labels) "adx.deployment" }}{{- $_ := set $service.metadata.labels "adx.deployment" $v.namespace }}{{- end }}
---
{{ $service | toYaml }}
{{ end }}{{ end }}
{{- end -}}
