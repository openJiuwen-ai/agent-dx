{{- define "adx.dependency" -}}
{{- $v := .config -}}
{{- $base := .deployment -}}
{{- $w := deepCopy $base -}}
{{- $name := $w.metadata.name -}}
{{- $params := index $v.managed_dependencies $name -}}
{{- if $params.enabled -}}
{{- $_ := set $w.metadata "namespace" $v.namespace -}}
{{- $pod := $w.spec.template.spec -}}
{{- $_ := set $pod "imagePullSecrets" (list (dict "name" $v.secrets.registry)) -}}
{{- $c := first $pod.containers -}}
{{- $_ := set $c "image" $params.image -}}
{{- $_ := set $c "resources" $params.resources -}}
{{- if eq (default "pvc" $params.data_storage) "emptyDir" -}}
{{- range $vol := $pod.volumes }}{{ if eq $vol.name "data" }}{{ $_ := unset $vol "persistentVolumeClaim" }}{{ $_ := set $vol "emptyDir" (dict) }}{{ end }}{{ end -}}
{{- end -}}
{{- if default false $params.use_image_entrypoint }}{{ $_ := unset $c "command" }}{{ end -}}
{{- if hasKey $params "notify_keyspace_events" }}{{ $_ := set $c "args" (concat $c.args (list "--notify-keyspace-events" $params.notify_keyspace_events)) }}{{ end -}}
{{- range $vol := $pod.volumes }}{{ if hasKey $vol "secret" }}{{ $_ := set $vol.secret "secretName" $params.secret }}{{ end }}{{ end -}}
---
{{ $w | toYaml }}
{{- if ne (default "pvc" $params.data_storage) "emptyDir" }}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: {{ $name }}-data
  namespace: {{ $v.namespace }}
  annotations:
    helm.sh/resource-policy: keep
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: {{ $params.storage_class }}
  resources:
    requests:
      storage: {{ $params.pvc_size }}
{{- end }}
---
apiVersion: v1
kind: Service
metadata:
  name: {{ $name }}
  namespace: {{ $v.namespace }}
spec:
  selector: {app: {{ $name }}}
  ports:
    - port: 6379
      targetPort: 6379
{{- end -}}
{{- end -}}
