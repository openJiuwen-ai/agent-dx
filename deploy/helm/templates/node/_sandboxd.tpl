{{- define "adx.runtime.sandboxdConfig" -}}
rootDir = "/work/sandboxd/root"
storeDir = "/work/sandboxd/store"
[plugin.network]
ip_range = {{ .node.sandbox_gateway_cidr | toJson }}
nat_backend = "iptables"
enable_local_dnat = true
enable_network_acl = {{ dig "enabled" true .sandbox_network }}
[plugin.resource]
disable_cgroup = false
cpu_limit_mode = "quota"
cgroup_cache_size = 1
interface_cache_size = 2
cgroup_root_name = {{ printf "/%s" .namespace | toJson }}
max_instance_num = {{ .node.max_sandboxes }}
pids_max = 512
[plugin.runtime]
image_lib_dir = "/work/sandboxd/images"
filestore_dir = "/work/sandboxd/filestore"
filestore_dir_size = {{ .node.filestore_size | toJson }}
loop_device_dir = "/dev"
overlay_tmpfs_size = {{ .node.sandbox_rootfs_size | toJson }}
resolv_conf_path = "/work/resolv.conf"
[plugin.runtime.runsc]
platform = "systrap"
{{- if .node.demand_restore }}
lazy_demand_only = true
restore_map_unit = 65536
{{- end }}
{{- with .node.runsc_history }}
[plugin.runtime.runsc.history]
{{- range $digest, $path := . }}
{{ $digest | toJson }} = {{ $path | toJson }}
{{- end }}
{{- end }}
[plugin.runtime.basic_spec]
runsc = "/etc/adx-iac/runsc-base-spec.json"
[plugin.runtime.runtime_binary]
runsc = {{ dig "checkpoint_runtime_binaries" "runsc" "/opt/adx/backend/runsc" .node | toJson }}
[plugin.image]
root = "/work/sandboxd/image_manager/data"
oss_template = "/work/sandboxd/oss.json"
nydus_template = "/work/sandboxd/registry.json"
nydus_suffix = "_nydus_v3"
oss_auths_path = "/work/sandboxd/oss_auths.json"
registry_auths_path = "/registry/.dockerconfigjson"
cgroup_memory_limit = "0"
{{- with .node.oci_zero_ref_ttl }}
oci_zero_ref_ttl = {{ . | toJson }}
{{- end }}
{{- end }}
