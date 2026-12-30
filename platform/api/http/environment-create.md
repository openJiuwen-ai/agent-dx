# Environment create ownership

Omit the image and rootfs source to use the deployment-owned default rootfs.
The runsc bind profile reserves `/__adx` and `/__adx_init` for read-only
Execd and init mounts on default and custom roots. It rejects overlapping
mounts and managed runtime profiles. Custom roots requiring additional
guest services use the separate EROFS bootstrap. New creates use the deployed Execd.
Authorized restores use the captured version.
On sandboxd, an explicitly selected rootfs skips the built-in profile's
`PATH`. An explicit `env.PATH` sets the request value, subject to a node
override. For an OCI image with no request or node override, sandboxd uses
the image's `PATH` if present and otherwise its runtime template.

The public `env` map rejects keys prefixed with `ADX_`, `EXECD_` or `RRT_`,
except for the application variable `ADX_TOKEN`. Platform settings are injected
after validation. E2B `envVars` reserves all three prefixes without exception.

`preferImagePath=true` asks sandboxd to prefer an OCI image's `PATH` over the
request's value; when the image has no `PATH`, the request remains the fallback.
Omitted or `false` preserves the fresh-create behavior above. `processUser` takes
numeric `uid` and `gid` from 0 through 4294967294 and configures sandboxd's initial
OCI process. Omission preserves its base OCI user; an explicit `{"uid":0,"gid":0}`
selects root. These options do not alter the managed workload's `process.user`,
resolve account names, or change mounted-file ownership. Conch and Supervisor
reject `processUser` and `preferImagePath=true`.

The existing paired `user`/`group` strings also reach sandboxd as numeric UID/GID.
Conch continues to accept account names or decimal IDs; Supervisor rejects the
pair. Do not combine the pair with `processUser`, `inheritEntrypoint`, or
`snapshotId`. For snapshot creation, omitted `preferImagePath` and `processUser`
inherit the captured settings; explicit values, including `false` and `0:0`,
configure the target runtime. The runtime owns restored credentials and restore
compatibility checks.

For a fresh Environment, `"tunnel": {"enabled": true, "maxInflight": 32}`
sets the reverse-tunnel concurrency. It accepts integers from 1 through 64,
defaults to 32, and is stored as an execution option. Out-of-range values are
rejected; the reserved `ADX_TUNNEL_MAX_INFLIGHT` key cannot be supplied through
public `env`. The create response confirms the persisted value in
`tunnel.maxInflight`. A named create that reuses an Environment returns its
existing value; it does not reconfigure the running tunnel. Snapshot restores
inherit the source setting and reject an explicit `maxInflight` override.
Clients can check for `tunnel-concurrency-v1` in the capabilities response.
The SDK uses the confirmed value for both protocol admission and its upstream
HTTP connection pool. Each SSE response occupies a request slot until it ends
or is cancelled. Requests beyond the negotiated limit receive HTTP 429; they
are not added to an unbounded queue. One active TunnelClient serves all
requests in an Environment. Total upstream capacity must account for all
Environments sharing the SDK host and LLM service.

For a fresh Environment with a reverse tunnel, set
`"tunnel": {"enabled": true, "httpTimeoutSeconds": 3600}` to configure Execd's
HTTP response wait. The optional field accepts integer seconds from 1 through
86400. An explicit value takes precedence over the deployment's Execd default;
omission preserves that default (600 seconds without an override). The WebSocket
connection timeout is independent. `ADX_TUNNEL_HTTP_TIMEOUT` remains a reserved
key in the public `env` map. Clients can check for `tunnel-http-timeout-v1`
in `GET /api/environment/v1/capabilities` before submitting a create.

When the running Environment has an explicit tunnel HTTP timeout, the response
includes its confirmed value in `tunnel.httpTimeoutSeconds`. A named create
that reuses an Environment returns the existing setting. Snapshot restore
inherits the captured setting and rejects a request that supplies a new value.

An explicit `process.commands` starts a managed workload independently of OCI
entrypoint inheritance, including on a local EROFS rootfs. Its optional user and
working directory default to the Execd identity and `/`; readiness and healthcheck
probes apply to this workload as usual. No image process metadata file is required.
`inheritEntrypoint=true` remains the option for reading an OCI image's process
metadata, with optional `process` overrides.

`POST /api/environment/v1/environments` returns a confirmed-running result as
JSON inside the normal response envelope, or as the final SSE event:

```json
{"environmentId":"tenant-worker","status":"running","requestId":"create-request","newlyCreated":true}
```

`requestId` identifies the request that created the **current Env**. If R1 created
an Env, CREATE with R2 returns the existing Env with `requestId: R1`. If the Env
is deleted and recreated by R3, replaying R1 returns the current Env with
`requestId: R3`. Takeover to another node preserves the Env's creation request ID.
Error objects and the SSE `accepted` event still identify the incoming request.
A Running result with no creation request ID is malformed and returns an internal
data error instead of a successful response with an empty ID.

The tenant and incoming Request ID identify the retry, not an argument digest.
While its receipt or API cache entry remains valid, changing a valid retry's name
or image does not create a second Environment or change the associated one. A
new request ID for an already Running name also returns that current Environment;
its existing image and execution configuration remain intact. Input validation,
tenant isolation, and ownership checks still apply. A conflicting in-flight
configuration is not permission to mutate a pending creation. These CREATE rules
are separate from argument matching for explicit lifecycle operations.

`newlyCreated` comes from the node's creation result. It is true only when that
logical create confirms a new instance, and false when reusing an existing Env.
A cached response retains its original ownership bit while returning the same
Env creation identity; a replacement Env returns false. Recovery after a lost
response may conservatively return false. The creation request ID alone is not
evidence that this caller owns initialization rollback.

A CREATE that resolves to an existing PAUSED Env is not a resume: a JSON
create responds with HTTP 409 `CONFLICT`, and an SSE create reports the same
error in its `final` event with `errorCode: 409`. The error object carries the
stable `environmentId`, and the retained checkpoint is preserved. The caller
attaches to that ID and resumes explicitly; CREATE never resumes, replaces or
deletes it.

Clients may automatically delete during local initialization rollback only
when `newlyCreated` is exactly boolean true. Reuse, attachment, missing or
malformed ownership must preserve the remote workload and close local clients.
This rule does not restrict explicit deletion or change detached lifetimes.

Successful Request ID receipts are scoped to the tenant and retained in Redis for
600 seconds from their first publication. Replays do not extend that deadline;
Redis and Coordinator restarts preserve it. After expiry, the Request ID alone
no longer identifies an earlier creation. An existing Environment ID still
reuses its current result, even when the receipt points to an older lifetime of
the same name. While the receipt is valid, confirmed absence returns a terminal
result and the caller uses a new request ID to create again. After expiry, the
same request ID may create a new Environment. Receipt expiry does not
delete an Environment or release its resources.

Snapshot-based creation resolves source defaults before applying the same
resource policy as image-based creation. With oversubscription enabled, each
resource uses the explicit limit, then the explicit request, then the saved
effective limit; its new scheduling request is `ceil(limit / ratio)`. Without
oversubscription, omitted/zero requests and limits inherit their respective
saved values, and explicit values remain independent. All results must satisfy
request/limit validation and runtime restore compatibility.
Fresh creation uses one snapshot of the deployment-owned API Server
`oversubscription` policy. See [API Server configuration](../../../gateway/apiserver/README.md#cluster-resource-oversubscription) for the
ConfigMap file reload behavior.
When this section is omitted or `null`, requests and execution limits remain
independent. CPU/memory requests default to 1000 millicores / 2048 MiB, disk
request defaults to zero, and omitted or zero limits follow their requests.
A positive limit below its request is rejected.

An explicit object enables limit-derived requests, including `{}` or an object
with every ratio set to 1. The following rules apply when enabled:

For each of CPU, memory and writable disk, a positive limit is authoritative:
when both request and limit are supplied, the caller's request is ignored. If
only a request is supplied, it becomes the execution limit. The API Server
then sets the scheduling request to `ceil(limit / ratio)` in millicores for CPU
and bytes for memory/disk. Execution limits are preserved. Within the configured object,
omitted ratios default to 1, accept fractional values, and must be finite and at least 1.
Rounding uses the configured ratio's decimal representation: a CPU limit of
1260 millicores with ratio 1.4 reserves exactly 900 millicores.

The public pairs are `cpu` / `cpu_limit` (millicores), `memory` / `mem_limit`
(MiB), and `storageMb` / `storage_limit_mb` (MiB). Omitted or zero CPU/memory
requests and limits select limits of 1000 millicores and 2048 MiB for fresh
creates; omitted disk selects zero. An explicit `storageMb` must remain positive.
For example, limits of 2000 millicores, 1024 MiB and 80 MiB with ratios 4, 2 and 8
reserve 500 millicores, 512 MiB and 10 MiB. This conversion applies before both
central and local-first scheduling, including native snapshot preparation.

This also applies to new Environments created from snapshots, including E2B
sandbox creation. For example, a saved 8000m CPU limit with a 4000m reservation
creates a new 2000m reservation under ratio 4. Existing Environments, retries of
an admitted create and resumes keep their persisted resources. Snapshot image,
runtime and checkpoint compatibility constraints still apply.

The API Server passes its deployment-owned ratios to Coordinator for snapshot
creation. Coordinator resolves the source defaults and consumes the policy before
scheduling or persisting the specification. Deploy API Server and Coordinator
together to use this snapshot resource policy. No SDK argument or public HTTP
field is required.

For a queued or Pending Environment, a retry with the same tenant, Environment
ID and nonempty request ID reuses the first admitted scheduling requests and
execution limits. This also applies when an API Server has a different active
ratio or the retry supplies different valid resource values. Input validation,
authorization and comparison of other specification fields still apply.
Published creations use the existing create replay rules. API Server metrics
report each replica's active policy.

`inheritEntrypoint=true` is a fresh-create option, not a snapshot override.
Combining it with `snapshotId` is rejected with HTTP 400, matching the native
Python SDK. For snapshot restores, omit it or supply `false`: neither disables
the captured image-process metadata. The Coordinator inherits the saved flag
and required rootfs metadata so Execd resumes the original processes without
starting the entrypoint again. Execution-limit overrides above do not permit
changing this captured process geometry.

Internal normalized requests may already carry the inherited flag. A `true`
flag must match a source snapshot with the flag enabled; enabling it for a
snapshot whose flag is `false` is rejected. A `false` protobuf value is treated
as unspecified during inheritance because that field has no presence bit.

Snapshot rootfs and workload probes are captured configuration, not restore
options. Omitted rootfs/readiness/healthcheck fields inherit the source;
explicit internal values must match it (including rootfs `readonly`). A mismatch
returns InvalidArgument. Normalized internal retries with matching values remain
valid. This also preserves rootfs geometry for snapshots without an inherited
entrypoint. Public SDK callers omit these fields when creating from a snapshot.

Restoring does not launch the image entrypoint again. The restored Execd probe
supervisor follows its existing resume protocol: readiness runs for the new
runtime identity, in-flight checks are cancelled and healthcheck failure counts
reset. Adxlet retains the captured probe policy so a subsequent terminal failure
still retires the execution and applies the environment's restart/failover policy.
The native SDK's `wait_entrypoint()` on snapshot or `from_id()` handles discovers
entrypoint state from Execd rather than interpreting omitted create flags as
an explicitly disabled workload. If no managed entrypoint exists, that query
returns an error; it never starts a new process.

Optional `lifecycleHooks` (`prePause` and `postResume`, each with an Exec
command and timeout) and `terminationGracePeriodSeconds` are validated on the
same create path, including snapshot-based creates. Hook commands are direct
argv with the Exec probe bounds; the combined encoded pair is limited to 32768
bytes and timeouts are 1–3600 seconds. Grace accepts 0–3600 seconds and 0
disables graceful termination. Omitted fields remain omitted from normalized
configuration. See the
[lifecycle API](../../../gateway/apiserver/docs/environment-lifecycle-api.md#lifecycle-hooks-and-graceful-termination).
API Server advertises `lifecycle-hooks-v1` from this version onward; the Python
SDK checks it before sending a create that configures `lifecycleHooks` or
`terminationGracePeriodSeconds`, and creates without those fields keep the
existing path. Upgrade API Server, Coordinator, adxlet and Execd before enabling
these fields. New Execd control requests tolerate unknown optional fields, but
old strict Execd still rejects the new Prepare; drain, recreate or migrate
existing old-Execd executions and paused points before enabling them.


## Local mount admission

Every caller-supplied Local mount source is checked before scheduling, in this
order: canonical absolute path, then the Coordinator's `denied_host_paths`, then
the deployment's `allowed_host_paths`. A denied source returns
`PERMISSION_DENIED` even when `allowed_host_paths` contains `*`, and
`create_if_missing` is refused with it, so no directory is created on a denied
path. The check applies to the built mount list, which covers native HTTP
creation, E2B `/v2/sandboxes`, Agent Activator creation, snapshot restore
inheritance and template rendering.

The denied set is maintained through `POST`/`GET`/`DELETE
/api/admin/v1/host-path-denylist` (administrator only) and published to every
API Server as complete frames. Until the first frame arrives admission fails
open, because the Coordinator may still be starting; the served
`adx_apiserver_host_path_policy_revision` is `0` for that window. Clients can
check for `host-path-denylist-v1` in `GET /api/environment/v1/capabilities`.
Details and error semantics are in the [error contract](error-contract.md#host-path-黑名单准入).

A parent-directory mount is not rejected merely because one of its children is
denied: the denylist rejects only a source equal to an entry or beneath it.
Deployments must therefore make `allowed_host_paths` converge on the workspace
leaf directories instead of using `*` or a parent directory as the baseline for
a denylist scenario; otherwise unlisted siblings remain mountable and only the
running lookup/termination loop catches them. Host-path lookup promises that a
mount source equals the queried directory or lies beneath it; querying a child
does not discover a parent-directory mount.

Environments exceeding their workspace quota can be terminated by monitoring
through the reason-carrying delete (`workspace-quota-termination-v1`); a
terminated Environment holds its name and blocks recovery until an explicit
plain delete clears the record. Details are in the
[error contract](error-contract.md#配额终止与自动恢复).

## Caller-prepared Local rootfs

Public creation accepts an absolute path on the execution node when it is a
strict descendant of a directory in the API Server's
`allowed_local_rootfs_dirs` list. The check compares path components. An empty
or omitted list disables caller-provided Local rootfs. Requests outside the
allowed directories return `PERMISSION_DENIED` before scheduling.

With `adxctl` profile-based deployment, add the list to the API Server config:

```yaml
service_overrides:
  apiserver:
    config:
      allowed_local_rootfs_dirs:
        - /var/lib/agentos/local-images/objects
```

Then create the environment with a path beneath that directory:

```json
{"name":"local-tools","rootfs":{"type":"local","path":"/var/lib/agentos/local-images/objects/local-IMAGE_ID/rootfs","runtime":"runsc"},"env":{"IMAGE_VALUE":"prepared"}}
```

The caller prepares and retains this directory or file on every eligible node,
or selects a node that provides it. ADX does not import Docker images for this source.
The API Server checks the requested path. Link resolution happens on the
execution node. Use operator-controlled directories and ensure that symbolic
links beneath them resolve within the approved directory tree on every eligible node.
Conch and Supervisor require image bindings. A request that selects either runtime
with an explicit Local rootfs returns `INVALID_ARGUMENT` before scheduling. This
also applies when the runtime comes from the deployment default.

With runsc, an explicit Local rootfs uses a per-sandbox writable overlay by
default. The host source remains read-only and the overlay uses the configured
sandboxd filestore. Set `rootfs.readonly: true` for a read-only sandbox root.
Other supported runtimes require a read-only Local rootfs.
Writable layer quotas (`storageMb` and `storage_limit_mb`) and runsc GPU allocation
are unavailable with an explicit Local source. Writable workspaces use separate mounts.

Local workload entrypoints are supplied through the existing `process` field;
`inheritEntrypoint=true` is rejected for an explicit Local source. Image metadata
must be resolved by the caller into `env` and, when needed, `process`.

### Agent Golden Catalog references & Delegated Service Auth

Standalone `adx-activator` shares `ADX_ACTIVATOR_SERVICE_TOKEN` with API Server.
- For general tenant Environment, Volume, and Catalog operations when no per-tenant API Key is configured, Activator authenticates with the service token in `x-adx-agent-authorization` paired with the target tenant ID in `x-adx-tenant` (with `%`, spaces, and non-ASCII UTF-8 bytes percent-encoded as `%XX` and visible ASCII otherwise preserved; raw UTF-8 header bytes are also accepted on decode). API Server verifies the shared service secret and validates the decoded tenant ID against the shared 1–256 byte tenant contract before scoping the caller to that non-admin tenant; delegated service auth is rejected on `/api/admin*` and E2B compatibility routes, and rejects duplicate headers or invalid tenant segments (`.`, `..`, `/`, `\`, control characters, or surrounding whitespace).
- For Golden catalog updates (`PUT /api/environment/v1/snapshot-references/{snapshotId}`), Activator sends both its tenant bearer credential (or `x-adx-tenant` under delegated service auth) and `x-adx-agent-authorization`. Acquire and release name the template version or the Binding and Environment. Replay an unknown outcome with the original owner. Independent acquisitions can reuse the same observed revision. Releasing a Binding reference or cancelling its pending admission fences earlier observations. The Catalog returns HTTP 503 with `adx-snapshot-admission-stale: true` when an acquire was rejected before it wrote. The caller rereads the Catalog revision first, then the same Binding allocation, and retries within the original deadline. Agent template names and Binding IDs support up to 512 UTF-8 bytes. Retirement withdraws template recipes and closes new allocations. A committed Binding keeps its reference until cleanup. When the last reference is released, the Catalog marks the retired snapshot for collection. The Coordinator checks execution and artifact holds before reclaiming the bytes.

For a Binding allocation, read the snapshot revision, recheck the pending Binding identity, then send `acquire_binding` with the observed revision. A superseded revision requires a fresh read. Cleanup of an undecided allocation uses `cancel_pending` to fence delayed requests. A definitive unavailable Golden selects cold creation. Transport ambiguity keeps the pending identity for replay.
