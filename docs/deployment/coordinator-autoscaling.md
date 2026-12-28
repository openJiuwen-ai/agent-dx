# Coordinator autoscaling HTTP

Coordinator provides the external autoscaling controller with an optional HTTP
management listener. Configure `autoscaling_listen` in the Coordinator service:

```json
{"autoscaling_listen": "127.0.0.1:19092"}
```

Omitting the field disables this listener. The listener uses plain HTTP and
performs no authentication or authorization checks. The configured address is
its direct management entrypoint; examples bind loopback. Internal component
RPC retains its configured transport security.

[OpenAPI contract](../../platform/api/openapi/autoscaling.yaml)

The same isolated listener supports [node-upgrade management](../../platform/api/http/node-upgrades.md).
Scheduling pause remains separate from execution fencing and strict empty evidence.

## Requests

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/global-scheduler/scheduling_queue` | Observe requests waiting for central scheduling |
| POST | `/global-scheduler/node/localschedulingstatus?node_id=NODE` | Persist administrative scheduling pause |
| DELETE | `/global-scheduler/node/localschedulingstatus?node_id=NODE` | Remove administrative scheduling pause |
| GET | `/instance-manager/query-tenant-instances` | Query authoritative Environment ownership |

```bash
curl --fail --silent --show-error \
  'http://127.0.0.1:19092/global-scheduler/scheduling_queue'
curl --fail --silent --show-error --request POST \
  'http://127.0.0.1:19092/global-scheduler/node/localschedulingstatus?node_id=node-a'
curl --fail --silent --show-error \
  'http://127.0.0.1:19092/instance-manager/query-tenant-instances?node_id=node-a&page=1&page_size=100'
```

All responses use ordinary JSON. Query values must be URL encoded. Unknown
routes return 404. Invalid, blank or duplicate query parameters return 400;
unknown Environment-query parameters also return 400. A missing node returns
404. Unavailable authoritative state returns 503. Scheduling writes also return
503 when Redis is unavailable.
Timeouts return 504 when a response can still be delivered. Errors have the form
`{"error":{"code":"...","message":"..."}}`. A lost write response does not
prove that the scheduling change failed; query the node again.

## Scheduling queue

The response contains `count` and `instanceInfos`. Each entry has `instanceID`,
`requestID` (both the Environment ID), `resources`, `enqueueTimeMs` and
`waitDurationMs`, plus `schedulingRequirements.runtimeClass`. The runtime class
is the resolved value in the queued Environment specification, including defaults
or snapshot inheritance. A candidate node must report that runtime in its
supported runtime classes. Values are open strings, such as `runc`, `runsc`,
`firecracker` or `kata`; matching runtime alone does not establish that a node
satisfies every scheduling constraint.

Times are decimal millisecond strings. Resource strings use
`cpu` in millicores (`1000m`), `memory` and `Disk` in MiB (`1024Mi`), and optional
`GPU`/`NPU` card totals. Device models and other placement constraints are omitted.

Coordinator returns at most 10,000 waiting requests, ordered by enqueue time and
ID. `count` is the returned entry count, not the complete backlog size. Assigned
requests leave this queue before runtime startup completes. The waiting queue
is in memory; an empty result after restart is not a durable demand history.

## Node scheduling pause

POST returns `{"status":"evicting","message":"success"}`. DELETE returns
`{"status":"normal","message":"success"}`. These responses describe the
requested administrative state. DELETE does not override pressure, expired
heartbeats or reconciliation admission.

Administrative pause survives heartbeats and process restarts on the same host.
Adxlet reports a valid Linux DMI product UUID as the reserved
`ADX_NODE_HOST_UUID` registration label. A new session with a different known
host UUID under the same node ID clears the previous host's administrative pause.
If either host UUID is unavailable or both UUIDs are equal, Coordinator
preserves the existing pause.
An upgrade task keeps its own pause until it releases the node. The normal
heartbeat and reconciliation checks still govern admission.

The identity check requires firmware or a hypervisor that supplies a unique
SMBIOS product UUID and a Linux kernel that exposes it at
`/sys/class/dmi/id/product_uuid`. The Linux package architecture (amd64 or arm64)
does not by itself guarantee availability. An adxlet container must see the
worker host's DMI sysfs entry and have permission to read it; Linux normally
exposes this file with mode `0400`. Check visibility and permissions from the
same execution context as adxlet before relying on automatic pause reset.

On Linux amd64 ECS, validation confirmed that the worker container reads the
same UUID as kubelet and that sampled ECS instances have distinct UUIDs. A
historical node-name reuse had a different ECS provider ID and UUID. The Redis
regression tests cover an adxlet process restart and replacement with a
different UUID. Guest reboot persistence depends on the firmware or hypervisor
and should be qualified for each deployment; the ECS tests did not reboot a VM.

If the file is unreadable or its value is malformed or a placeholder, adxlet
logs `worker host UUID unavailable` at startup and registers without the
label. On a new session whose pause is retained, Coordinator logs
`host_identity_unavailable` or `host_uuid_unchanged`. The latter can mean a
restart of the same host or duplicate UUIDs. Use the infrastructure instance ID
to distinguish them. After independently confirming the current instance is a
replacement and has no intentional maintenance pause, use the existing DELETE
endpoint above for that node and verify its `accepting_allocations` status with
the Environment query. Fix unreadable sysfs or duplicate firmware identity
before expecting automatic pause reset on future replacements.

New central allocations and local-first ownership claims exclude the paused
node. Manual resume and traffic-triggered
wake wait while the original node is administratively paused; removing the pause
allows the existing pending demand to proceed. Existing Running Environments
continue serving traffic.

The durable pause also advances the ownership claim fence atomically. A delayed
claim prepared while the node was open must recheck admission before assigning it.

Pause does not cancel allocations or lifecycle operations already accepted before
the pause. These may finish afterward. It does not migrate or delete existing
Environments and does not report drain completion. An autoscaler must inspect
existing ownership and finish its Environment handling policy before removing
the node. Local-only recovery data is allowed to be lost when a node is removed;
subsequent recovery requiring those bytes can fail.

## Environment query

Ownership queries use the committed in-memory publication snapshot. The last
committed view can be served during a Redis outage while the scheduler and
catalog still consider it authoritative. The query returns 503 while either
requires recovery.
When querying a specific paused node, the response also includes accepted local
and central assignments in memory awaiting their first published result.
An unconfirmed ownership write or conflicting assignment for that node returns
HTTP 503. Keep the worker and repeat the query. Read `count` from a fresh
unfiltered node response when checking for zero Sandboxes. Its `revision` tracks
the committed catalog and does not version memory-only reservations.

| Query parameter | Contract |
| --- | --- |
| `node_id` | Optional exact authoritative Assignment node ID |
| `tenant_id` | Optional exact tenant ID; omit to query all tenants |
| `instance_id` | Optional exact Environment ID; combines with the other filters |
| `page` | One-based page number, default 1 |
| `page_size` | Page length, default 100, valid range 1–1000 |

Filters are applied before pagination. `tenant_id=system` filters the literal
`system` tenant. Results are sorted by Environment ID. `count` is the total
number matching all filters in this request's committed publication snapshot;
`instanceInfos` is the requested page. A page beyond the end is empty while
`count` remains the matching total. `epoch` and `revision` identify the observed
Coordinator session and control snapshot. Pages are separate observations, not
a retained cross-request snapshot; recheck ownership before node removal.

Example response (illustrative):

```json
{
  "count": 1,
  "instanceInfos": [
    {
      "instanceID": "tenant-task",
      "tenant_id": "tenant",
      "node_id": "node-a",
      "generation": 7,
      "revision": 0,
      "status": "pending",
      "resources_held": true,
      "invalidated": false,
      "restart_pending": false,
      "resume_pending": false,
      "recovery_pending": false
    }
  ],
  "epoch": 1,
  "revision": 42,
  "node": {
    "node_id": "node-a",
    "scheduling_paused": true,
    "accepting_allocations": false,
    "admission_blockers": ["administrative_pause", "disk_overcommit"],
    "admission_session_id": "boot-a",
    "admission_heartbeat_age_millis": 1200
  }
}
```

Reserved ownership with no node result is included as `pending`, revision 0.
Starting, Running, Pausing, Paused, Resuming, Deleting and Failed records remain
visible. Deleted records without held resources are omitted. `resources_held`
includes pending recovery reservations; `status` alone does not determine
capacity release. The response excludes execution environment variables and
checkpoint credentials.

The Coordinator cancels failed ordinary Create requests that are still queued
during scheduler recovery. A short delivery failure can be retried with the same
assignment within the original Create deadline. When Create terminates with a
failure, the Coordinator attempts to withdraw its unpublished central assignment
immediately, serialized with Commit for that Environment. It adopts a durable
result if present or withdraws the same pending assignment after an authoritative
miss. A busy publication lock or read failure defers withdrawal to a later pass.
A result journaled only at the worker has the Create response window to publish
before withdrawal is eligible.

Withdrawal prevents the old assignment from publishing a result. The worker
cleans up a retired execution when it reconciles against the authoritative
catalog. The scheduling reservation can be released before physical cleanup,
including while the original worker is offline. The worker removes any remaining
execution when reconciliation resumes. Central recovery processes at most four
failed reservations per pass, independently of node health maintenance.
Local claims, volumes and snapshot restores have their own expiry and
ownership checks.

With `node_id`, `node.scheduling_paused` includes both operator and upgrade-task
pauses. `administrative_pause` identifies an operator pause; `upgrading` can
come from the persisted task pause or the worker. Both reasons can apply.
The node reports effective admission using recorded capacity admission, the
registered session, the live heartbeat, and reconciliation state. For rejecting nodes, `admission_blockers` describes
the decision. For example, `disk_pressure` and `memory_pressure` come from
the worker's pressure gate, and `disk_overcommit` is a separate capacity
check. During reconciliation, the worker reports the reconciliation gate and
skips sampling other admission gates that require locks. Outside reconciliation,
a stopping worker reports `stopping` before inspecting upgrade state. When a
lifecycle gate already blocks admission, the worker includes resource blockers
only if it can read the ledger immediately. A worker blocker is included only
when the heartbeat is fresh and matches the registered session and sequence.
`admission_session_id` and `admission_heartbeat_age_millis` identify that
heartbeat when available. A refusal without a known cause includes
`unknown`, for example when an older worker omits its blocker list.
Releasing an operator or upgrade pause restores admission only with a fresh,
matching heartbeat that confirms the worker accepts allocations. A worker still
reporting a blocker stays unavailable until it reports recovery.

Without a node filter, `node` is omitted. Use the Environment ownership
records to establish whether the node is empty, including Paused Environments
whose execution resources are released.

## Validation

The `on_demand` integration tests exercise the direct HTTP listener, storage
queries, pagination, parameter errors, Redis failure, and manual/traffic wake
under administrative pause. The `rpc` local-first pause regression checks that a
new create reaching a paused node starts on another node. They use real Redis
and local RPC with controlled runtime fixtures; they do not establish deployed
cluster or sandboxd readiness.

The targeted real-runtime driver is `ADX_FC_SUITE=autoscaling` with
`build/e2e/firecracker/transfer.py`. It exercises two Firecracker backends in
separate network namespaces on one KVM host, the installed SDK and the direct
Coordinator management listener. See [runtime acceptance](../../build/e2e/firecracker/README.md)
for the six required cases and strict evidence contract. This targeted suite is
separate from the complete platform profile.

On 2026-10-14, the targeted suite passed all six cases on the local ARM64 KVM
host using the uncommitted autoscaling worktree based on `8f88ebffec85`. Both
central and local-first queued creates completed after unpause; local claim
execution was observed. Manual resume and forwarded HTTP wake each remained
blocked for over three seconds with no physical VM, then preserved the guest
PID and file after unpause. Final authoritative ownership, both backend
inventories and MinIO business-object inventory were empty. The run used
1000m CPU / 128 MiB per instance and a 120-second node RPC budget. Evidence is
under `out/autoscaling/e2e/evidence-04/`; this establishes the targeted local
suite only.
