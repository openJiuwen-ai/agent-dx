# Scheduling rules

`adx-scheduling` contains read-only Filter/Score rules and their composition. It uses `adx-core` contracts and `im` persistent collections. Global chooses a Shard by round robin for ordinary creates and by eligible candidate scores for Snapshot-based creates; Shard selects nodes and reserves resources; Adxlet performs final local admission.

## Modules and static registration

| Module | Responsibility |
|---|---|
| `adx-core/src/scheduling.rs` | Typed selectors, hard/soft policies, device inventories, card allocations and DeviceLedger |
| `src/lib.rs` | Filter/Score interfaces, immutable cluster snapshot, profile validation, weighted selection |
| `src/plugins.rs` | NodeAvailable, ResourceFit, ResourceBalance(Pack/Spread) |
| `src/groups.rs` | Public node/Environment condition groups, reverse anti-affinity, weighted/ordered preferences |
| `src/constraints.rs` | InlineAccessFit, RuntimeFit, DeviceFit, NodeAffinity, EnvironmentAffinity, Topology; NodePreference, EnvironmentPreference, TopologyPreference |
| `coordinator/src/shard.rs` | Queue ownership, framework call, atomic scalar/card reservation and release |
| `adxlet` | Fresh inventory check, local scalar/card reservation, sandboxd device mapping and confirmed cleanup |

Default filters, in order: `node-available → resource-fit → inline-access-fit → runtime-fit → device-fit → node-affinity → placement-groups → environment-affinity → topology-spread`. These hard filters apply to every profile. Default scores: placement-group preference, resource balance, node preference, Environment preference and topology preference, each with weight 1.

`inline-access-fit` accepts an Environment without `access` or `policyAccess` on any node. An Environment with inline `access` requires a node advertising the requested class in `ADX_INLINE_ACCESS`; one with `policyAccess` requires the requested class in `ADX_EGRESS_ACCESS`. The two labels are distinct so a mixed-version cluster never schedules a policy-managed Environment onto a legacy node that would ignore the field; the Coordinator exposes `inline-access-v1` and `egress-policy-access-v1`, and create admission refuses the request before queuing when no registered node satisfies the matching capability. Adxlet lists only available classes reporting `selective_egress_v1` while Relay has a live Egress listener and bindings have been replayed, and replaces both reserved labels at registration. For example, `v1:runc,runsc` allows either class, while legacy `v1` means runsc alone. Upgrade Coordinator and API Server before adxlet so they understand scoped reports. Node-supplied labels cannot impersonate them because Adxlet replaces the reserved labels at registration. Requests with and without `access` share the same candidate ranking. The Shard checks the current runtime capability when choosing from that ranking, including any preferred image peer. Environments with `access` or `policyAccess` are excluded from aggregation reuse (`Framework::supports_aggregation`) so they are never folded into an existing ordinary Environment.

`Coordinator::new(shard_count, placement)` installs that profile. `Framework::new(additional_filters, weighted_scores)` / `Coordinator::with_framework` allow static Rust composition. Only eligible candidates are scored. Scores must be in `0..=MAX_SCORE` (3,000,000). Higher weighted sums win; ties use ascending node ID. Empty scoring configuration uses node ID and therefore disables soft preferences. Invalid names/weights/scores are rejected. Plugins must not mutate reservations or perform blocking network requests. Errors preserve queued work and do not consume capacity.

## GPU/NPU whole cards

Requests carry kind (`gpu`/`npu`), optional exact model and positive whole-card count. The node inventory supplies kind, model, node-local u32 ID and health. IDs are unique within a kind, so GPU 0 and NPU 0 are distinct cards. No fractional allocation, sharing or virtual partitions are modeled.

Model-specific requests are matched before wildcard requests; a wildcard cannot consume the only card satisfying a narrower request. Card selection is deterministic by kind/ID. Shard commits CPU/memory/disk and concrete cards together. Pending starts already consume cards. Inventory refresh does not erase reservations, including reservations of cards that temporarily disappear or become unhealthy. Release requires the matching assignment generation and confirmed lifecycle cleanup.

Assignment carries the concrete IDs/model. Adxlet checks the assignment against the request and fresh local inventory, reserves locally, and forwards IDs grouped as `gpu`/`npu` in sandboxd `StartRequest.xpu_allocations`. Failed starts retain all reservations until cleanup succeeds. CPU-only Environments do not require an accelerator inventory; accelerator requests require a nonexpired inventory supplied through `update_devices`.

## Node and Environment affinity

Selectors support exact labels and In/NotIn/Exists/DoesNotExist/Gt/Lt expressions. All expressions within a selector are AND. Required node selectors form OR alternatives; empty required-node policy means unrestricted. NotIn matches a missing label; numeric comparisons require a valid integer node value and exactly one integer operand.

Required Environment affinity terms are AND: each needs a matching peer in the candidate's topology value. A self-affine group can bootstrap a term only when no existing matching peer exists anywhere and the incoming Environment itself matches it. Required anti-affinity rejects matching peers in the candidate's topology value. Hard terms reject missing topology labels. Existing peers' hard anti-affinity also constrains incoming requests, even when the newcomer has no anti-affinity policy.

Peer selectors default to the same tenant. An explicit tenant list targets those tenants; request authorization for cross-tenant policy belongs at API admission. Soft node and peer preferences are weighted, normalized scores. Soft anti-affinity awards matching nodes without conflicting peers, with zero reward for missing topology labels. These are scheduling-time rules: label changes do not evict running Environments.

### Custom rootfs image affinity

Both Pack and Spread enable this preference by default. Set `image_affinity`
to `false` in the Coordinator config to disable it. On upgrade, Spread may
concentrate same-image requests on fewer nodes. For a fresh create, the
selected Shard gives a node with a same-tenant
Environment using the exact same custom image reference a single 300,000 point
placement-group bonus (10% of the resource score range). The number of matching
peers does not increase it. Explicit user preferences take precedence and all
hard filters still apply. Resource imbalance can outweigh the bonus.

The existing Environment label index also stores the effective custom image as
an internal label scoped to the Shard of the assignment. User labels retain their
cluster-wide scope. User selectors cannot set or match the image label. Each exact
label groups Environment IDs by node, so a same-node preference can check node
membership directly. Each node uses a persistent ordered set of IDs, so a write
while an older snapshot is held copies only the changed tree path. Reservations
are visible before startup. Placement, retry, release and restore update the same
index. No registry access or persisted fields are needed.
It cannot detect cached layers after the last assignment is released or guarantee
a cache hit for a mutable tag. Local, S3 and deployment-default rootfs sources,
Snapshot and recovery selection, ordinary Shard rotation and LocalFirst admission
keep their existing behavior.

With affinity on, the candidate cache shares resource rankings across
image URLs and tenants while retaining runtime, custom-rootfs and bootstrap
checks. With affinity off, the image stays in the key. Selection compares
the highest eligible base score with the best eligible peer plus the fixed bonus.
When a Shard has more than 16 matching nodes, a free cache slot can hold a
tenant/image-specific ranking updated through the existing node mutation journal.
For a shared ranking, the Shard walks the remaining ranked nodes and the
same-image nodes in ID order together. It skips membership checks outside
the remaining range of peer IDs. The first eligible peer in the ranking
wins among peers. The ID lookup can also stop when an eligible peer reaches
the current rank's score, since later IDs lose ties. The search ends when
either list runs out.
Full evaluation uses the same bonus through the existing placement-group score.

## Topology spread

Each spread term defines a topology key, same-tenant Environment selector, positive `max_skew`, positive `min_domains`, and DoNotSchedule or ScheduleAnyway.

Eligible topology values come from available nodes matching the request's required node affinity. Free resources and free cards do not change topology-domain eligibility. Counts include matching allocated Environments, including pending starts, using current node topology labels. Hard spread checks the candidate count after placement minus the global minimum against max_skew. When eligible values are fewer than min_domains, the minimum is zero. A missing candidate topology label fails the hard check. Multiple hard constraints are AND.

ScheduleAnyway prefers less-populated values but does not reject placement for skew; missing topology labels receive zero score. The default profile combines this preference with other scores, rather than claiming it overrides every other preference.

Coordinator incrementally publishes a coherent snapshot across all embedded Shards. Each round records the initial revision. Each reservation updates the view before the next request. Existing snapshot readers retain their immutable view. Peer and spread checks see all recorded assignments. Each Shard makes the final node selection and reservation. The waiting queue is memory-only and is not restored after restart. Coordinator restores persisted assignments and ledger occupancy from Redis before node reconciliation and new admission.

Snapshot-based creates default to a source-node soft preference for shared storage unless the caller supplies placement rules. Local-only artifacts retain a hard source-node requirement. Before enqueueing a Snapshot create, Global evaluates eligible candidates across Shards using the same filters, scores and held reservations as final selection. If a queued Snapshot no longer fits its Shard, Global transfers it to another eligible Shard, retaining its Environment identity, original queue deadline and rejected-node exclusions. All-full queues sleep until scheduling state changes. Ordinary image creates retain round-robin Shard selection. Source preference is a cache hint; it neither reserves source capacity in advance nor promises cached bytes are still present.

## Contract and configuration

`environment_types.proto` carries typed policies, node labels/inventory and concrete allocations. Rust conversions reject unknown enums, missing constraint submessages, invalid selectors and duplicate allocations. The policy is available through Rust and internal gRPC contracts. Service configuration, resource sources and public HTTP node/Environment placement are wired outside this library; see [public placement](../../../docs/testing/http-node-placement.md). Public HTTP does not expose this internal topology-spread schema. Physical GPU/NPU execution remains unverified.

Example `EnvironmentSpec.scheduling` JSON representation (the protobuf fields model the same structure):

```json
{
  "labels": {"app": "worker"},
  "devices": [{"kind": "gpu", "model": "model-a", "count": 1}],
  "required_node": [{"match_labels": {"pool": "accelerated"}}],
  "preferred_node": [{"selector": {"match_labels": {"storage": "local"}}, "weight": 10}],
  "required_anti_affinity": [{"selector": {"match_labels": {"app": "worker"}}, "topology_key": "host", "tenants": []}],
  "topology_spread": [{"selector": {"match_labels": {"app": "worker"}}, "topology_key": "zone", "max_skew": 1, "min_domains": 2, "when_unsatisfiable": "DoNotSchedule"}]
}
```

Nodes supply the corresponding pool/storage/host/zone labels. `labels` on the Environment are peer/spread labels; they are distinct from node labels.

Validation covers models, healthy inventory, exclusivity and release, local admission/failed cleanup, hard/soft affinity, self-bootstrap, reverse anti-affinity, tenant scope, cross-Shard snapshots, hard/soft spread, invalid policies, typed protobuf round trips and the actual UDS gRPC adapter's device payload. Tests use synthetic inventories and a sandboxd protocol fixture; physical GPU/NPU execution and full-platform Buildkite E2E are separate validation gates.

## Scheduling hot path

The migrated optimizations are documented with baseline provenance, configuration, event-loop integration, tests and measurements in [scheduling performance](../../../docs/testing/scheduling-performance.md).

- `snapshot.rs`: persistent node/Environment maps, tenant/label indexes and reverse anti-affinity membership. Snapshot fields are read-only to callers; `update_node/place/remove` update the indexes together. Holding an old snapshot does not expose later changes.
- `query.rs`: prepare peer queries once per request, using the narrowest exact-label/tenant index and evaluating remaining selector expressions. Plugins share the prepared view across candidates.
- `coordinator/src/journal.rs`: bounded node-mutation sequence; caches read only the new suffix, refresh absolute reservation values and rebuild on overflow.
- `coordinator/src/shard.rs`: semantic computation groups and ranked candidate reuse. After a reservation/release/update, re-evaluate changed nodes and reposition their scores, including Spread. The key includes CPU, memory, disk, device requests, required and preferred node selectors and node placement groups. Environment labels alone do not split rankings. Explicit peer rules, topology spread, reverse hard anti-affinity, the recovery marker and unknown plugin profiles require per-request evaluation.
- `coordinator/src/queue.rs`: ordered priority/FIFO trees per tenant, round-robin across tenants, retained tickets for deferred requests. No full backlog drain on each assignment.

These changes do not add distributed queues or persistence. The event-loop API is `take_ready_shard` + `schedule_round`; `RoundOutcome.error` can coexist with successful assignments, which the caller must still dispatch. Topology expansion is outside this optimization iteration.

## Queue-expiry diagnostics

`Framework::rejections` evaluates hard filters on a read-only candidate and
reports every failed filter; it does not score, allocate, or change selection.
Scalar non-fit is split into CPU, memory and disk reasons. Coordinator combines
these results under its scheduling lock with the same reservation ledgers used
for placement. Diagnostics are evaluated on queue expiry, outside the normal
selection hot path. Rejection counts can overlap, and capacity maxima do not
imply a jointly feasible node. See the [HTTP error contract](../../api/http/error-contract.md#调度队列到期)
for cancellation, retry and public diagnostic semantics.
