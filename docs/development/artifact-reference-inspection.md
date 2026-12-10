# Artifact reference inspection

`CoordinatorService.InspectNode` returns one server stream containing a fixed
inspection view for one node. The request is authenticated as that node and
requires its current live session. The Environment directory comes from task 02's
committed publication and node indexes. Snapshots are indexed by `source_node_id`,
which identifies the capture source; shared Snapshot references protect other
nodes' consumers too.

## Request and response

Send `node_id`, `session_id`, and the last completely received
`references_version` (empty on first contact). Read the returned stream until a
frame carries `complete=true`. The stream owns its fixed view; cancellation or
connection closure releases that view through the normal transport lifetime.

Each frame carries the Coordinator epoch, reference version, reset flag,
`chunk_index`, directory versions and recovery generation. `reference_chunk`
contains consecutive bytes of an `ArtifactReferenceDelta`; `catalog_chunk`
contains consecutive bytes of `NodeInspectionRecords`. Each byte stream uses
chunks of at most 256 KiB, including when a single record exceeds that size.
The old protobuf field numbers are reserved; bytes use fields 14 and 15.

Concatenate and decode both byte streams only after `complete=true`. The shared
`adx_protocol::inspection::Assembly` rejects missing, reordered or mixed chunks.
A reset replaces the reference set; otherwise apply `removed` identities and
`upsert` artifacts to the previously completed set. No changes produces an empty
reference byte stream with `references_reset=false`, not an empty reference set.
The adxlet stages changes in one persistent artifact map and publishes it only
when complete. Stable versions reuse the completed view. Catalog retention and
cleanup membership use that same map. Failure or premature stream end discards
staging buffers and leaves the completed version unchanged.

The stream retains captured Environment owners, session, connection identity,
Coordinator epoch, recovery generation and Redis transport generation. Each
chunk revalidates authority before returning. A new assignment after capture is
permitted; a moved or replaced captured owner requires a fresh inspection.
The stream reuses its latest validated ownership token between chunks, while the
captured directory versions in its responses stay fixed. The final short check
uses a separate ownership revision: ordinary result updates or new assignments
cannot invalidate previously checked owners between validation and publication.
Replacement, removal, invalidation and directory rebuild still fence captured
owners. The ordinary directory revision retains its existing strict meaning.
Diagnostic traces span
the stream through completion, failure or cancellation; routine successful
inspections remain silent, while failures retain an error trace.
The node runs final decoding and reference-map construction on blocking workers.
After construction it checks the observed epoch and the published base again
before swapping views, so CPU work leaves its single-thread event loop available
for reports. The node uses a progress timeout for opening the stream and receiving each
chunk; its heartbeat reporter continues independently. Startup recovery takes the
completed persistent map directly. Typed record conversion and recovery/live
catalog construction run on blocking workers after the existing lifecycle fence.
The existing Vec-based Rust entry builds its input map in that same worker.
Only an actual startup cache sweep materializes the full global retention Vec; local/object
stores process large retention lists in small batches, outside cache locks, while
their asynchronous filesystem work keeps its existing cancellation behavior.
Retired published reference maps are released outside the event loop. Journal assignment checks
also run their record scan on a blocking worker and retain one total timeout
covering reception, decoding and scanning, even when chunks keep arriving.

## Committed indexes and locking

`storage/catalog.rs::publish_values` is the existing task 02 committed Environment
publication entry. It updates reference counts from the previous and next stored
record in the same short catalog publication. Startup/repair builds the index
outside the catalog lock. There is no periodic Environment scan.

`storage/inspection.rs` owns the Snapshot source index, Snapshot ownership index,
node hold membership and their combined reference counts. Snapshot CAS, golden
Snapshot template binding, node invalidation and hold release update these only
after Redis confirms the write. Invalidation installs holds before publishing
Environment removals, preserving references across that handoff.

Snapshot transactions serialize by Snapshot ID; hold transactions serialize by
node. Recovery captures an invalidation revision, reads Redis, and constructs the
complete inventory on a blocking worker. Publication briefly checks that revision,
the transport generation and the number of pending durable writes. Intervening
commits, ambiguous cancellations or another recovery reject that build with
`Unavailable`; the existing recovery path retries. Writers keep progressing during
Redis reads and construction. Sustained Snapshot/hold changes may require repeated
rebuild attempts; recovery completion latency under that load is not established.
Neither Redis waits nor full construction hold an inventory or recovery lock.
A cancelled/ambiguous durable
write or transport replacement makes the inventory unavailable until recovery.
Reads only check readiness and capture committed data. Only an authoritative
rebuild can publish readiness again; a committed result from an obsolete
transport invalidates the cache instead of applying to the replacement view.
Prepared writes that have not submitted a Redis command do not invalidate it.

These checks protect specific uncertainty boundaries: an unconfirmed write may
have reached Redis, transport replacement may restore an older durable view, and
a session or epoch change can retire the requesting node's authority. In those
cases the index is unavailable until authoritative recovery. Chunk sequencing and
stable metadata prevent partial or mixed views from becoming cleanup authority.

The two committed reference views are captured together under the short
inventory-to-publication lock order, preventing a reference handoff between
sources from appearing as an empty set. Both reference indexes use persistent
ordered maps. Stable reads clone an `Arc`;
a changed reference copies only tree paths for affected identities. Counts retain
the existing conservative `(storage, location)` identity, including unscoped
aliases; local artifacts participate in deletion exclusion but are not sent in
the shared reference set. Counts track the currently referenced `(size, scope)`
variants for each identity. The published representative has the greatest current
size and a still-referenced scope. Removing the last owner of that variant falls
back to the remaining maximum and advances the reference version. Equal-size
representatives are reused while still referenced. Each index retains at most 4096 changed identities and
4 MiB of identity strings. A history gap triggers a full sync. Versions include
the epoch and unique index revisions, so rebuilding cannot reuse a prior view's
identity. Full/delta encoding happens outside State and inventory; concurrent
readers of the same version and base reuse one encoded result. The encoding cache
retains at most four results; active streams pin their own shared bytes.

## GC and subsequent tasks

`Session::artifact_reference_status(artifact, deleting_snapshot)` returns
`ArtifactReferenceStatus { version, referenced }` for a complete committed view.
`Unavailable` means unknown, never unreferenced. `deleting_snapshot` may exclude
only that collectable Snapshot's own reference. Other Snapshots, Environments and
execution holds remain counted, regardless of source node.

Task 05 may use this query to select candidates. Physical deletion must still use
`claim_artifact_deletion`: it takes the existing artifact exclusion guard,
revalidates current references and epoch, and retains that guard through physical
deletion and inventory acknowledgement. The view version alone is not deletion
authority. Storage-only sessions without an initialized inventory retain the
existing authoritative Redis fallback. GC scheduling and execution are unchanged.

Task 06 compares `node_directory_version` and `snapshot_directory_version`
with the Coordinator epoch and `recovery_generation`, independently from
`references_version`. Only changes to that source node's Snapshot records advance
its Snapshot version. A complete stream carries the captured directory versions;
a subsequent inspection detects records created after that capture. Task 08 continues using its own metrics module; this change
adds no metrics refresh logic or alternate Environment publication path.

All internal producers, consumers and test peers must use this protocol together.
There is no mixed-version rolling-upgrade adapter. This change does not modify
SDK APIs or SDK versions.

## Validation boundary

The regression suites include 100,000-reference and 100,000-Snapshot/hold fixtures,
encoded reference sets and skewed node directories larger than 64 MiB, version
reuse, cross-owner retention, interrupted/mixed chunks, inventory cancellation,
and heartbeats during a blocked chunk, stream cancellation releasing captured owners,
and bounded journal lookup deadlines. These are simulated scale and local
component tests. They do not establish real 1,000-node capacity or cluster SLOs.
