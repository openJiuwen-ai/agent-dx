# Artifact reference inspection

`CoordinatorService.InspectNode` returns a fixed inspection transfer for one node.
The request is authenticated as that node and requires its current live session.
The Environment directory comes from the committed publication and node indexes.
Snapshots are indexed by `source_node_id`, which identifies the capture source;
a shared Snapshot remains a reference for every node, including other consumers.

## Request and response

Start with `node_id`, `session_id`, the last completely received
`references_version` (empty on first contact), empty `transfer_id` and `page=0`.
For each continuation, send the returned `transfer_id` and the next page number.
Retain the original `references_version` throughout that transfer.

Each response carries the Coordinator epoch, reference version, reset flag,
transfer ID, page number and `complete`. `reference_chunk` contains consecutive
bytes of an `ArtifactReferenceDelta`. `catalog_chunk` contains consecutive bytes
of `NodeInspectionRecords`. Each byte stream uses chunks of at most 256 KiB.
A small node directory uses the response's `records`/`snapshots` fields instead.
This also allows a single large record to cross page boundaries.

Concatenate and decode both streams only after `complete=true`. The shared
`adx_protocol::inspection::Assembly` rejects missing, reordered or mixed pages.
A reset replaces the reference set; otherwise apply `removed` identities and
`upsert` artifacts to the previously completed set. No changes produces an empty
reference byte stream with `references_reset=false`, not an empty reference set.
The adxlet stages changes in persistent ordered maps/sets and publishes only a
complete view. Stable periodic comparisons reuse the completed set without
rebuilding all artifact keys. Failure or cancellation discards the staging buffers.

Transfers retain the captured Environment owners, session, connection identity,
Coordinator epoch, recovery generation and Redis transport generation. Each page
revalidates these before returning authority. A new assignment after capture is
permitted; a moved or replaced captured owner requires a restart. An unfinished
transfer expires after 60 seconds without a continuation; active slow transfers
renew that idle timeout. Restart from page zero after `Aborted` or an
authority precondition failure; the node reporter continues independently.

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
node. They share a read barrier only against inventory recovery. Neither waits
for Redis with the committed inventory mutex held. A cancelled/ambiguous durable
write or transport replacement makes the inventory unavailable until recovery.
Prepared writes that have not submitted a Redis command do not invalidate it.

The two committed reference views are captured together under the short
inventory-to-publication lock order, preventing a reference handoff between
sources from appearing as an empty set. Both reference indexes use persistent
ordered maps. Stable reads clone an `Arc`;
a changed reference copies only tree paths for affected identities. Counts retain
the existing conservative `(storage, location)` identity, including unscoped
aliases; local artifacts participate in deletion exclusion but are not sent in
the shared reference set. Each index retains at most 4096 changed identities and
4 MiB of identity strings. A history gap triggers a full sync. Versions include
the epoch and unique index revisions, so rebuilding cannot reuse a prior view's
identity. Full/delta encoding happens outside State and inventory; concurrent
readers of the same version and base reuse one encoded result. The encoding cache
retains at most four results; active transfers pin their own shared bytes.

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
its Snapshot version. A complete transfer carries the captured directory versions;
a subsequent inspection detects records created after that capture. Task 08 continues using its own metrics module; this change
adds no metrics refresh logic or alternate Environment publication path.

All internal producers, consumers and test peers must use this protocol together.
There is no mixed-version rolling-upgrade adapter. This change does not modify
SDK APIs or SDK versions.

## Validation boundary

The regression suites include 100,000-reference and 100,000-Snapshot/hold fixtures,
encoded reference sets and skewed node directories larger than 64 MiB, version
reuse, cross-owner retention, interrupted/mixed transfers, inventory cancellation,
and heartbeats during a blocked continuation. These are simulated scale and local
component tests. They do not establish real 1,000-node capacity or cluster SLOs.
