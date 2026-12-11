# Environment directory synchronization

`EnvironmentDirectoryService` publishes the complete active Environment directory
to API Servers. `RouteService` and `RouteFrame` are separate contracts.
Producers and consumers of this internal protocol must be deployed together.

A snapshot always uses `BEGIN`, zero or more `CHUNK` frames, then `END`.
A delta smaller than 2 MiB uses an atomic frame without `batch`; larger deltas use
that same multipart sequence. All parts retain the same epoch, revision,
base_revision and reset flag. The batch ID is its revision within the epoch;
reset distinguishes a snapshot from a delta at that revision. The index starts
at zero and increases by one for every part, including END. Each part repeats the
expected update count and encoded payload bytes (length-delimited upserts and
deletions, excluding the enclosing frame header).

| Input | Temporary state | Published directory and revision |
| --- | --- | --- |
| BEGIN reset | Replace any unfinished batch; require base_revision=0 | Unchanged |
| BEGIN delta | Start one batch; reject overlap | Unchanged |
| CHUNK | Check identity, version, index and totals; append entries | Unchanged |
| END | Check complete counts and bytes; prepare records outside the write lock | Publish the complete batch atomically |
| Atomic delta | Validate base_revision against the applied revision | Apply in order |
| Malformed part, history gap, epoch mismatch within a batch | Discard the temporary batch and end subscription | Clear current cache through the existing subscription teardown |
| Disconnect or cancellation | Discard temporary state | Existing teardown invalidates the cache; retry subscription |

The initial readiness latch advances only after a complete snapshot has been
published, together with the existing node-directory readiness condition. A
later disconnect invalidates cached reads but preserves the existing readiness
latch. A new BEGIN never makes partial data available to list or owner lookup.

## Size, history and concurrency

The initial target is 2 MiB **encoded** per chunk. An individual record above the
target is sent alone; a record that cannot fit the unchanged 64 MiB RPC hard limit
returns ResourceExhausted. Increasing the global gRPC limits is unnecessary.
Empty directories have BEGIN and END. There are no new configuration settings.

Coordinator snapshots clone the root of the persistent `im::OrdMap` under the
View lock, together with the revision and history cursor. This constant-size
capture pins a fixed directory version even while writes continue. Traversal,
value copying, size accounting and chunk construction run outside the View lock.
A dedicated snapshot-build mutex shares the finished snapshot among watchers of
the same version and history cursor; publishers and control RPCs do not acquire
this mutex. Republishing a revision advances its replay cursor, so it cannot reuse
a snapshot captured before that publication. Replacing
the cached snapshot releases that mutex before releasing the old cache reference.
Raw history frames and shared frame batches own their payload through a final-drop
wrapper: when the last reference disappears, it moves the payload to the originating
runtime's blocking pool. This also covers slow subscribers completing, closing or
being cancelled after the cache/history has advanced. No reference-count checks or
separate cleanup queue are needed. Requests do not wait for disposal; the runtime
must remain running to execute cleanup and drains started blocking tasks on shutdown.
Existing subscribers keep their shared references until they finish. Steady
changes replace affected shared records and copy only their tree paths, not the
whole directory. This uses the same persistent collection already used by the
scheduler.

The shared history retains complete logical batches, bounded by 32 MiB encoded
payload, 8192 updates and 4096 batches, with a single-batch exception so a large
committed delta remains replayable. Chunk construction is cached per batch and
runs outside the View lock. Both full and incremental publishers release the View
and publication locks before retiring history references. A slow subscriber holds one current shared batch and
one emitted frame; it does not own a private history. If its cursor was evicted,
OutOfRange ends the stream and the client starts a fresh snapshot. Snapshot
capture records the history cursor under the same lock as the captured version.
The stream lease is registered in that same capture, before building chunks, so
idle maintenance cannot reclaim history needed by a pending snapshot. With no
subscribers, publication and periodic maintenance detach history while keeping
its cursor monotonic. Payload destruction remains on the blocking pool. History
memory gauges count logical batches and their raw encoded bytes; the 64 MiB
limit applies to wire frames, not the retained singleton logical batch.

The API Server receives through the existing bounded queue. Each multipart wire
frame is exclusive in that queue, and its reservation is released after assembly;
otherwise a snapshot larger than the queue would deadlock. Assembly owns one
unfinished logical batch, whose advertised totals are checked as data arrives.
The assembly and received frame payloads retain a blocking-pool drop owner across
async waits and blocking-result handoffs. Disconnects, task cancellation and
abandoned results therefore release these protobuf payloads on the originating
runtime's blocking pool. END computes the complete logical frame's encoded size
inside the assembly blocking job; the async executor receives the computed weight.
At END the whole prepared batch is published using the existing constant-size
reset swap or the existing large-delta capture/CAS path. Only complete batches
advance the applied revision. Temporary memory therefore includes one assembly
per subscriber, plus its current directory and bounded receive buffers. The
Coordinator retains its current records, one cached snapshot and bounded shared
history (including a raw and chunked copy of a lazily prepared history batch).

The existing receive counters count wire frames and their encoded bytes; apply
counters count completed logical frames and updates. BEGIN and CHUNK do not
advance apply counters. Queue gauges describe queued wire frames; the temporary
assembly is separately owned by the subscription and is not another queue.

## Validation boundary

Protocol tests cover encoded sizes above 64 MiB, ordering, empty snapshots,
replacement, missing parts and oversized records. Coordinator tests cover shared
snapshot construction, updates during transfer, history loss and drain. API
Server tests exercise actual gRPC decoding with 100,000 records, reconnect,
END-gated readiness and atomic multipart publication followed by updates/deletes. These
component tests do not establish deployment-level capacity or control-API SLOs;
run the combined scale acceptance with representative production records and
concurrent control requests before claiming that capacity.

Final-release tests use 100,000-record batches encoded above 64 MiB. They observe
the thread after actual payload destruction for history eviction (with and without
an outstanding reader), slow snapshot completion, task cancellation and explicit
stream close. A current-thread runtime keeps async work on the test thread and
names only its blocking-pool threads, so the tests check thread identity rather
than inferring disposal from cache-reference counts or elapsed time.
