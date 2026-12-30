# Rust coding guidelines

ADX follows the applicable rules from the
[Rust Coding Guidelines](https://rust-coding-guidelines.github.io/rust-coding-guidelines-zh/)
and turns the high-value rules into repository checks. The upstream document
contains rules at different maturity levels, so this repository does not enable
the entire Clippy `pedantic` or `restriction` groups as a single switch.

## Enforced baseline

The root `rustfmt.toml` is the only formatting policy for the workspace. Run:

```sh
make rust-check JOBS=2
```

The command checks formatting and runs Clippy for the complete workspace with all
features and targets. It rejects:

- `dbg!`, `todo!` and `unimplemented!` in committed Rust targets;
- dependencies declared with a wildcard version;
- an `unsafe` block without a local `SAFETY:` explanation;
- an unsafe operation hidden inside an `unsafe fn` without an explicit block;
- a plain `unwrap` in control-plane or shared-crate production targets;
- every ordinary compiler or Clippy warning because CI passes `-D warnings`.

Each crate inherits the workspace Rust version, edition, license, repository and
lint policy. Crate-specific `allow` attributes require a local reason and should
be narrower than a module whenever practical.

## Error handling

Production code should return structured errors for invalid input, unavailable
dependencies and recoverable state. An invariant that cannot be represented as a
recoverable result may use `expect` with a message that states the invariant.
Tests may use `unwrap` and `expect` when failure is the assertion.

Control-plane and shared-crate production paths contain no plain `unwrap` calls:
recoverable failures return errors and internal invariants use explained
`expect` calls. Existing runtime and gateway code still contains inherited
panic-on-poison and invariant checks. They are audited separately from the
enforced baseline so this change does not silently alter process recovery
behavior. New or modified production paths must not add an unexplained `unwrap`.

## Public APIs and naming

- Public `Result` APIs document caller-visible failure conditions when the name
  and return type do not already make them clear.
- Public APIs that intentionally panic document `# Panics`.
- Names follow Rust casing and keep word order consistent across related types and
  operations. Getters omit a `get_` prefix unless `get` is part of the domain term.
- Imports name their dependencies explicitly. Prelude imports are allowed when a
  library defines the prelude as its supported trait-import surface.
- Integer conversions at external boundaries use checked conversion when the
  source value can exceed the destination range.

## Component compatibility

Design changes so that either side of an ADX interface can upgrade or roll back
first. Existing operations must keep working throughout the supported version
range. State that range in the change and identify the readers and writers
affected, including intermediaries that decode and re-encode messages.

| Boundary | What to check |
| --- | --- |
| SDK to API Server, SDK to Execd | HTTP and SSE fields, errors, retry and outcome semantics, Tunnel frames and reconnects |
| API Server or Ingress to Coordinator | Lifecycle RPCs, directory and route snapshots, watch deltas and resubscription |
| API Server to adxlet | Local-first creation and direct owner calls must honor the same requirements as central scheduling |
| Coordinator to adxlet | Registration, heartbeats, assignment, state commits, reconciliation and takeover |
| Ingress to Relay, Relay to Execd | HTTP/2 CONNECT headers and status, transparent TCP forwarding and existing streams |
| adxlet to Relay | Binding synchronization, activity and admission in embedded and standalone modes |
| Execd to adxlet | Control stream hello, status, commands and replies, including nested JSON and older guests after restore |
| `adx-run` to Core | Run each independently built recipe against the other platform version over the Environment HTTP API. Report source checks for shared `adx-core` types and `IngressExtension` separately. |

- Extend messages additively. Keep field numbers, meanings and defaults stable.
  Reserve retired protobuf numbers and names. Test absent fields and unknown
  enum values. An optional field must remain optional through validation,
  persistence and recovery. Apply the [unknown field rules](#unknown-field-handling)
  to public requests, operator input and generated configuration.
- Validate known settings before rendering. Test both binaries with generated
  configuration, including defaults, explicit opt-outs and a binary-only
  rollback. Pair a tolerated nested extension with an invalid value for a
  known setting that both versions must reject. If a previous binary rejects
  a new key even when set to false, omit it when omission is equivalent.
  Otherwise gate the setting until every target can honor it.
- Let optional optimizations fall back silently to the existing behavior.
  When a change depends on peer support, prefer existing registration, hello or
  capability exchanges. Confirm support for the actual peer after replacement,
  failover or reconnect. One replica cannot speak for an entire pool.
- Honor explicit requests, authorization, isolation and data integrity on every
  path. Route to a capable peer or reject an unsupported requirement before
  side effects. Preserve operation identity and retry semantics on fallback.
  A timeout or disconnect alone does not prove that a write never ran.
- Preserve running environments, stream semantics and recoverable checkpoints.
  Exercise Redis and other shared records across restart and rollback. Read an
  old record with new code, then have the old writer read and rewrite a new
  record and read it back with new code. If dropping an unknown field would
  break correctness, defer writing it until all required readers and writers
  can preserve its meaning.

For each affected boundary, test the old caller with the new service and the reverse.
Include the disabled path and verify the enhancement with two supporting peers.
Record revisions, environment, commands, results and gaps. Distinguish fixture
coverage from runs with mixed binaries.

### Control-plane capabilities

A capability (Cap) declares which protocol semantics a component version
understands and implements. Give each capability a stable, versioned name.
Use the same static set for discovery and admission throughout the process
lifetime. For example, keep `inline-access-v1` advertised across Relay restarts.
Use the dynamic `ADX_INLINE_ACCESS` label to select a ready runtime class and
verify egress support and policy installation before exposing the environment.

- Reuse `GET /api/environment/v1/capabilities`, `Coordinator.GetCapabilities`,
  `RegisterNode` heartbeats and `WatchNodes`. Bind reports to the live node
  session. Discard stale reports on replacement. Check both protocol support
  and runtime eligibility for central and local-first placement. Use the owner
  lookup for existing environments. Discovery alone cannot guarantee admission.
- For operations that require these semantics, use the
  `x-adx-required-capabilities` HTTP header from SDK to API Server and the same
  key in gRPC metadata between control-plane services. Treat repeated values
  and comma-separated names as one set. Reject empty entries. Omit the key
  when there are no requirements. Keep that path free of extra network calls,
  allocations and global locks.
  Keep data-plane traffic and Tunnel frames outside this mechanism.
- Derive each hop's requirements from the operation or its persisted spec.
  Rebuild them for retries, forwarding, queued dispatch and recovery. Never
  copy incoming requirements to another hop. Use shared parsing, injection
  and interception. Avoid per-feature RPCs and per-request protobuf fields.
- Check every required name at the receiver before dispatch. Keep authorization
  and ownership checks in place. Reject malformed lists with HTTP 400 or gRPC
  `InvalidArgument`, and unsupported requirements with HTTP 501 or gRPC
  `Unimplemented`. A rejection cannot settle an earlier attempt with an
  unknown outcome. Reconcile it using the original operation identity.
- Upgrade all participating receivers to enforce requirements before enabling
  dependent features. Older versions may ignore the declaration. Before
  rolling back below that baseline, disable dependent features and resolve
  in-flight requests, pending retries and environments awaiting recovery.
- Test omitted, multiple, malformed and unsupported requirements. Verify that
  rejections cause no side effects on that hop, that replacement sessions
  cannot inherit support, and that readiness loss and recovery change placement
  without changing the advertised Cap. Exercise retry and recovery explicitly.

## Unsafe code

Every unsafe block documents the concrete pointer, lifetime, initialization or
OS-handle invariant that makes the operation valid. A comment that merely repeats
the call is insufficient. Keep the block around only the operation that requires
it and convert the OS error immediately after the call.

## Unknown field handling

Ordinary extensions preserve the older behavior in both upgrade directions.
An older reader ignores an optional field. A newer reader supplies the old
default when the field is absent. A typed rewrite may drop the extension.
Do not capture or forward unknown fields. If an older binary still rejects
a key, omit it until all readers support it. A sender must confirm support
before relying on a new mandatory constraint.

| Reader | How to read ordinary extensions |
| --- | --- |
| Generated service settings, operator configuration and public API requests | Use `adx_core::compat::{from_slice, from_str, from_value}` or `compat::Input` at the typed boundary. AFS and shared crates can use `adx_compat` directly. Report a bounded WARN by destination type and sanitized field path. |
| Internal RPCs, private HTTP and socket messages, upstream replies and resource samples | Use native Serde, including ordinary `Json<T>` extractors. A public operation forwarded as opaque bytes gets diagnostics at the component that parses it. |
| Redis, journals, watch events, handoffs, stored descriptors and caches | Use native Serde at every decoding step, including conversions from `Value`. Exercise a read, typed rewrite and reread across versions. |

Path tracking copies keys even for valid requests with no extensions.
Keep it out of shared models. For example, report Create extensions when
building the spec and use native Serde for repeated timeout checks. Use
`compat::object` for map-only shapes when needed. It preserves an outer
reader's behavior. Reserve `compat::flattened` for diagnostic boundaries.
Inspect buffered enums, flattened fields and manual allowlists separately.
Retain `reject_ignored_fields` for older adx-run callers that rely on rejection.

Never log values, dynamic map identifiers or raw documents. Collapse indices
and mask sensitive, malformed or oversized names. Inspect at most eight
ignored paths per diagnostic read. Report each type and path at most once
per minute, with at most 32 entries and 32 warnings per process per minute.
Drop diagnostics on contention or saturation. A misspelled optional field
can leave its default in effect, so check operator intent before deployment.

### What remains strict

Start with a valid input and add one optional key without changing any known
field. The old reader must produce the same effective configuration, decision
or operation. Repeat this at each nested object. Test the reverse direction
by omitting the key. Update the OpenAPI schema and test the actual reader.
An existing negative test for an unknown key is not sufficient reason to
close the object. A new `deny_unknown_fields` needs a concrete counterexample
with a valid extension and a test showing why the whole shape must be closed.

Preserve required fields, types, ranges, duplicates, explicit null handling,
mutual exclusion and existing authorization checks. A new enum value, operation,
protocol version or required constraint needs explicit support. Before enabling
such behavior, the sender must know its peer can enforce it. For example, a new
annotation on an upgrade grant is harmless. A new action must pass validation.
A new network selector cannot be relied upon to restrict older peers.

Reject a known conflict at the narrowest boundary. A deployment cannot combine
full services with profile-only switches. A login must identify exactly one
principal of the selected role. The platform sets template egress priority.
Key creation cannot assign administrator privileges. A synchronous exec
cannot switch the environment's identity through `user` or `uid`. Standalone
Relay owns the endpoint, read timeout and internal endpoints. Embedded
Relay gets its control socket from the host. Snapshot reference changes
cannot mix owner identities or discard a revision on an unconditional
operation. A quota termination cannot set a stop timeout. E2B cannot execute `preBuildSteps`. Other
optional fields on these same objects are allowed. Execd uses only
`timeoutSeconds` for a local checkpoint, even when a similar key is present.

A replacement must express a recognized operation before changing state.
For example, only an explicit `{}` clears an Environment network policy.
Reject a missing body, `null` or an object with only unknown fields before
sending a node RPC. Check that the policy and revision stay unchanged.
Accept ordinary extensions alongside a valid policy. Keep this check at the
replacement boundary so Create can still use its default policy.

Inspect all conversions, including tagged variants, flattened fields, raw maps,
retry comparisons and digests. Unknown options must not require environment
variables. Check partial profile overrides against the merged configuration.
Select exactly one mount source and reject known options for a different
checkpoint backend. Use effective arguments for retries, including equivalent
listener settings.

Follow each operation's retry contract. For snapshot preparation, callers
reuse the preparation UUID and request body. Parse an embedded `rootfs` JSON
object with the same duplicate-key checks as the outer request. Compute the
registration digest over the complete parsed JSON before typed decoding,
tenant injection or runtime defaults. Exclude only
`registration_deadline_unix_ms` and `environment.access`. A reader can ignore
a field during execution while still including it in the digest. Adding or
removing it on retry changes the input.

When adding a field, test the same request on both versions in both
registration orders and after rollback. Run separate cases with the field
absent, present and, when allowed, null. Check invalid types on the reader
that recognizes the field. Confirm support before relying on new behavior.

Redis compare-and-set operations must fence on the exact record inspected. Decoding
and encoding a record before comparing bytes can lose an extension and simulate
a concurrent modification. Do not persist an extra copy of the original record.
Keep the existing epoch, revision, identity and conflict checks.

### AFS readers

Apply the same rule to operator TOML, nested HIXL and workspace settings,
recognized connector options, credential files, jobs and shared descriptors.
CLI flags still use the CLI parser. Ignore disabled connectors that the binary
does not provide. Reject an explicit request to enable one. Validate the selected
backend, device set, trust settings, directories, identities and bounds.

Quota updates reject the delete operation's `epoch` precondition because the
update has no conditional-write semantics. Other optional fields do not change
the requested quota. The only remaining strict Serde snapshot, `PersistedState`,
is compiled exclusively for tests of the versioned AFS metadata layout. These
rules do not change binary formats, immutable file digests, device ABIs or
protocol versions.

## CI evidence

The Buildkite release step runs the same `make rust-check` command before creating
the release. Its complete output is written to
`out/buildkite/logs/rust-check.log`; a failed gate stops packaging.
