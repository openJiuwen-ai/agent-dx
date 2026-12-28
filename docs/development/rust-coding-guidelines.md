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

## Unsafe code

Every unsafe block documents the concrete pointer, lifetime, initialization or
OS-handle invariant that makes the operation valid. A comment that merely repeats
the call is insufficient. Keep the block around only the operation that requires
it and convert the OS error immediately after the call.

## Unknown field handling

At typed readers of generated service settings, deployment configuration,
public API requests, internal messages and shared records, ignore unrecognized
optional fields and keep the previous behavior. A misspelled optional field can leave its default in effect. Validate operator
intent before deployment. Older binaries may still require omitting new keys
or gating a feature until every reader supports it.

Validate the type, range, presence and relationships of known fields. Reject duplicate
known fields and unsupported operation, version and enum values. Treat an
explicit requirement as a capability check. A sender must never rely on a
new receiver-side restriction without confirming support.

Use `adx_core::compat::{from_slice, from_str, from_value}` for typed JSON
boundaries and `compat::Input` for framework extractors. Shared libraries and
AFS can use `adx_compat` directly. Preserve `reject_ignored_fields` for older
adx-run callers that explicitly depend on rejection. Inspect buffered
enums, flattened objects and manual allowlists separately. Serde can consume
their keys before `serde_ignored` sees them. Use `compat::flattened` for a
single flattened struct. Drop unknown fields on rewrite. Environment variables,
labels and opaque service payloads belong to their respective consumers.

Report WARN by destination type and sanitized field path. Never include values,
untrusted map identifiers or raw documents. Collapse array indices and mask
sensitive, malformed or oversized names. Each reader inspects at most eight
ignored paths for diagnostics. One process reports a given type and path at
most once per minute, with at most 32 entries and 32 warnings per minute.
Contention or saturation drops diagnostics without delaying the operation.

Keep closed shapes for the following contracts. Recheck the owning reader
before adding a new exception. For each one test that an unknown constraint
cannot silently change the effective scope.

| Reader or object | Why it stays closed |
| --- | --- |
| TLS files, bootstrap identities, credential providers, API key creation, SSH listener and grants, Console login, tenant and admin records | Unknown identity or credential restrictions could widen access. |
| Access control and inline rules, native and E2B networking, Egress, data-plane security, envd, public listeners, reverse proxy, file access and trusted network baselines | Dropping a selector or restriction could allow extra traffic or expose a listener. Pure observations and change receipts can evolve. |
| Host path denial, process users and ownership, trusted image process and Jiuwenbox class mappings, storage roots, requested Volume sources and references, Console storage and terminal profiles | These select an execution identity, executable or filesystem boundary. Optional Volume metadata is extensible. |
| Upgrade grants, checkpoint storage and reclaim targets, legacy recovery proofs, artifact manifests and snapshot registration inputs and owner/change variants | The exact target, proof or grant controls replacement, recovery or deletion. Optional control messages, cached metadata and status can evolve. |
| Administrator quota termination and evidence, cursor scopes, query filters, alias selection rules | Ignoring a condition could terminate the wrong workload or broaden a selection. Continue to check required IDs and revisions. |
| Execd synchronous process and file action arguments, E2B image build instructions | An unknown argument can drop a deadline, change traversal or permissions, or omit a required build step. Reject before execution. |
| Process maintenance prepare, release and abort | Missing an expected session condition could act on the wrong process. |
| Template publication | Reject reserved version, prewarm and image process overrides. Accept other optional extensions, including nested resource and probe fields. |

Check both success and rejection. For example, a new hint next to `oversubscription_file` must
not alter the selected file. Accept hints inside the file and the ratios
object. Reject invalid known ratios, missing policy and unknown authorization
constraints. Verify repeated and distinct paths, bounded cardinality and
redaction with controlled time. Keep YAML syntax and duplicate-key checks in
CI. Helm value schemas keep their own validation contracts.

### AFS readers

AFS uses its own operator TOML and plugin contracts. Classify each nested
reader separately. A permissive JSON reader does not imply compatibility of
binary metadata, device ABIs or protocol versions.

| Reader | Handling and reason |
| --- | --- |
| `DfsExternalCacheConfig`, `DfsPeerCacheConfig`, `ReadPipelineLimits`, `ReadDistributionConfig` | Ignore new tuning hints with bounded WARN. Keep known limits and type checks. |
| Nydus `SeedRequest`, `WarmRequest`, `BlobRange`, `RegistrySource`, `ImagePlan` | Accept additive job parameters and stored plans on reread. Preserve range, digest and registry checks. |
| OverlayBD `Request`, `ImageConfig`, `LayerConfig` | Accept additive control and image fields. Keep required identity, layer and content checks. |
| DFS `LazyFileSpec` and `LazyFillBinding` | Accept shared descriptor extensions and drop them on rewrite. Validate the binding before use. |
| `FileConfig` | Reject unknown top-level operator TOML switches. A mistyped mount or durability switch must fail startup. |
| `WorkspaceBindConfig`, `WorkspaceApiConfig`, `ManagementConfig`, `DfsExternalBackendConfig` | Preserve explicit mount, listener, administrative and durable storage boundaries. |
| `HixlConfig`, `HixlDeviceConfig` | Reject unsupported transport or device selections. |
| `ConnectorsConfig`, `NydusConfig`, `RegistryConfig`, `OverlaybdConfig`, external chunk `Credentials` | Reject unknown plugin, credential, registry trust and device recovery options. |
| `UpdateWorkspaceQuota` | Reject unknown preconditions such as `epoch` with HTTP 400. Applying an unconditional change would violate the caller's expectation. |

The strict `PersistedState` snapshot is compiled only in tests.

## CI evidence

The Buildkite release step runs the same `make rust-check` command before creating
the release. Its complete output is written to
`out/buildkite/logs/rust-check.log`; a failed gate stops packaging.
