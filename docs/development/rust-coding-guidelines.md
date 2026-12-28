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

### Closed contracts

Validate known fields, including type, range, presence, duplicates, mutual
exclusion and explicit nulls. Retain operation, version and enum checks.
Justify each closed shape by the effect of dropping a constraint. A module
name alone is insufficient. For example, E2B deployment hints, Console
shared-file tuning and credential metadata can evolve while the known
ingress sources, file limits and readable-scope check still apply.

| Closed reader | What must stay explicit |
| --- | --- |
| TLS files, bootstrap credentials, provider and mock secret config, key issuance, SSH listener and grants, Console login, admin and tenant directory | A typo or obsolete credential source can change the authenticated principal, validity or trust roots. |
| Policy, monitor, credential binding and injection objects, inline access, resolved access and upgrade grants | A lost match, destination, expiry or grant condition can authorize an unintended action. Monitor config contents belong to the monitor. |
| Native, E2B and template network rules, baseline, data-plane policy, envd and Environment compatibility credentials | A dropped selector or authentication mode can expose traffic. |
| Egress service, public listeners, routes, proxy and file-access config | Keep exposure and routing conditions explicit. Reject obsolete redirect CIDRs and credential directories. |
| Host-path denials, process users, create permissions, image process and Jiuwenbox mappings, Console terminal profiles | Dropping a field can select another executable, user, permission or denied target. |
| Storage domains, roots and mappings, mount and Volume sources and references | The backend, path, owner and exact volume identity govern which files become accessible. Ordinary volume metadata can evolve. |
| Artifact manifest and components, checkpoint storage and reclaim variants, recovery proofs, snapshot registration, owner and change variants | A wrong artifact, target or proof affects replacement, restore or deletion. Registration hashes the input. Status replies and stored manifests can evolve. |
| Administrator termination evidence, query filters, page cursors, alias rules and process maintenance | Preserve the exact target, session and scope of the operation. |
| Execd synchronous process and file action arguments, local checkpoint socket deadlines, E2B image build instructions | Dropping an argument can lose a deadline, change traversal or skip a build step. |
| Template publication | Reject reserved version, prewarm and image process overrides. Accept other optional extensions including nested resource and probe fields. |

Test both extension acceptance and malformed known inputs. For example, a
hint next to `oversubscription_file` must not change the selected file. Keep
tests for profile-only keys in a full deployment, named constraints, redaction, repeated and distinct paths, bounded
cardinality and YAML duplicate keys. Helm value schemas, environment
variables, labels and opaque service payloads keep their own contracts.

### AFS readers

AFS uses its own operator TOML and plugin contracts. Classify each nested
reader separately. A permissive JSON reader does not imply compatibility of
binary metadata, device ABIs or protocol versions.

| Reader | Handling and reason |
| --- | --- |
| `DfsExternalBackendConfig`, `DfsExternalCacheConfig`, `DfsPeerCacheConfig`, `ReadPipelineLimits`, `ReadDistributionConfig` | Ignore new tuning hints with bounded WARN. Keep known limits and type checks. |
| Nydus `SeedRequest`, `WarmRequest`, `BlobRange`, `RegistrySource`, `ImagePlan` | Warn on public job inputs. Read stored plans with native Serde. Preserve range, digest and registry checks. |
| OverlayBD `Request`, `ImageConfig`, `LayerConfig` | Read private socket requests and journals with native Serde. Warn on image configuration extensions. Keep required identity, layer and content checks. |
| DFS `LazyFileSpec` and `LazyFillBinding` | Use native Serde and drop shared descriptor extensions on rewrite. Validate the binding before use. |
| `FileConfig` | Reject unknown top-level operator TOML switches. A mistyped mount or durability switch must fail startup. |
| `WorkspaceBindConfig`, `WorkspaceApiConfig`, `ManagementConfig` | Preserve explicit mount, listener, and administrative boundaries. |
| `HixlConfig`, `HixlDeviceConfig` | Reject unsupported transport, retired tuning switches or device selections. |
| `NydusConfig`, `OverlaybdConfig` | Warn on extensions to a recognized connector. Preserve the enabled flag, recovery choices and request limits. |
| `ConnectorsConfig`, `RegistryConfig`, external chunk `Credentials` | Reject unavailable plugins, unknown registry trust settings and credential selectors. |
| `UpdateWorkspaceQuota` | Reject unknown preconditions such as `epoch` with HTTP 400. Applying an unconditional change would violate the caller's expectation. |

The strict `PersistedState` snapshot is compiled only in tests.

## CI evidence

The Buildkite release step runs the same `make rust-check` command before creating
the release. Its complete output is written to
`out/buildkite/logs/rust-check.log`; a failed gate stops packaging.
