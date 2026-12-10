---
name: adx-source-navigation
description: Locate the ADX component, interface contract, implementation, and nearby tests for a change or a question about a request path. Covers Core, the adx-run recipe, and AFS.
---

# ADX source navigation

Start with the [root development rules](../../../AGENTS.md) and the [repository layout](../../../docs/architecture/repository-layout.md). Resolve paths against the checkout you are working in. Read the nearest `AGENTS.md` on the path before editing.

| Starting point | Where to look |
| --- | --- |
| Environment HTTP API or Python SDK | Start with the [HTTP lifecycle contract](../../../gateway/apiserver/docs/environment-lifecycle-api.md) or [Environment SDK](../../../platform/sdk/environment/README.md). Trace public request validation and RPC calls through [`gateway/apiserver/`](../../../gateway/apiserver/). |
| Environment scheduling, creation, recovery, or user operations | Trace scheduling and ownership through [`platform/coordinator/`](../../../platform/coordinator/), node lifecycle through [`platform/adxlet/`](../../../platform/adxlet/), and guest command/file operations through [`platform/runtime/execd/`](../../../platform/runtime/execd/). Check the corresponding [proto](../../../platform/api/proto/) or [HTTP contract](../../../platform/api/http/). |
| HTTP/WS/SSH forwarding or route publication | Start with [`gateway/`](../../../gateway/) for Ingress and Relay. Follow the route publisher and the node or guest consumer for the affected request. |
| Template, AgentBinding, activation, or Agent API | Start with the [adx-run recipe rules](../../../recipes/adx-run/AGENTS.md) and [recipe README](../../../recipes/adx-run/README.md). Trace the recipe's Agent ingress and Activator under [`recipes/adx-run/`](../../../recipes/adx-run/), then follow the public Environment HTTP call into Core when lifecycle is involved. |
| OwnerFs, DFS, mounts, or AFS metadata | Start with the [AFS rules](../../../afs/AGENTS.md) and [AFS architecture](../../../docs/architecture/afs.md). Locate metadata in [`afs/src/meta/`](../../../afs/src/meta/) and node filesystem behavior in [`afs/src/node/vfs/`](../../../afs/src/node/vfs/). Identify the OwnerFs or DFS path and check shared code under [`afs/crates/`](../../../afs/crates/) when the change crosses a mode boundary. |
| Shared error semantics, observability, process bootstrap, or transport | Start in the root [`crates/`](../../../crates/) for product-wide behavior. For platform domain types or internal protocol, look under [`platform/crates/`](../../../platform/crates/). |

Search for the route, RPC, type, config key, or error in the owning component. Follow it from registration or its caller through the handler to the code that owns the state or performs the operation. Verify defaults and error behavior against the implementation and its tests. When the behavior crosses a wire or config boundary, check the matching contract and examples too.

Identify the source entry point, owning component, relevant contract, and nearest test before choosing a check. Use [ADX build and test](../adx-build-test/SKILL.md) to select the check or [AFS acceptance](../afs-acceptance/SKILL.md) for real filesystem validation.
