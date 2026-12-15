# Sandbox capacity and memory planning

ADX capacity is determined by retained Environment population, actual workload,
in-flight operations and the resources available to each execution node. The
following measurements provide reference points for sizing these dimensions.
The [benchmark evidence](sandbox-capacity-evidence.md) records the builds,
commands, sample windows and archive identifiers for the three experiments.

## Measured execution capacity

A homogeneous cluster of **58 Workers and two utility nodes** retained **57,942
Running Environments** while a generator executed lightweight Python commands
across the complete population. Each node provided 32 vCPU and 64 GiB.

| Target calls/s | Successful calls/s | Mean ms | P95 bucket upper bound ms | P99 bucket upper bound ms | Window | Errors |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| 500 | 499.783 | 26.649 | 27.693 | 59.582 | 600 s | 0 |
| 1,000 | 1,000.773 | 17.858 | 32.151 | 61.388 | 600 s | 0 |
| 3,000 | 2,996.340 | 23.145 | 49.319 | 69.865 | 600 s | 0 |

The three windows total 30 minutes, with successful coverage of all 57,942
Environments in each window. Throughput uses completed successful operations;
the target rate is reported separately from the achieved rate.

Measurement conditions, 2026-12-05:

- Coordinator source `a2c6de86aa43b277599aec91edeb78057aa5c746`; API,
  adxlet and Ingress reused verified release binaries from
  `1dbd3db35bacdc722112214a9988a429d37d72f7`.
- SDK `adx-environment 0.1.0rc3`, sandboxd
  `69e38e113025fd88722c758c70da8d9c6ab5015e`.
- Coordinator used System/glibc 2.39 with periodic reclamation enabled at 60 s.
- Same-AZ `ac9.8xlarge.2` nodes, HCE3 kernel
  `6.6.0-72.0.0.76.r1561_118.hce3.x86_64`, cgroup v2.
- Central scheduling, hot local EROFS, network ACL disabled.
- Per-Environment request: 10 mCPU / 32 MiB; configured limits: 1 CPU / 256 MiB.
- The configured network pool allowed 999 Environments per Worker.

These results describe lightweight command execution with that build and
configuration. Use a representative image, runtime, connection model and payload
when applying the same measurement method to a business workload.

## Component load at 30,000 retained Environments

A separate 2026-12-07/08 run used 34 Workers and two utility nodes, retaining
882 or 883 Environments per Worker. The table uses the completed 1,200-second
lightweight-command window at a target of 1,000 calls/s and 998.832 successful
calls/s. Coordinator used the System/glibc allocator with periodic reclamation
disabled. CPU is the mean over valid sampling intervals, and RSS is a sampled
peak.

| Component | Configured CPU / memory cap | Mean CPU cores | RSS peak MiB |
| --- | --- | ---: | ---: |
| Coordinator | 16 / 16 GiB | 0.4869 | 1,757.59 |
| API 1 with embedded Ingress | 8 / 8 GiB | 0.0607 | 359.48 |
| API 2 with embedded Ingress | 8 / 8 GiB | 0.1133 | 341.16 |
| Redis | 2 / 24 GiB | 0.0152 | 281.37 |
| Source Python process group | 16 / 16 GiB | 0.7313 | 677.48 |

This batch used source `479fc548895b0be51fdb39b4fd7fa1a88c5ba5d3`, SDK
`adx-environment 0.1.0rc20`, sandboxd
`69e38e113025fd88722c758c70da8d9c6ab5015e`, and the ADX release's
`release-20261012.0-akernel.4` runsc bundle. It used the same node SKU, kernel,
central scheduling and hot-rootfs conditions as above.

Worker host CPU averaged approximately 3.05%; the lowest observed host
MemAvailable was 41.03 GiB. The largest sampled per-Worker runtime-parent
`memory.current` was 15.11 GiB. Source queues showed no persistent saturation in this window.
API and embedded Ingress share a process; Source RSS is a logical process-group
sum. These scopes are kept separate from physical cgroup memory accounting.

## Turn a workload into a resource budget

| Budget | What to use |
| --- | --- |
| Scheduler allocation | Environment requests and the node's published capacity/reservation ledger |
| Individual execution peak | Runtime CPU, memory, PID and storage limits |
| Worker physical usage | Actual runtime parent cgroup, host MemAvailable and system/runtime overhead |
| Control plane | Environment and route population, lifecycle-change rate, subscriptions and connection pools |
| Load generator | CPU, memory, dispatch lag, in-flight queue, FD and local-port headroom |

Requests and hard limits have different purposes. On ordinary new creates
without a snapshot, when `oversubscription` is configured, the API Server
calculates the effective memory request as
`ceil(memory_limit_bytes / oversubscription.memory)`, rounding up in bytes.
For example, if the SDK sends `memory=32` and `mem_limit=256` (both in MiB)
with a memory ratio of 2, the scheduler reserves 128 MiB per Environment
and the limit stays at 256 MiB. Across 512 Environments that is 64 GiB of
scheduler reservations and 128 GiB in combined limits. When using an existing
Environment, budget from its stored allocation. Snapshot restores resolve
their defaults before applying policy.

Size from observed steady and peak consumption. Budget host and runtime memory
outside the limits separately, and account for placement and correlated bursts.

The runtime cgroup may be separate from the Worker control Pod. Locate its
actual parent before treating a Pod memory limit as a sandbox aggregate limit.
Shared runsc/Sentry mappings also make summed process RSS unsuitable as a
physical per-Environment memory estimate.

## Control-plane memory and business behavior

| Behavior | Resource effect | Operational practice |
| --- | --- | --- |
| Retain more Running Environments | Larger Environment and route directories | Budget Coordinator memory by retained population; delete unused Environments explicitly |
| Concentrate lifecycle changes or directory recovery | Snapshot, publication and serialization allocations | Batch changes, bound in-flight work and stagger recovery |
| Keep slow consumers or reconnect subscriptions together | History and transport-buffer residency | Consume/reuse subscriptions, close unused consumers and back off reconnects |
| Finish large allocations | Allocator-free pages can remain resident | Use supported periodic reclamation and observe its CPU/latency cost |

In the 58-Worker run, same-process Coordinator RSS bookmarks at 10k, 30k, 50k
and 57,942 Environments were approximately 832, 1,918, 2,980 and 3,413 MiB.
These points illustrate population-dependent budgeting rather than a universal
linear per-Environment charge.

Coordinator [memory observation and reclamation](../deployment/standalone.md#coordinator-内存观测与回收)
uses `memory.reclaim_interval_seconds`; the default is `0`, with `60` selecting
a 60-second period on supported builds. Check the effective configuration and
`adx_coordinator_memory_reclaim_{completed,failures}_total` counters. A completed
attempt includes a native call that returns no pages, so it is not a byte counter.

In a controlled 1,000-record, 3,000-GetEnvironment-RPC/s experiment, glibc's mean
RSS was 117.95 MiB without periodic reclamation and 84.36 MiB with a 60-second
period. This approximately 28.5% difference belongs to that metadata workload.
In the 57,942-Environment run, complete deletion, natural receipt expiry and a
668-second empty tail reduced same-process RSS from approximately 3,545 to
463 MiB; its warm-empty reference was approximately 322 MiB. The run combined
state release, connection changes and active allocator reclamation, so the
measurements do not isolate their individual effects.

## Qualify a deployment

1. Pin source, binary/package manifest, SDK, runtime bundle and image identity.
2. Measure one Worker with the representative workload, then expand using the
   observed physical budget and an explicit reserve.
3. Retain the population and verify current Running state plus successful
   execution coverage. Score completed throughput, latency and errors over fixed
   windows; keep creation throughput separate from retained capacity.
4. Collect component and host load, including throttling, FD/PID/connection
   pressure, IO/network, OOM/restarts and generator headroom.
5. Archive retained-state evidence before independent deletion. Compare memory
   under the same process identities after physical zero and natural receipt expiry.

Use [tiered metrics](../testing/observability-capacity.md) for sustained monitoring
and the [troubleshooting guide](../deployment/troubleshooting.md) to investigate
a change in capacity, latency or memory watermarks.
