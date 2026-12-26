# ADX capacity benchmark evidence

This is a redacted record of the three historical experiments summarized in the
[capacity guide](sandbox-capacity.md). The scope IDs, filenames and SHA-256
digests identify the retained evidence. Raw ledgers, deployment bindings and
host inventories remain access-controlled. The commands below record the
experiment harness and its arguments. The harness and its deployment inputs
were maintained with the archived experiments.

## 57,942 Environments with 60-second Coordinator reclamation

**Window and setup.** December 5, 2026. A same-AZ cluster used 58 Workers and two
utility nodes, each with 32 vCPU and 64 GiB on HCE3
`6.6.0-72.0.0.76.r1561_118` and cgroup v2. The workload used central scheduling,
warm local EROFS, ACLs disabled, and the SDK `adx-environment 0.1.0rc3`.
Each Environment requested 10 mCPU and 32 MiB, with configured limits of 1 CPU
and 256 MiB. The active network pool allowed 999 Environments per Worker.
Coordinator used System/glibc 2.39 with `memory.reclaim_interval_seconds: 60`.

**Build identity.** The Coordinator was an independent CCE build. The local
source revision recorded for the build is
`a2c6de86aa43b277599aec91edeb78057aa5c746`, including behavior changes from
`039038fa8d49fdfe7f3c8bbb08fdbd1e1b876e02`. Those revisions were recorded
locally. Use the release Coordinator ELF SHA-256
`41dca2497a91e35963b1cd6f941934d2418e10084adc8fe603e3016466f435d7`
to identify the deployed binary. API Server, adxlet and Ingress used previously
verified release binaries from `1dbd3db35bacdc722112214a9988a429d37d72f7`;
sandboxd was `69e38e113025fd88722c758c70da8d9c6ab5015e`. The SDK wheel SHA-256
was `d319304394372525257a4fac8deb87acb608d9033c53d80954c008f658d44626`.

**Load and sampling.** The archived `steady_57k.py` controller invoked a
lightweight Python command through the SDK on the retained cohort. The three
invocations used `--qps 500`, `--qps 1000` and `--qps 3000` with `--execute`.
Each selected 16 shards, with a global in-flight cap of 512 at 500 and 1,000
calls/s, and 1,024 at 3,000 calls/s. Each scored window was 600 seconds within
a 610-second admission window. The Source wrote per-call results to sharded
SQLite ledgers and verified the complete Environment ID set.

The archived `collect.py --binding "$MONITOR_BINDING" --output-directory "$SAMPLES" --execute`
collector sampled process, cgroup and host data. The
`phase_resources_v2.py --phase "$PHASE" --window-from "$SCORE_WINDOW" --accepted-roster "$ROSTER" --output "$SUMMARY" --execute`
helper aligned samples with each scored window. The Coordinator RSS bookmarks
were same-process `/proc/PID/smaps_rollup` observations. Compare cgroup data
separately from process RSS.

| Target calls/s | Successful calls | Errors | Successful calls/s | Mean ms | P95 upper ms | P99 upper ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 500 | 299,870 | 0 | 499.783 | 26.649 | 27.693 | 59.582 |
| 1,000 | 600,464 | 0 | 1,000.773 | 17.858 | 32.151 | 61.388 |
| 3,000 | 1,797,804 | 0 | 2,996.340 | 23.145 | 49.319 | 69.865 |

Successful calls/s uses successful completions divided by the scored duration.
Latency percentiles are histogram bucket upper bounds for successful calls.
Every window covered all 57,942 Environments. The 3,000 target had initial
skipped dispatch slots, so use the achieved rate for comparison.

**Archive.** Scope `c0c78355-f9d7-47e9-ae32-46693b76b9cd`. Scored results index
`steady57k-light-complete-index.json`, SHA-256
`c08f9f0e75c07b82c6c35faf5b117625a607e52289d3773fb74c66116b8318ca`.
Retained evidence index `report-evidence-index.json`, SHA-256
`d45ad7c9a7f737d9e5d9717d39187169774a29094aa4124bdcdc3924e9f447bc`.

## 30,000 Environments with Coordinator reclamation disabled

**Window and setup.** December 7–8, 2026. The published component table uses
the completed 1,200-second window targeting 1,000 calls/s with
`memory.reclaim_interval_seconds: 0`. The workload used 34 Workers and two
utility nodes with the same SKU and HCE3 kernel, central scheduling, and warm
local EROFS. Each Environment requested 10 mCPU and 32 MiB, with configured
limits of 1 CPU and 256 MiB. The separate 60-second reclamation arm did not
complete its planned 1,200-second window at this rate.

**Build identity.** Source revision `479fc548895b0be51fdb39b4fd7fa1a88c5ba5d3`.
The Coordinator release ELF used System/glibc and had SHA-256
`0242d04207c155010f50e95d6316a8cf2e9258337ebbd80db5b7b2d828ba704c`.
The SDK was `adx-environment 0.1.0rc20`, sandboxd was
`69e38e113025fd88722c758c70da8d9c6ab5015e`, and the runsc bundle was
`release-20261012.0-akernel.4`.

**Load and sampling.** The archived controller used the scoped binding,
inventory receipt and health snapshot:

```sh
python3 run.py invoke --binding "$LOAD_BINDING" --target 30000 --qps 1000 \
  --invoke-inflight 512 --authority "$AUTHORITY_RECEIPT" --health "$HEALTH_SAMPLE" --execute
```

It used 16 shards, with 32 in flight per shard, and recorded successful
completions in SQLite. The `collect.py` sampler gathered process and cgroup
samples. The scored resource summary used
`phase_resources_v2.py --phase off-steady1000-r2 --window-from "$SCORE_WINDOW" --accepted-roster "$ROSTER" --output "$SUMMARY" --execute`.
CPU means use valid same-process sampling intervals. RSS peaks are sampled
maxima. The generator figure sums Python process RSS without removing
shared pages. API Server and embedded Ingress share a process.

**Results.** 1,198,598 successful calls, zero call errors, full 30,000 ID
coverage and 998.832 successful calls/s. Mean / P95 upper / P99 upper were
20.552 / 46.000 / 62.002 ms. The Coordinator averaged 0.4869 CPU cores
over about 1,171 valid seconds and its sampled RSS peak was 1,757.59 MiB.
The full component table is in the [capacity guide](sandbox-capacity.md#component-load-at-30000-retained-environments).

**Archive.** Scope `2c1246c7-41ac-4ef4-ba8a-55cce2dcc59a`. Scored summary
`off-steady1000-result-r2.json`, SHA-256
`5bf4d5b5a7cae2f0316048af2204fcff694434aae7f714ddc829fa525cf3f50b`.
Scored resource index `off-steady1000-resources-r2.json`, SHA-256
`ed639838178c1957692d1f48e78e161e1f56c9be3e2d3489ee4127d8bd45efda`.

## 1,000-record Coordinator reclamation comparison

**Window and setup.** December 5, 2026. The two cases used real Coordinator
and Redis processes with synthetic Running metadata. Each case had
1,000 records, 60 seconds of warm-up, 180 seconds of `GetEnvironment` load
and 60 seconds of tail sampling. The generator targeted 3,000 RPC/s with
64 concurrent workers and at most 64 requests in flight. Coordinator and
Redis ran in a 4 CPU / 8 GiB runtime container. The generator ran in a
separate 6 CPU / 12 GiB container. These RPCs did not execute sandbox
commands.

**Build identity.** Both cases used the same independent System/glibc
Coordinator ELF, SHA-256
`28e5f086c60f8c308b951de30789f417b55e4b564ce9d2a014fac2da3dd9b0d1`.
It was compiled in CCE from baseline `672fe5b7f813c1ceeb97e2201bf9f664861c3aec`
plus the recorded overlay. The build input manifest SHA-256 was
`712a95d884df14ca2c194fcc702c6a04b6c0d56f65795085c2114e05e5539fd4`.
The final Rust and Cargo inputs were compared by digest with the local
behavior change `039038fa8d49fdfe7f3c8bbb08fdbd1e1b876e02`.

**Load and sampling.** The archived launcher command forms were:

```sh
python3 launch_memory_case.py --name load-glibc-3000 --backend system-history-final \
  --mode load --count 1000 --qps 3000 --seconds 180 --reclaim-seconds 0 --execute
python3 launch_memory_case.py --name load-trim60-3000 --backend system-history-final \
  --mode load --count 1000 --qps 3000 --seconds 180 --reclaim-seconds 60 --execute
```

The launcher ran the archived `adx-coordinator-memory-load` driver with the
matching JSON plan on standard input. CPU and RSS use the sampled
`/proc/PID/stat` values of the same Coordinator PID and start time within the
load window. The generator aggregated the window into a single 100 µs-bucket
histogram for percentiles.

| Reclamation interval | Successful RPCs | Errors | Successful RPC/s | P95 upper µs | P99 upper µs | Mean Coordinator RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Disabled | 539,999 | 0 | 2,999.98 | 300 | 400 | 117.95 |
| 60 seconds | 539,998 | 0 | 2,999.98 | 300 | 300 | 84.36 |

**Archive.** Scope `1768f640-a0b3-486d-8b19-e47c3cbfda1f`. Experiment evidence
index `2026-12-04-adx-coordinator-memory-fix-evidence.json`, SHA-256
`eb147376393fc33e4267d6429a2bce40f4c03d289071eb608ae50ff1812819c6`.
