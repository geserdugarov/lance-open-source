# Distributed scan planning on Ray, December 14, 2026

Grouping small fragments reduced p95 latency for selective reads. Splitting
two large fragments into eight tasks increased p95 for the same query. Every
strategy exceeded the proposed 5% p95 allowance on at least one of the 54
matrix workloads. Even identical baseline runs exceeded the calibration
band on some workloads. These results are exploratory.

## P95 by strategy

The proposed latency limit is 1.05 times the per-fragment baseline on every
workload. Each count below includes a workload only if the strategy met that
limit in all five paired runs. The worst ratio is the largest observed across
all five runs and all workloads in that campaign.

| Build | Strategy | Matrix within limit / 54 | Worst matrix ratio | Stress within limit / 6 | Worst stress ratio |
| --- | --- | ---: | ---: | ---: | ---: |
| Stock | Worker fragment | 39 | 1.212 | 6 | 1.033 |
| Stock | Worker sized | 44 | 2.612 | 6 | 0.603 |
| Native adapter | Worker fragment | 40 | 1.202 | 6 | 1.019 |
| Native adapter | Worker sized | 42 | 2.636 | 6 | 0.601 |
| Native adapter | Prepared fragment | 40 | 1.230 | 6 | 0.862 |
| Native adapter | Prepared sized | 44 | 2.159 | 6 | 0.589 |
| Private scan tasks | Task fragment | 30 | 1.239 | 0 | 1.081 |
| Private scan tasks | Task sized | 44 | 2.450 | 6 | 0.591 |

Across all six stress settings, private sized tasks reached
0.538–0.591 times baseline p95. The per-fragment task strategy's range
crossed 1.05 in every setting. Under the proposed rule, each of those six
comparisons is inconclusive at the 5% margin.

## Task size and index placement

On the stock build, the fully indexed selective query returned 247 rows.
At concurrency 1, grouping 64 small fragments into eight tasks reduced worker
index searches from 64 to eight. Across five runs, worker-sized p95 was
0.163–0.171 times the per-fragment baseline. On two large fragments, splitting
the same query into eight tasks increased worker searches from two to eight
and raised p95 to 1.929–2.003 times baseline. The identical baseline control
stayed within 3% in both comparisons.

The native adapter moved index evaluation to the driver. On the 64-fragment
query above, both sized strategies dispatched eight tasks. In the first run,
worker planning made eight worker searches and reached 9.22 ms p95. Driver
preparation made one driver search and zero worker searches and reached
22.34 ms. The same-build baseline was 53.64 ms. Across the five runs the
respective p95 ratios were 0.168–0.174 and 0.385–0.491.

The private scan-task API showed the same dependence on fragment size. At
concurrency 1 its sized strategy ran the fully indexed selective query at
0.168–0.173 times baseline p95 on 64 small fragments and 2.026–2.137 times
baseline on two large fragments. The paired controls for both workloads
stayed within the 5% band.

On the 256-fragment stress fixture, the native adapter's prepared-sized
strategy dispatched 64 tasks. With 32 concurrent queries and warm sessions,
p95 fell from 5.91–5.96 s at baseline to 3.16–3.22 s. Median time to the
first batch rose from 81–86 ms to 145–161 ms. The driver averaged
1.73–1.75 busy cores during the prepared scans and 1.46 at baseline.

The protocol also proposes a 20% reduction in one metric across all fully
indexed selective workloads. Across the six matrix settings, every strategy
missed that target for each of the three metrics in at least one setting.
The metrics were median time to first batch, driver CPU per query and peak
driver RSS. [Proposed decision rule](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/PROTOCOL.md#proposed-decision-rule)

## Calibration

Each calibration scheduled two copies of the same baseline independently.
The table counts workloads where their p95 ratio stayed in the proposed
0.95–1.05 band in all five runs. The range spans all workloads and runs.

| Build | Matrix within band / 54 | Matrix range | Stress within band / 6 | Stress range |
| --- | ---: | ---: | ---: | ---: |
| Stock | 33 | 0.841–1.139 | 6 | 0.962–1.033 |
| Native adapter | 41 | 0.807–1.183 | 6 | 0.975–1.038 |
| Private scan tasks | 35 | 0.813–1.148 | 6 | 0.974–1.030 |

The control spread leaves a 5% difference unresolved on matrix workloads
outside the band. Each strategy comparison also includes a baseline repeat
in the same process, snapshot, workload and concurrency as the measured arm.
[Proposed decision rule](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/PROTOCOL.md#proposed-decision-rule)

## Run conditions

The 60 independent runs across three builds used ten shared fixture
snapshots. All 6,000 verification cases matched the reference scan's schema
and unordered rows. All 576,000 timed queries returned the verified row
count. The dataset and index fingerprints matched across builds and runs.

The driver and actors ran on one physical host with an eight-core Intel
Core i7-9700K, 31.2 GiB of RAM and ext4 on a Samsung 970 EVO Plus NVMe.
The CPU governor was `performance`. The 1-, 5- and 15-minute load averages
at the start of calibration were 1.27, 0.62 and 0.25, respectively.
Ray was 2.61.0, CPython was 3.12.13
and PyArrow was 25.0.1. Each process used two Lance CPU and two I/O threads,
with OpenBLAS and OpenMP limited to one thread. All three builds used
`release-with-debug` on the same Lance 16.0.0-beta.15 base.
[Build revisions, binary hashes and verification](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#verify-the-build-under-test)

The matrix used four actors and 262,144-row fixtures with 64 small fragments,
two large fragments or 16 skewed fragments, at concurrency 1 and 4. Stress
used eight actors, 16,777,216 rows in 256 fragments, and concurrency 1, 8
and 32. Its selective query returned 15,888 rows after sparse deletions.
Both campaigns used a warm OS page cache. Stress also varied whether Lance
sessions were reused or recreated before each wave.
[Fixture and timing settings](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#timed-protocol)

## Reproduce the measurements

The benchmark branch tracks newer Lance revisions. To reproduce the
December 14 runs, fetch the tagged harness and create separate worktrees
for it and the two public builds. Run these commands from the repository root.

```sh
repo=https://github.com/geserdugarov/lance-open-source.git
git fetch "$repo" tag distributed-scan-harness-11499
git fetch "$repo" refs/heads/perf/u0-native-11499
checkouts=$(mktemp -d)
git worktree add --detach "$checkouts/bench" distributed-scan-harness-11499
git worktree add --detach "$checkouts/stock" 4e04fbd99571faa5ec21a6c02baccbe4f792e1be
git worktree add --detach "$checkouts/adapter" 961d050b4fa077a7ce01742c75cc0dd99f73dadf
cd "$checkouts/bench"
lance_checkout="$checkouts/stock"
```

Follow the [build instructions](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#reproduce) for stock.
Return to `$checkouts/bench`, set `lance_checkout="$checkouts/adapter"` and
repeat the setup with the [native adapter feature](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#measuring-a-native-candidate).
The private scan-task run requires access to [its listed revision](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#verify-the-build-under-test).
Use the same fixture directory for all three builds.

For each build, run the [calibration and comparison commands](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/PROTOCOL.md#calibration-and-comparison)
for both `matrix` and `stress`. Replace the comparison block's `arms` line
with the matching line below. The runner adds both baseline controls,
shuffles arm order with seeds 11499–11503 and starts a fresh process for
each repetition.

| Build | Bash assignment |
| --- | --- |
| Stock | `arms=(worker-fragment worker-sized)` |
| Native adapter | `arms=(worker-fragment worker-sized prepared-fragment prepared-sized)` |
| Private scan tasks | `arms=(task-fragment task-sized)` |

The commands write observations and reports to a local temporary directory
(`$run_dir`). Use the per-case reports for absolute measurements. The paired
reports divide each arm's measurements by the same build's baseline for the
same workload and repetition. For the first table, count workloads with
`p95_ms_ratio_max <= 1.05` per strategy and take the largest maximum. For
calibration, also require `p95_ms_ratio_min >= 0.95` on `baseline-repeat`.
