# Stock and PR #12666 on Ray, December 15, 2026

The comparison matches a stock worker scan with a PR scan task at the same
task size, on the same fixture and with the same repetition seed. Each build
runs in its own processes. The ratio is the PR's p95 latency divided by
stock's p95 latency. A ratio below 1 means the PR finished sooner.

**On the 256-fragment stress fixture, PR per-fragment scans took 7.7–13.8%
longer than matched stock scans across all 30 workload/repetition pairs.
PR sized scans ranged from 2.1% faster to 3.9% slower than stock.** With
32 concurrent queries and warm sessions, the median of the five p95 values
was 5.89 s on stock and 6.45 s on the PR for per-fragment scans. Sized
scans reached 3.44 s on stock and 3.46 s on the PR.

On the 54 matrix workloads, the PR's sized tasks were never consistently
5% faster or 5% slower than stock's sized worker scans across all five
repetitions. For the fully indexed selective query at concurrency 1, the
PR/stock p95 ratios were 0.976–1.008 on 64 small fragments and 0.991–1.024
on two large fragments. For one task per fragment, the PR took over 5%
longer than stock in all five repetitions on 13 matrix workloads. Nine of
those 13 passed both control checks on both builds.
[P95 by workload](matched-p95.md)

A per-fragment scan task reads its fragment as a slice. In a single-process
probe on the stock build, a slice over a whole fragment took 1.106–1.825
times as long as a scan of that fragment on fixtures with a BTree, and
1.036–1.039 times without one. On the PR build, running the slice as a scan
task added at most 0.07 ms per task. Both sized strategies read slices on
both builds. [Whole-fragment slice probe](slice-probe.md)

## P95 by strategy

The denominator in this table is each build's own per-fragment baseline.
A workload is within the proposed limit if the strategy's p95 was at most
1.05 times baseline in every repetition. The worst ratio is the maximum
across all workloads and repetitions.

| Build | Strategy | Matrix within limit / 54 | Worst matrix ratio | Stress within limit / 6 | Worst stress ratio |
| --- | --- | ---: | ---: | ---: | ---: |
| Stock | Worker fragment | 42 | 1.214 | 6 | 1.022 |
| Stock | Worker sized | 43 | 2.353 | 6 | 0.607 |
| PR scan tasks | Task fragment | 30 | 1.360 | 0 | 1.138 |
| PR scan tasks | Task sized | 43 | 2.657 | 6 | 0.604 |

During calibration, independent copies of the baseline stayed within ±5%
on 37/54 stock and 36/54 PR matrix workloads. In the comparison runs they
stayed within that band on 41/54 stock and 35/54 PR matrix workloads.
Both builds passed both control checks in all six stress settings.
[Proposed decision rule](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/PROTOCOL.md#proposed-decision-rule)

## Builds and verification

Both extensions were compiled on the timing host, `blue-vova`, on upstream
Lance `e4942f22c34663162e51c05c083dfba70d14d118` (16.0.0-beta.18) using
the repository's `release-with-debug` profile. The scan-task build includes
the three commits under review, `38001093b`, `f75c69dd6` and `d66bc70a1`,
cherry-picked in order. The benchmark binding exposes the PR's Rust planner
and executor to PyO3. A worker hook sets the same batch size, early
materialization and scan-statistics callback as stock. Table and assignment
validation, predicate decoding, fragment slices and row reads follow the PR
implementation. [PR #12666 at the measured revision](https://github.com/lance-format/lance/pull/12666/commits/d66bc70a1dd67d18bc9cdedb436512a6b0dd3713) · [Benchmark binding patch](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/patches/pr12666-benchmark-binding.patch)

| Build | Source commit | Native extension SHA-256 | Benchmark tests passed | Feature-specific skips |
| --- | --- | --- | ---: | ---: |
| Stock | `e4942f22c` | `59ad0701750da10170d5a956958fbaaa227a8a3c99fac8cc2ad174e89fb98219` | 112 | 12 |
| PR scan tasks | `d62391c5a` | `2d0c986435dbcd69e1b17c8367be029f762876e9f80289723b8aa263ee061b8e` | 117 | 7 |

A separate check on the PR build verified exact rows and two-row batch bounds
for a split, filtered scan. Its executor rejected both an assignment from
another plan and a handle opened at a newer dataset version.

## Measurement

The remote campaign ran from 14:51 to 19:55 Novosibirsk time (5 h 04 min).
Across all 40 process runs, 3,600 untimed verification cases matched the
reference scan's schema and unordered rows. All 345,600 timed queries
returned the verified row count. The data and index fingerprints for the
ten fixture snapshots matched across builds and repetitions.

Both builds used harness `82ff1f4ee`, CPython 3.12.13, Ray 2.61.0 and
PyArrow 25.0.1. The driver and actors shared an eight-core Intel i7-9700K
with 31.2 GiB RAM. Each process used two Lance CPU and two I/O threads, with
OpenBLAS and OpenMP limited to one thread. The OS page cache was warm.

The matrix used four actors, 262,144 rows, three fragment layouts, three
levels of index coverage, three predicates and concurrency 1 or 4. Stress
used eight actors, 16,777,216 rows in 256 fragments, concurrency 1, 8 or
32, and warm or fresh Lance sessions. Each case measured 96 queries in
each of five independent process runs. [Fixture and timing settings](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#timed-protocol)

Each build ran calibration with two independently scheduled copies of the
per-fragment baseline. The comparison repeated both controls alongside
`worker-fragment` and `worker-sized` on stock, or `task-fragment` and
`task-sized` on the PR build. [Strategy definitions](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#strategies)

The [matched p95 table](matched-p95.md) includes all 54 matrix workloads
and six stress workloads. The control column shows whether each build's
repeated baseline stayed within ±5% in calibration and in the comparison
itself. A small difference on a workload with a noisy control is inconclusive.
[December 14 exploratory comparison](../2026-12-14/README.md)

## Reproduce the comparison

Use the archived runner, tests and binding for PR #12666. The runner and
tests match the `distributed-scan-harness-11499` tag. The tree check below
verifies the build with the patch applied.

```bash
harness=01db4730e3c67f8f56c3ebc94f80b9cee79840a5
git fetch https://github.com/geserdugarov/lance-open-source.git "$harness"
bench_checkout=$(mktemp -d)
git worktree add --detach "$bench_checkout" "$harness"
cd "$bench_checkout"
patch="$bench_checkout/python/python/ci_benchmarks/distributed_scan/patches/pr12666-benchmark-binding.patch"
upstream_url=https://github.com/lance-format/lance.git
base=e4942f22c34663162e51c05c083dfba70d14d118
pr=d66bc70a1dd67d18bc9cdedb436512a6b0dd3713
git fetch "$upstream_url" "$base" "$pr"
builds=$(mktemp -d)
git worktree add --detach "$builds/stock" "$base"
git worktree add --detach "$builds/tasks" "$base"
git -C "$builds/tasks" cherry-pick -x 38001093b f75c69dd6 "$pr"
git -C "$builds/tasks" apply --index "$patch"
test "$(git -C "$builds/tasks" write-tree)" = a5fb75568df85746138b54b95969dcc8ee1f9143
git -C "$builds/tasks" commit -m 'perf(bench): expose the PR scan-task reader to the Ray harness'
```

Follow the [build and verification instructions](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#reproduce)
for each worktree using `release-with-debug`. Use the same fixture directory
for both builds and a separate output directory for each. Run calibration
and comparison for both `matrix` and `stress` with these comparison arms.
[Campaign commands](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/PROTOCOL.md#calibration-and-comparison)

| Build | Comparison arms |
| --- | --- |
| Stock | `arms=(worker-fragment worker-sized)` |
| PR scan tasks | `arms=(task-fragment task-sized)` |
