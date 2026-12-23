# Stock and rebased PR #12666 on Ray, December 22, 2026

Each direct comparison pairs the PR task with the stock worker scan at the
same task size, workload and repetition seed. Each build runs in its own
process. A PR/stock p95 ratio below 1 means the PR finished sooner.

**Across all 30 stress pairs, PR per-fragment p95 was 1.3–5.2% higher
than stock.** The December 15 range was 7.7–13.8%. Sized-task p95 ranged
from 0.7% lower to 9.7% higher than stock on December 22. In every stress
setting, each strategy had at least one repetition within 5% of stock.
At 32 concurrent queries with warm sessions, median p95 across runs was
5.97 s for stock and 6.15 s for the PR with per-fragment tasks. Sized tasks
took 3.37 s on stock and 3.40 s on the PR.

On the 54 matrix workloads, **none of the sized-task comparisons showed a
difference over 5% in the same direction in all five repetitions**. The PR
per-fragment scan was more than 5% slower in all five repetitions on two
workloads, down from 13 in the December 15 run. In both of those two
workloads, at least one repeated-baseline control fell outside the ±5%
band, leaving differences at that margin inconclusive. For the fully indexed
selective query at concurrency 1, the PR/stock sized-task p95 ratio was
0.987–1.004 with 64 small fragments and 1.001–1.041 with two large ones.
[P95 by matched workload](matched-p95.md) · [December 15 comparison](../2026-12-15-pr12666/README.md)

## P95 by strategy

Each count is the number of workloads where p95 stayed at or below 1.05
times that build's own per-fragment baseline in all five runs. The worst
ratio is the largest observed across all workloads and runs.

| Build | Strategy | Matrix within limit / 54 | Worst matrix ratio | Stress within limit / 6 | Worst stress ratio |
| --- | --- | ---: | ---: | ---: | ---: |
| Stock | Worker fragment | 41 | 1.236 | 6 | 1.030 |
| Stock | Worker sized | 43 | 2.565 | 6 | 0.569 |
| PR scan tasks | Task fragment | 36 | 1.192 | 4 | 1.080 |
| PR scan tasks | Task sized | 42 | 2.394 | 6 | 0.609 |

During calibration, two independently timed copies of the baseline stayed
within ±5% on 38/54 stock and 37/54 PR matrix workloads and all six stress
settings. During comparison the matrix counts were 34/54 and 41/54.
Five stress settings passed both builds' control checks. At concurrency 1
with warm sessions, the PR baseline repeat reached 1.063 times baseline.
Small differences there are inconclusive under the proposed decision rule.
[Protocol](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/PROTOCOL.md#proposed-decision-rule)

## Whole-fragment slice probe

On the rebased stock build, a slice over a whole fragment took
0.994–1.022 times as long as a regular fragment scan across the seven
workloads (median paired ratios). On December 15, the range on fixtures
with a BTree alone was 1.106–1.825. On the rebased PR build, the largest
median task/slice ratio was 1.130 for the fully indexed selective query
on 64 fragments. The probe ran on the same host after Ray finished.

| Fragments | BTree | Query | Stock fragment / slice (ms) | Slice/fragment | PR slice / task (ms) | Task/slice |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 64 | complete | broad | 276.5 / 274.8 | 0.994 (0.978–1.005) | 270.5 / 272.7 | 1.008 (0.999–1.033) |
| 64 | complete | selective | 37.3 / 38.0 | 1.022 (0.953–1.086) | 38.0 / 42.9 | 1.130 (1.021–1.194) |
| 64 | partial | broad | 105.7 / 105.6 | 0.999 (0.948–1.010) | 105.2 / 106.6 | 1.014 (0.997–1.077) |
| 64 | partial | selective | 40.4 / 40.7 | 1.021 (0.951–1.067) | 41.7 / 44.4 | 1.067 (1.037–1.160) |
| 64 | absent | broad | 48.4 / 49.5 | 1.021 (1.005–1.038) | 51.2 / 52.8 | 1.033 (1.015–1.082) |
| 64 | absent | selective | 46.1 / 46.8 | 1.019 (0.993–1.033) | 48.4 / 50.3 | 1.041 (1.012–1.071) |
| 256 | complete | selective | 298.8 / 304.4 | 1.018 (1.013–1.029) | 300.3 / 310.1 | 1.034 (1.027–1.037) |

Times are median whole-pass times. Ratios pair scans within each pass and
show the median with the minimum and maximum in parentheses. One process
rotated the strategies for 40 passes on the 64-fragment fixtures and 15 on
the 256-fragment fixture, after two untimed verification passes.
[Probe script and conditions](../2026-12-15-pr12666/slice-probe.md#reproduce-the-probe)

## Builds and verification

Stock is the parent of the rebased PR, `e5b4451d6df548f42e4ba0aed6ac4ed1fd3ab2b0`
(Lance 17.0.0-beta.2). The scan-task build adds the single PR commit
`84edf471c5668c8ae9b07fa9b6fc135c3a52f7fe` and the benchmark Python
binding. The binding sets batch size, early materialization and the scan
statistics callback on the worker. Both builds use the rebased harness
`37852bbdcb34c4e17a08af09b4eca609b8e02523`. Its Python runner and
benchmark tests match those used on December 15.
[PR revision](https://github.com/lance-format/lance/commit/84edf471c5668c8ae9b07fa9b6fc135c3a52f7fe) · [Benchmark binding](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/patches/pr12666-benchmark-binding.patch)

Both extensions were compiled on `blue-vova` with `release-with-debug`.
The driver and actors shared an eight-core Intel i7-9700K on the
`performance` governor. Both builds used CPython 3.12.13, PyArrow 26.0.1
and Ray 2.61.0. Each process used two Lance CPU and two I/O threads, with
OpenBLAS and OpenMP limited to one thread.

| Build | Source commit | Native extension SHA-256 | Benchmark tests passed | Feature-specific skips |
| --- | --- | --- | ---: | ---: |
| Stock | `e5b4451d6` | `93df2222ed353530754f9b6adbb3d99eef799362bd23738a49c9293a72bdb713` | 112 | 12 |
| PR with benchmark binding | `e78de2abd` | `7471d31e08ce2f967b756575199e52680b25e172a108916cec715520e7b0ebd6` | 117 | 7 |

The PR build also returned the expected rows with two-row batch bounds and
rejected a foreign task assignment and a handle opened at a newer version.
The Ray campaign ran from 12:03 to 17:07 Novosibirsk time. Across all
40 process runs, 3,600 untimed cases matched the reference schema and
unordered rows, and all 345,600 timed queries returned the verified row
count. The ten dataset and index fingerprints matched across both builds
and all repetitions.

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
pr=84edf471c5668c8ae9b07fa9b6fc135c3a52f7fe
git fetch https://github.com/lance-format/lance.git "$pr"
builds=$(mktemp -d)
git worktree add --detach "$builds/stock" "$pr^"
git worktree add --detach "$builds/tasks" "$pr"
git -C "$builds/tasks" apply --index -C1 "$patch"
test "$(git -C "$builds/tasks" write-tree)" = 1945d803611e4fabe35cff6dbfebb3ce220c7c02
git -C "$builds/tasks" commit -m 'perf(bench): bind the rebased PR 12666 task reader to the Ray harness'
```

Build both worktrees with the repository's `release-with-debug` profile and
run the benchmark test file with each interpreter. Use one fixture directory,
one results directory per build and the same harness for both.
[Build and verification commands](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#reproduce)

Run baseline calibration, then the comparison, for both `matrix` and
`stress`. The two baseline controls run in each comparison process.

| Build | Comparison arms |
| --- | --- |
| Stock | `arms=(worker-fragment worker-sized)` |
| PR scan tasks | `arms=(task-fragment task-sized)` |

The matrix uses four actors, three layouts, three levels of index coverage,
three predicates and query concurrency 1 or 4. Stress uses eight actors and
256 fragments at concurrency 1, 8 or 32, with warm and fresh Lance sessions.
Both campaigns use a warm OS page cache. Each case measures 96 queries at
each of five repetition seeds. [Campaign commands](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/PROTOCOL.md#calibration-and-comparison)
