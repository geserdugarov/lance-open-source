# Distributed scan planning

This benchmark compares where Lance evaluates a scalar index and where workers
apply the remaining predicate. The December 15 rerun compares stock with
the portable scan tasks from PR #12666 on Lance 16.0.0-beta.18. The
December 14 exploratory campaign also measured a native adapter.
Formal qualification awaits agreement on the workload matrix and thresholds.
The earlier pilot measured a Python allowlist implementation on one host.
[Stock vs. PR #12666](results/2026-12-15-pr12666/README.md) · [Three-build exploratory results](results/2026-12-14/README.md) · [Pilot results](results/README.md) · [Proposed protocol](PROTOCOL.md) · [Issue #11499](https://github.com/lance-format/lance/issues/11499)

The cross-node checks exercised the pilot implementation. The placement
protocol can also be run with a candidate build on each host. [Cross-node checks and protocol](cluster.md)

## Reproduce

Commit only Markdown summaries and reproduction instructions under
`results/`. Keep raw observations and generated CSV reports outside the
checkout. See the [stock and PR rerun](results/2026-12-15-pr12666/README.md#reproduce-the-comparison),
[pilot](results/README.md#reproduce-the-pilot) and
[three-build campaign](results/2026-12-14/README.md#reproduce-the-measurements)
for the commands and settings used in each run.

Keep one checkout of this benchmark and a separate checkout for each Lance
build under test. Set `lance_checkout` to the absolute path of the target
checkout. From the benchmark checkout, create an import directory containing
only its `ci_benchmarks` package. This lets Python load the harness from here
and `lance` from the target environment.

```sh
bench_checkout=$(git rev-parse --show-toplevel)
bench_imports=$(mktemp -d)
ln -s "$bench_checkout/python/python/ci_benchmarks" "$bench_imports/ci_benchmarks"
export PYTHONPATH="$bench_imports"
export LANCE_CPU_THREADS=2 LANCE_IO_THREADS=2 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
fixture_root="$HOME/dscan-fixtures"
cd "$lance_checkout/python"
```

For the stock and private scan-task builds, install the optimized extension
as shown below. The [native adapter](#measuring-a-native-candidate) needs
an additional Cargo feature.

```sh
MATURIN_PEP517_ARGS='--profile release-with-debug' \
    make install UV_SYNC='uv sync --locked --python 3.12 --reinstall-package pylance'
```

Verify a small scan before starting a campaign.

```sh
uv run --no-sync python -m ci_benchmarks.distributed_scan \
    --data-dir "$fixture_root" --rows 4096 --layout large --index-coverage partial --scan selective \
    --arm baseline,worker-fragment --workers 2 --queries 1 --verify --output /tmp/dscan-local.json
```

Run the same benchmark command in another build's environment with the same
import directory and fixtures for an A/B comparison. Use separate output
paths. The JSON records the harness path and revision, the imported Lance
package path and revision, and the SHA-256 of the loaded native extension.
On a build with `LanceScanner.plan_splits`, add `worker-sized` and
`--target-rows 1024` to compare sized tasks.
[Python setup](../../../AGENTS.md) · [Standalone runner and fixtures](multiprocessing.md)

To run the same strategies on Ray with Python 3.11–3.14, supply its pinned
dependency for the invocation. The smoke campaign also verifies a query that prunes to two
fragments across the BTree coverage boundary and checks early close.

```sh
uv run --no-sync --with 'ray==2.61.0' python -m ci_benchmarks.distributed_scan.ray_benchmark \
    --data-dir "$fixture_root" --campaign smoke --arms baseline worker-fragment --output /tmp/dscan-ray.json.gz
uv run --no-sync python -m ci_benchmarks.distributed_scan.report /tmp/dscan-ray.json.gz
```

### Measuring a native candidate

The prepared strategies use a Python adapter supplied by the Lance build
under test. The experimental implementation on `perf/u0-native-11499`
exposes the Rust filtered-read planner and V2 protobuf codec through a Cargo
feature. Set `lance_checkout` to the candidate checkout and follow the
[import setup](#reproduce) above. Build with the same profile as the baseline.

```sh
cd "$lance_checkout/python"
MATURIN_PEP517_ARGS='--profile release-with-debug --features distributed-scan-bench' \
    make install UV_SYNC='uv sync --locked --python 3.12 --reinstall-package pylance'
uv run --no-sync python -m ci_benchmarks.distributed_scan \
    --data-dir "$fixture_root" --rows 4096 --layout large --index-coverage partial --scan selective \
    --arm baseline,worker-fragment,worker-sized,prepared-fragment,prepared-sized \
    --target-rows 1024 --workers 2 --queries 1 --verify --output /tmp/dscan-native.json
uv run --no-sync --with 'ray==2.61.0' python -m ci_benchmarks.distributed_scan.ray_benchmark \
    --data-dir "$fixture_root" --campaign smoke --output /tmp/dscan-native-ray.json.gz
```

The default adapter module is `lance._distributed_scan_bench`. Set
`DSCAN_PLANNING_ADAPTER` to measure a different implementation of the same
interface. Its `prepare(scanner, scopes)` receives a Lance scanner and task
scopes (fragment IDs and, for a sized task, the
`(fragment_id, row_offset, row_count)` slices of its split). It returns one
opaque byte string per scope, the number of driver index searches, the number
of fragments with residual filters, and the total encoded selection bytes.
`read_prepared(dataset, plan, columns, batch_size, callback)` returns an
Arrow batch reader. Both transports use this interface. The baseline and
worker strategies work through the ordinary dataset scanner.

The scan task strategies run on a build that provides the experimental
`LanceDataset._plan_scan_tasks` and `_execute_scan_task` entry points. The
campaigns leave them out by default: name `task-fragment` and `task-sized`
with `--arm` or `--arms`.

### Verify the build under test

Run the test file from the benchmark checkout with the target build's
interpreter. The suite checks snapshot pinning, worker-side residual filters,
physical slice bounds, and paired reports from independent Ray processes.

```sh
uv run --no-sync --with 'ray==2.61.0' python -m pytest -q --import-mode=importlib \
    "$bench_checkout/python/python/tests/test_distributed_scan_benchmark.py"
```

The [December 15 build verification](results/2026-12-15-pr12666/README.md#builds-and-verification)
records the revisions, binary hashes and test results for stock and PR #12666.

The December 14 campaign used the harness preserved by the
[`distributed-scan-harness-11499` tag](https://github.com/geserdugarov/lance-open-source/tree/distributed-scan-harness-11499)
(`d4c05a77c`). All three `release-with-debug` builds used Lance
`4e04fbd99` (16.0.0-beta.15) as their base. To repeat the measurements,
use the [pinned checkouts](results/2026-12-14/README.md#reproduce-the-measurements).

The table gives the results of the test command above with CPython 3.12.13,
PyArrow 25.0.1 and Ray 2.61.0. Tests requiring an arm from a different build
were skipped.

| Build | Source commit | Native extension SHA-256 | Passed | Skipped |
| --- | --- | --- | ---: | ---: |
| Stock | `4e04fbd99` | `0c6209fd7311308bb0a98fde42ad7043d1ae30e197f785d6870fce19008de4e1` | 112 | 12 |
| Native adapter | `961d050b4` | `086f9988ff40209f53dec5aa239887302faa1816dc7de71030471a9b5944ae6a` | 119 | 5 |
| Private scan tasks | `273b55457` | `1ea4a24d8355928462a06c661097eeb4ae3cd8018b4dc026617872c11b0fd099` | 117 | 7 |

## Strategies

| Strategy | Driver | Worker |
| --- | --- | --- |
| `baseline` and `baseline-repeat` | Enumerate all live fragments through the same code path in two independent cases | Open the pinned snapshot and run one filtered scanner per fragment |
| `worker-fragment` | Prune by metadata and dispatch each candidate | Run the same filtered scanner |
| `worker-sized` | Divide the scan into row-capped splits with the scanner's `plan_splits` | Run the same filtered scanner on the split's fragment slices |
| `prepared-fragment` | Evaluate the native index plan once, then serialize each candidate's physical selection and residual filter | Decode the task and read its selected rows, evaluating the residual on uncovered rows |
| `prepared-sized` | Intersect the same native plan with each of those splits | Execute the scoped plan and project the requested columns |
| `task-fragment` | Plan one scan task per candidate fragment with `_plan_scan_tasks` and send the shared descriptor with each task's assignment | Run the task with `_execute_scan_task`, which applies every predicate |
| `task-sized` | Plan the same scan with a cap on each task's physical rows | Run the task the same way |

All strategies use the same batch size and early materialization. The task
arms require a build whose `_execute_scan_task` accepts `batch_size`,
`late_materialization` and `scan_stats_callback`. The workers report index
searches, scan bytes and scanned rows for each fully consumed task.
The Ray campaign uses round-robin assignment and one outstanding Arrow batch
request per actor and query. Each prepared task carries a snapshot-bound filtered-read
protobuf. An explicit empty selection produces an empty stream. Early
materialization keeps the benchmark's top-level projections inside the read.

## Timed protocol

| Campaign | Fixture and queries | Actors | Concurrent queries | Sessions | Queries per case × independent runs |
| --- | --- | ---: | --- | --- | --- |
| `smoke` | 4,096 rows, partial coverage and pruning control | 2 | 1, 2 | warm | 2 × 1 |
| `matrix` | 262,144 rows in 64 small, two large, or 16 skewed fragments. Selective and broad filters, complete/partial/absent coverage, and a prunable query | 4 | 1, 4 | warm | 96 × 5 |
| `stress` | 16,777,216 rows in 256 fragments, complete BTree coverage, selective filter | 8 | 1, 8, 32 | warm, fresh | 96 × 5 |

A skewed fixture puts half its rows in one fragment. The sizing targets are 512,
32,768 and 262,144 physical rows for smoke, matrix and stress, respectively.
The fixtures have sparse deletions. Every matrix layout and BTree coverage
includes a query that prunes by a ZoneMap on sequential IDs and applies a
broad key predicate. It retains two adjacent fragments in the small and
skewed layouts, crossing the boundary of a partial BTree. In the two-fragment
layout it retains the second fragment. The driver checks the exact candidate IDs.

Each independent run starts a new driver process, a new local Ray instance,
and new actors. Arm order is shuffled within each workload with a recorded
seed. A reference scan and a distributed verification query run outside the
timed interval. Warm cases share sessions after a warm-up wave. Fresh cases
replace driver and worker sessions before each measured wave, including after
verification. Queries in one wave share the new sessions. The driver opens a
pinned handle for I/O counters before the wave. These runs use the warm OS
page cache. The standalone runner also offers local page-cache eviction.
[Standalone cache controls](multiprocessing.md#cache-control-and-its-limitations)

Query latency includes pinned open through end-of-stream. First-batch time is
measured at the driver. Per-wave metrics include driver CPU, starting and peak
RSS, elapsed wall time and actor CPU. The CSV reports absolute driver peak
RSS and maximum same-wave peak growth when phase-local peaks are available.
CPU seconds divided by wave wall time gives average busy cores for the driver
and for all actors combined. Index searches, residual fragment count, physical
rows scanned, storage bytes and serialized task sizes help identify where the
work occurred. The driver search count covers scalar index evaluation during
query preparation. The residual count covers fragments with predicates in
the prepared plan. Candidate fragment counts measure metadata pruning.
Use the paired report for the spread of within-run ratios.
[Calibration, commands and decision rule](PROTOCOL.md)
