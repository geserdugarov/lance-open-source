# Distributed scan planning on Ray

Where should a distributed engine evaluate a scalar predicate, and how much
does fragment size change the answer? This benchmark executes five strategies
with the same Lance snapshot, projection, workers and result transport. It
provides measurements for the portable scan task proposal. [Lance issue #11499](https://github.com/lance-format/lance/issues/11499)

[Read the single-host results](results/README.md) · [Per-case CSV](results/summary.csv) · [Raw JSON (gzip)](results/ray-matrix.json.gz)

[Cross-node correctness check and comparison protocol](cluster.md)

## Reproduce

From a Linux checkout of this branch, install the repository's Rust
toolchain, `uv` (tested with 0.13.13) and `protoc`, then run the following
from the repository root.
Ray is pinned in the optional `distributed-scan` dependency group. [Python setup](../../../AGENTS.md)

```sh
cd python
MATURIN_PEP517_ARGS='--profile release-with-debug' \
    make install UV_SYNC='uv sync --locked --python 3.12 --group distributed-scan --reinstall-package pylance'
export LANCE_CPU_THREADS=2 LANCE_IO_THREADS=2 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
uv run --no-sync python -m ci_benchmarks.distributed_scan.ray_benchmark \
    --campaign matrix --output /tmp/dscan.json.gz
uv run --no-sync python -m ci_benchmarks.distributed_scan.report /tmp/dscan.json.gz > /tmp/dscan.csv
```

For a two-actor smoke run, replace `--campaign matrix` with `--campaign smoke`.
The smoke run checks all five strategies with a partially indexed fixture, one
and two simultaneous queries, and a separate fragment-pruning control. The
runner also opens and closes a query after its first batch. All fixtures are
generated locally under `~/dscan-fixtures`. Use `--data-dir` to change this path.
The [local multiprocessing runner](multiprocessing.md) documents fixture
generation, fingerprints and additional cache and transport controls.

## Strategies

| Name | Driver | Worker |
| --- | --- | --- |
| `baseline` | Enumerate all live fragment IDs | Reopen the pinned dataset and run a filtered scanner per fragment |
| `worker-fragment` | Call `fragment_ids(filter=...)` and dispatch each candidate | Same scanner as baseline |
| `worker-sized` | Group candidate fragments or slice an oversized fragment by physical row count | Run one filtered scanner per group or slice |
| `prepared-fragment` | Scan matching row IDs and physical addresses once and encode a Roaring allowlist per candidate fragment | Project selected rows using the scanner's allowlist |
| `prepared-sized` | Prepare the same selection for the same scopes as `worker-sized` | Project selected rows using the scanner's allowlist |

Sizing targets 32,768 physical rows. A worker expresses a slice with a
half-open `_rowaddr` predicate. Preparation materializes the matching IDs
on the driver, partitions them by physical address and includes the encoded
selection in each task. These are benchmark implementations on existing
scanner interfaces. A native split operator, a compressed index-result codec
or a preparation budget could change their costs.

## Timed protocol

- **Data.** Each fixture has 262,144 rows in 64 small or two large fragments.
  The nullable `key` column has complete, partial or absent BTree coverage.
  About 1% of the rows are deleted. Queries select `key = 17` or `key >= 50`
  and project `id, key, payload`, including a variable-width string.
- **Pruning control.** A separate copy of the 64-fragment fixture has a
  ZoneMap on sequential `id` and no deletions. The query projects `id` for
  `8192 <= id < 16384`. Candidate pruning must retain fragments 2 and 3,
  and both strategies must return the same 8,192 IDs.
- **Placement.** One local Ray driver and two single-CPU actors share the
  filesystem. Tasks go round-robin. The driver pulls one Arrow batch at a
  time per query and actor. Batch size is 8,192 rows. A barrier starts the
  two queries in each concurrent wave together.
- **Cache and order.** Each case starts with fresh Lance sessions. An untimed
  query checks the exact schema and unordered row multiset against an unsplit
  scan. One warm-up wave precedes 20 timed queries. The OS page cache is warm.
  A fixed seed shuffles strategies within each workload.
- **Timing.** Wall time covers the pinned open, planning, serialization, Ray
  dispatch, worker open and scan, batch delivery and the end-of-stream reply.
  First-batch latency is measured on the driver. Ray startup and verification
  are outside the timed interval. The raw file includes each query and task's
  active scanner time. Task skew is the longest active time divided by the mean
  within each query. Payload bytes count serialized assignments.
- **Resources.** Driver CPU is total process CPU per wave divided across its
  queries. Peak RSS is absolute process memory with the Linux high-water mark
  reset before each wave on the driver and each measured case on the actors.
  Store counters cover the whole measured case. Index searches count actual
  scalar index evaluations, including cached searches.
- **Interpretation.** The issue discussion proposed a maximum 5% p95 regression
  in every workload and at least a 20% selective-workload improvement in driver
  CPU, RSS or first-batch latency. These are discussion thresholds. This campaign
  is exploratory and single-host. [Threshold proposal](https://github.com/lance-format/lance/issues/11499#issuecomment-7263823485)
