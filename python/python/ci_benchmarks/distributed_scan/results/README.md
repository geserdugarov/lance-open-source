# Distributed scan planning on Ray

This **single-host pilot** measured the cost of grouping Ray tasks, filtering
slices by row address and preparing Python row-ID allowlists. It leaves the
choice of native planning placement open. Each case had one run of 20 queries,
and the proposed thresholds were still under discussion. [Qualification protocol](../PROTOCOL.md) · [Issue discussion](https://github.com/lance-format/lance/issues/11499#issuecomment-7263823485)

## Reproduce the pilot

Use the [pilot source](https://github.com/geserdugarov/lance-open-source/tree/0c05ea07bc6299df21cb825f89995112bd0ea709)
for the original Python allowlist strategies and two-actor matrix. From
the repository root on Linux with Rust, `uv` and `protoc` installed, run
the following in a fresh shell. The worktree, observations and per-case
report stay in a temporary directory.

```sh
git fetch https://github.com/geserdugarov/lance-open-source.git tag distributed-scan-harness-11499
pilot=$(mktemp -d)
git worktree add --detach "$pilot/source" 0c05ea07bc6299df21cb825f89995112bd0ea709
cd "$pilot/source/python"
MATURIN_PEP517_ARGS='--profile release-with-debug' \
    make install UV_SYNC='uv sync --locked --python 3.12 --group distributed-scan --reinstall-package pylance'
export LANCE_CPU_THREADS=2 LANCE_IO_THREADS=2 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
uv run --no-sync python -m ci_benchmarks.distributed_scan.ray_benchmark \
    --data-dir "$pilot/fixtures" --campaign matrix --output "$pilot/matrix.json.gz"
uv run --no-sync python -m ci_benchmarks.distributed_scan.report \
    "$pilot/matrix.json.gz" > "$pilot/cases.csv"
```

## Observations

Each ratio divides the strategy's p95 by the per-fragment baseline's p95
on the same workload. The layout columns give the median across 12 workloads
each, covering two predicates, three levels of BTree coverage and one or two
concurrent queries. The separate pruning control is excluded.

| Strategy | 64 small fragments | 2 large fragments | Worst ratio | Workloads over 1.05 |
| --- | ---: | ---: | ---: | ---: |
| Worker planning, per fragment | 1.00 | 1.00 | 1.10 | 2 / 24 |
| Worker planning, sized | 0.29 | 2.10 | 4.23 | 12 / 24 |
| Driver-prepared, per fragment | 0.86 | 1.34 | 1.73 | 10 / 24 |
| Driver-prepared, sized | 0.33 | 1.82 | 3.06 | 10 / 24 |

- With a complete BTree and one selective query, grouping 64 fragments into
  eight tasks reduced worker searches from 64 to eight and the observed p95
  from 91.11 to 14.80 ms. On two large fragments and two actors, eight tasks
  expressed as `_rowaddr` filters raised searches from two to eight and p95
  from 4.02 to 16.72 ms. These timings include repeated fragment reads.
- For the broad fully indexed query on 64 fragments, preparing 235,851 logical
  row IDs in Python increased median first-batch time from 4.39 to 32.33 ms.
  This includes driver filtering, Python list conversion and Roaring encoding.
  With partial or absent BTree coverage, the driver also read uncovered data.
- The repeating key predicates retained every fragment. A separate ZoneMap
  control retained two of 64 fragments and returned the same 8,192 IDs. The
  observed p95s were 45.76 and 3.62 ms.
- The two per-fragment worker strategies sent identical tasks in the 24 key
  workloads. One strategy also called driver-side pruning. Their p95 ratios
  ranged from 0.943 to 1.098. That spread and the single repetition leave
  differences around the proposed 5% threshold unresolved. Absolute RSS also
  varied with run order. The pilot did not measure starting RSS for each
  wave, so peak growth cannot be calculated.

## Run conditions

On 2026-12-09, the Ray 2.61.0 driver and its two actors ran on one dedicated
host with an eight-core Intel Core i7-9700K, 31.2 GiB RAM and an ext4
filesystem on a Samsung 970 EVO Plus NVMe SSD. The host ran Ubuntu 24.04.4
with the performance CPU governor. Its CPU was idle immediately before launch.
The driver and each actor had two Lance CPU and two I/O threads.
`LANCE_PARALLEL_TAIL_READ` and `LANCE_FILE_SINGLE_GET_RANGE` used their defaults.
The run used CPython 3.12.3, PyArrow 25.0.1 and a clean source build of Lance
16.0.0-beta.11 in the `release-with-debug` profile. Commit `0c05ea07b`
has the same source tree as the measured revision `d87d9a741`. The native
extension's SHA-256 was
`3aff32b4961c6d3c7c6194549ecf5de3112fc8b28266c89add47b4c41f9794d4`.

An untimed query in each of the 122 cases matched the exact schema and unordered
row multiset of an unsplit scan. Each case then ran one warm-up wave and 20
measured queries. All 2,440 timed queries returned the expected row count.
P95 is the 19th ordered observation in each case.
The full matrix command took 152.63 s, including 3.21 s for Ray and actor
startup outside the per-query timing window. The measurements
cover warm local storage and single-host Ray transport. The local report includes
first-batch latency, CPU, peak RSS, assignment sizes, index searches, bytes
read and task skew. [Pilot measurement definitions](https://github.com/geserdugarov/lance-open-source/blob/0c05ea07bc6299df21cb825f89995112bd0ea709/python/python/ci_benchmarks/distributed_scan/README.md#timed-protocol)

## Cross-node correctness

Two untimed checks exercised all five strategies on the 64-fragment fixture
with partial BTree coverage and sparse deletions. The first ran a driver-only
Ray node and two worker nodes on one physical host. The second used two
physical hosts, each with one actor, with the driver on the first host.
Ray node IDs and hostnames confirmed actor placement. In the two-host check,
Ray sent assignments and Arrow results over an SSH tunnel. Each machine read
a local copy of snapshot 5, with every fixture file verified by SHA-256.

On both topologies, each strategy matched the schema and unordered rows of
an unsplit scan for both predicates (247 selective rows and 235,851 broad
rows). Each actor processed 32 per-fragment tasks or four sized tasks per
query. The latency figures above come from the single-host timed campaign.
[Reproduce the placement check and compare a native implementation](../cluster.md)
