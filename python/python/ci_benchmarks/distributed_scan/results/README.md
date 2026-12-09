# Distributed scan planning on Ray

On one physical host, grouping 64 small fragments into eight worker-planned tasks
lowered p95 latency in all 12 workloads with that layout. Splitting two large
fragments into eight tasks raised p95 in all 12. Each of the four alternatives
exceeded the proposed 5% p95 regression limit somewhere in this run. The thresholds are
still under discussion. [Threshold proposal](https://github.com/lance-format/lance/issues/11499#issuecomment-7263823485)

[Reproduce the run](../README.md#reproduce) · [Per-case CSV](summary.csv) · [Raw query observations (gzip JSON)](ray-matrix.json.gz)

## Planning placement and task size

Each ratio is the strategy's end-to-end p95 divided by the per-fragment
baseline's p95 **on the same workload**. A ratio below 1.00 is faster. Each
layout column shows the median of 12 ratios across two predicates, three
levels of BTree coverage and one or two concurrent queries.

| Strategy | 64 small fragments | 2 large fragments | Worst ratio | Workloads over 1.05 |
| --- | ---: | ---: | ---: | ---: |
| Worker planning, per fragment | 1.00 | 1.00 | 1.10 | 2 / 24 |
| Worker planning, sized | 0.29 | 2.10 | 4.23 | 12 / 24 |
| Driver-prepared, per fragment | 0.86 | 1.34 | 1.73 | 10 / 24 |
| Driver-prepared, sized | 0.33 | 1.82 | 3.06 | 10 / 24 |

- **Task size.** With a complete BTree and one selective query, both layouts
  returned 247 rows. On 64 fragments, grouping cut p95 from 91.11 to 14.80 ms
  and worker index searches from 64 to eight. On two fragments, slicing raised
  p95 from 4.02 to 16.72 ms and worker searches from two to eight.
- **Cost of preparing rows.** On 64 fully indexed fragments, the broad query
  returned 235,851 rows. Preparing per-fragment selections replaced 64 worker
  searches with one driver search. P95 fell from 161.52 to 141.56 ms, while
  median first-batch latency rose from 4.39 to 32.33 ms, driver CPU from
  71.55 to 99.93 ms per query, and serialized assignments from 9.0 to 471.0 KiB.
  This implementation materializes matching IDs on the driver and sends Roaring
  allowlists. A native prepared-plan codec would need its own measurement.
- **Fragment pruning.** The repeating key predicates retained every fragment.
  In a separate control, a ZoneMap on sequential IDs let the driver dispatch
  two of 64 fragments. Both paths returned the same 8,192 IDs. P95 fell from
  45.76 to 3.62 ms and driver CPU from 21.20 to 1.92 ms per query.

## Run conditions

On 2026-12-09, the Ray 2.61.0 driver and its two actors ran on one dedicated
host with an eight-core Intel Core i7-9700K, 31.2 GiB RAM and an ext4
filesystem on a Samsung 970 EVO Plus NVMe SSD. The host ran Ubuntu 24.04.4
with the performance CPU governor. Its CPU was idle immediately before launch.
The driver and each actor had two Lance CPU and two I/O threads.
`LANCE_PARALLEL_TAIL_READ` and `LANCE_FILE_SINGLE_GET_RANGE` used their defaults.
The run used CPython 3.12.3, PyArrow 25.0.1 and a clean source build of Lance
16.0.0-beta.11 in the `release-with-debug` profile. The raw file records the
native extension's SHA-256.
[Measured revision d87d9a741](https://github.com/geserdugarov/lance-open-source/commit/d87d9a7413bf06e2b80f2e2541fa976ffd51450a)

An untimed query in each of the 122 cases matched the exact schema and unordered
row multiset of an unsplit scan. Each case then ran one warm-up wave and 20
measured queries. All 2,440 timed queries returned the expected row count.
P95 is the 19th ordered observation in each case.
The full matrix command took 152.63 s, including 3.21 s for Ray and actor
startup outside the per-query timing window. The measurements
cover warm local storage and single-host Ray transport. The CSV includes
first-batch latency, CPU, peak RSS, assignment sizes, index searches, bytes
read and task skew. [Measurement definitions](../README.md#timed-protocol)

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
