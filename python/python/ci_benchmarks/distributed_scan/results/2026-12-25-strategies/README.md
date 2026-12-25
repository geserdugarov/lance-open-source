# Distributed scan strategies on Ray, December 25, 2026

**Keep worker scalar indices for selective scans.** On the 256-fragment
stress table, grouping up to eight indexed fragments per task gave the
lowest p95 in all six settings and all five runs. With 32 concurrent
queries and warm sessions, p95 fell from **6.39 s to 1.19 s** and driver
CPU fell from 289 to 46 ms per query. On a table with just two large
fragments, the same strategy put a broad scan on one actor and raised
p95 from **29.40 to 48.41 ms**.

**No strategy met both proposed targets across workloads.** The next
experiment should keep the full reader, group small indexed fragments and
preserve parallelism on large fragments. Test the choice against both
selective and broad predicates before setting a default.

[All 60 workloads and paired ratios](matched-p95.md) · [Partial state and I/O](partial-state.md) · [Strategies](../../README.md#strategies) · [Proposed protocol](../../PROTOCOL.md)

## Reading the results

The baseline opens the pinned snapshot for every live fragment. Each
candidate plans splits on the driver. `worker-sized` caps physical rows
per split. `worker-index-aware-N` groups up to N indexed fragments and
applies the row cap to unindexed fragments. Every timed strategy and both
baseline controls ran on the **same patched build**.

Each reported p95 is the median of five run-level p95s. Each run uses the
92nd fastest of 96 queries from pinned open through end of stream. We
divide p95s within each run and report the minimum and maximum ratios.
The identical `baseline-repeat` ran in a separate randomized position.
It had to stay within ±5% of `baseline` in all five calibration runs and
all five comparison runs.

| Campaign | Workloads | Calibration within band | Comparison within band | Both | Inconclusive from controls |
| --- | ---: | ---: | ---: | ---: | ---: |
| Matrix | 54 | 38 | 33 | 29 | 25 |
| Stress | 6 | 6 | 4 | 4 | 2 |

We used the [proposed decision rule](../../PROTOCOL.md#proposed-decision-rule)
for [#11499](https://github.com/lance-format/lance/issues/11499) and
continued this exploratory campaign after calibration. The 27 workloads
outside the band cannot resolve a 5% difference. Only one of six fully
indexed selective matrix workloads passed both controls. The appendix
marks every inconclusive control with a question mark.

## Selective scans on 256 fragments

The stress table had 16,777,216 physical rows, 16,611,104 live rows and
15,888 matches for `key = 17`. Eight actors processed 256 baseline tasks,
64 row-capped tasks or 32 tasks at cap 8. This was the only index-aware
cap tested on stress. Fresh sessions reset once per wave of concurrent
queries. The OS page cache stayed warm.

| ID | Session | Concurrent | Baseline p95 (ms) | Sized p95 (ms) | Cap 8 p95 (ms) | Cap 8 / baseline | Both controls |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| S1 | Fresh | 1 | 227.70 | 134.06 | 65.75 | 0.275–0.304 | No |
| S2 | Fresh | 8 | 1,697.12 | 948.82 | 338.44 | 0.198–0.205 | Yes |
| S3 | Fresh | 32 | 6,350.30 | 3,602.71 | 1,223.38 | 0.189–0.195 | Yes |
| S4 | Warm | 1 | 204.13 | 111.45 | 44.30 | 0.210–0.236 | No |
| S5 | Warm | 8 | 1,658.54 | 942.14 | 326.57 | 0.191–0.201 | Yes |
| S6 | Warm | 32 | 6,385.48 | 3,597.39 | 1,193.70 | 0.186–0.191 | Yes |

At concurrency 8 and 32, cap 8 took 33–37% of the row-capped reader's
p95 across all 20 pairs. The full readers with indices reported the same
15,888 rows scanned and one scalar index search per task. At S6, grouping
reduced searches from 256 to 32 while workers read the same 98,779,808
bytes per query. Driver CPU per query fell by 84%, while median time to
the first batch changed from 102.63 to 98.41 ms.

### What changes when workers skip the index?

The following comparisons keep the 64 row-capped tasks fixed at S6.
The first three readers received identical pickled assignments. Each
column gives the median of five run summaries.

| Strategy | p95 (s) | Worker index searches | Rows scanned | Worker reads | Worker bytes | Driver CPU (ms/query) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `worker-sized` | 3.60 | 64 | 15,888 | 332 | 98,779,808 | 178 |
| `worker-reused` | 3.55 | 64 | 15,888 | 268 | 98,779,808 | 177 |
| `worker-no-index` | 22.17 | 0 | 16,611,104 | 320 | 98,910,336 | 1,148 |
| `partial-sized` | 22.41 | 0 | 16,611,104 | 1,792 | 106,749,843 | 1,158 |

Disabling worker indices on the full reader reproduced most of the
slowdown. Across S2, S3, S5 and S6, `partial-sized` took 5.96–6.33 times
the indexed reader's p95 and 0.994–1.045 times the full reader's p95 with
indices disabled. The latter comparison still changes state transport
and cache use. **Partial opens made zero storage requests** in every
accounting check. The [probe](partial-state.md) separates open I/O from
subsequent reads and driver encoding time.

Handle reuse reduced median task initialization time in every paired run
across all 60 workloads. At S6 it fell from 0.87 to 0.66 ms, with zero
warm handle opens. No workload saw a p95 reduction of at least 5% in
all five pairs against `worker-sized`.

## How layout and filtering change the choice

The matrix used four actors and 262,144 rows. Among workloads with both
controls in range, `worker-sized` and all three index-aware caps beat
baseline p95 by at least 5% in every run on all 14 small-fragment and
seven skewed workloads. Results varied across the eight two-fragment
workloads.

Cells give **tasks / p95 in ms**. The first six examples passed both
controls. The skewed example M37 had an inconclusive control.

| ID | Fragments, BTree, filter | Concurrent | Baseline | Sized | Cap 2 | Cap 8 | Cap 32 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| M01 | 64 small, complete, selective | 1 | 64 / 56.65 | 8 / 9.19 | 32 / 39.67 | 8 / 9.41 | 2 / 6.27 |
| M03 | 64 small, complete, broad | 1 | 64 / 134.94 | 8 / 47.92 | 32 / 86.52 | 8 / 47.51 | 2 / 54.43 |
| M07 | 64 small, partial, selective | 1 | 64 / 57.99 | 8 / 17.18 | 20 / 30.85 | 8 / 16.91 | 5 / 17.31 |
| M21 | 2 large, complete, broad | 1 | 2 / 29.40 | 8 / 30.56 | 1 / 47.83 | 1 / 48.41 | 1 / 48.62 |
| M22 | 2 large, complete, broad | 4 | 2 / 78.84 | 8 / 100.44 | 1 / 91.89 | 1 / 92.02 | 1 / 92.55 |
| M27 | 2 large, partial, broad | 1 | 2 / 26.93 | 8 / 25.62 | 5 / 35.43 | 5 / 36.28 | 5 / 35.69 |
| M37 | 16 skewed, complete, selective | 1 | 16 / 13.90 | 9 / 15.10 | 8 / 9.91 | 2 / 4.83 | 1 / 5.55 |

- **Grouping trades off completion time and first batch.** On M01, cap
  32 finished fastest but delivered its first batch in 4.70 ms against
  2.61 ms for baseline.
- **Two large fragments need a different split decision.** All three
  caps regressed against baseline on M21, M22 and M27. On M22, splitting
  two fragments into eight row-capped tasks also raised p95 by 26–27%.
- **Broad filters can favor skipping worker searches.** M03 returned
  235,851 of 259,548 live rows for `key >= 50`. Sized p95 was 47.92 ms
  with indices, 42.28 ms with worker indices disabled and 42.55 ms with
  partial state. Across all 60 workloads, partial state never beat
  `worker-no-index` by at least 5% in all five row-capped comparisons.
- **Pruning can remove most of the tasks.** Adding an `id` range to the
  broad filter and projecting only `id` left two of 64 fragments on M05.
  `worker-fragment` cut p95 from 36.65 to 8.09 ms. Both readers fetched
  29,568 bytes per query. On M35, pruning left one large fragment.
  Reading it as one task took 18.42 ms. Splitting it into four tasks
  took 7.98 ms.

## Proposed thresholds

The p95 counts below include only workloads that passed both controls.
Each p95 cell lists **within limit / crossing / regression**. The entire
paired range must be at most 1.05 times baseline to meet the limit.
A minimum above 1.05 establishes a regression under these conditions.
A range crossing the limit remains inconclusive.

| Strategy | Matrix p95 (29) | Stress p95 (4) | Matrix CPU target (6) | Stress CPU target (6) |
| --- | ---: | ---: | ---: | ---: |
| `worker-fragment` | 24 / 5 / 0 | 4 / 0 / 0 | 0 | 0 |
| `worker-sized` | 27 / 1 / 1 | 4 / 0 / 0 | 2 | 6 |
| `worker-index-aware-2` | 25 / 1 / 3 | — | 4 | — |
| `worker-index-aware-8` | 25 / 1 / 3 | 4 / 0 / 0 | 4 | 6 |
| `worker-index-aware-32` | 25 / 1 / 3 | — | 4 | — |
| `worker-reused` | 28 / 0 / 1 | 4 / 0 / 0 | 2 | 6 |
| `worker-no-index` | 28 / 1 / 0 | 0 / 0 / 4 | 2 | 0 |
| `partial-fragment` | 18 / 6 / 5 | 0 / 0 / 4 | 0 | 0 |
| `partial-sized` | 28 / 1 / 0 | 0 / 0 / 4 | 2 | 0 |

The second target requires a 20% reduction in the **same metric** in
every repetition of every fully indexed selective workload. The
[driver CPU counts](matched-p95.md#driver-cpu) include all six such
workloads per campaign, even where p95 controls failed. Cap 8 met the
CPU target on ten of twelve. It missed both two-fragment cases. No
strategy reached the target on any of these workloads for median time
to first batch or absolute driver peak RSS.

At S6, median driver peak RSS was 1,636 MiB for baseline and 1,602 MiB for
cap 8. Starting RSS was already 1,634 and 1,600 MiB, with phase-local
growth of 1.30 and 0.66 MiB. The driver used 1.45 cores at baseline and
1.23 at cap 8. Combined actor use rose from 4.16 to 5.81 cores (medians
of run averages). These measurements do not isolate contention or show
a meaningful planning memory saving.

## Verification and reproduction

The 20 Ray runs on `blue-vova` took 5 h 52 min, from 19:09 on December 24
to 01:01 on December 25, 2026 (UTC+7). The host had an eight-core i7-9700K
on the performance governor, 31.2 GiB of RAM and local NVMe storage.
One-minute system load averages at the four series starts were 1.04,
3.06, 8.66 and 3.29. The logs do not distinguish unrelated load.
Each process used two Lance CPU and two I/O threads, with OpenBLAS and
OpenMP limited to one thread.

The runs used Lance 17.0.0-beta.4, CPython 3.12.13, PyArrow 26.0.1,
NumPy 2.5.1 and Ray 2.61.0. On two [logical Ray nodes](../../cluster.md)
on this host, all ten strategies returned the expected rows for both
selective and broad scans. Physical network and remote object store
performance remain unmeasured.

| Build | Source revision | Native extension SHA-256 | Benchmark tests |
| --- | --- | --- | --- |
| Stock | `7eeea12cb854637f4b686d54336f17114373fbdd` | `a1b60852cb71ee07be13102d258e5069c1f36fa064953eef8ba29461d3ed16fb` | 139 passed, 21 binding-specific skips |
| With binding | `8e11ee2d2db35f1e924226b57a43a35b808fd310` | `526420f64b6674d79af16838436f38c8e9aed7ad1b63705d0b8ff3490c3402a8` | 160 passed |

1. Check out harness tag `distributed-scan-reports-20261224`
   (`f4916394becfcdbfd1d9b6302bc9644280226b87`). Follow
   the [pinned build and test commands](https://github.com/geserdugarov/lance-open-source/blob/distributed-scan-reports-20261224/python/python/ci_benchmarks/distributed_scan/README.md#reproduce)
   with `release-with-debug`. Applying the binding to stock must produce
   tree `c4d777140522f8fabe4a1211a7b987ddc694c4c7`.
2. On the shared smoke fixture, all eight full readers matched across
   builds for three filters and two session settings. The 48 records
   agreed on assignment hashes, open counts, schemas and sorted output
   hashes. Run smoke (66 cases) and the [probe](partial-state.md) on the
   patched build.
3. Follow the [campaign commands](https://github.com/geserdugarov/lance-open-source/blob/distributed-scan-reports-20261224/python/python/ci_benchmarks/distributed_scan/PROTOCOL.md#calibration-and-comparison)
   on the patched build. Run matrix then stress for calibration and again
   for comparison. Keep seeds 11499–11503, batch size 8,192, row caps
   32,768 and 262,144 respectively, and the same fixture directory.
   [Fixture revision 5 and session settings](../../README.md#timed-protocol)
   include sparse deletions and a warm-up wave for warm sessions.

All ten fixtures retained their snapshot versions and data and index
fingerprints. All 3,840 fresh verification scans matched the unsplit schema
and unordered rows, including duplicates. All **368,640 timed queries**
returned the expected count (57,600 calibration and 311,040 comparison).
All 810 pruning checks matched the expected fragment IDs. Recomputing the
case and paired CSVs from the compressed observations reproduced all eight
files byte for byte. Raw observations stay outside Git.
