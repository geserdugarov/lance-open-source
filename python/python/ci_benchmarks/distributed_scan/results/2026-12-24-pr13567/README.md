# Full snapshot opens and partial table state on Ray, December 24, 2026

[PR #13567](https://github.com/lance-format/lance/pull/13567) lets workers
read a split without downloading the full manifest. The trade-off in this
run was the loss of worker scalar indices and session caches. **Keep the
full reader for selective indexed scans on this host.** Partial state helped
on some broad filters, particularly with many small fragments.

The [single-split probe](#how-much-metadata-reached-each-worker) shows
the benefit for a fresh worker reading one of 1,000 fragments. Median
worker time fell from 1.78 to 0.79 ms. With a warm session it was 0.73 ms
full and 0.76 ms partial. Measure on the target store before extrapolating
these local results to simultaneous remote opens.

Both builds include the merged change. The full reader opens a pinned
dataset for each assignment and passes its slices to a scanner. The partial
reader gets a trimmed state for the same slices. The driver sends the URI,
projection and filter separately. The comparison measures these two read
paths on the same revision. It cannot estimate a before/after effect of
merging the PR.

[All 60 workloads and paired ranges](matched-p95.md) · [Branch, replacement and whole-fragment checks](reader-checks.md) · [Protocol](../../PROTOCOL.md)

## Query latency

Each time is the median of five run-level p95s. Each range divides partial
p95 by full p95 at each matching seed. The rows below use warm sessions and
a fully covered BTree. Each pair has identical split boundaries.

| Workload | Concurrent queries | Tasks | Full p95 | Partial p95 | Partial/full range |
| --- | ---: | ---: | ---: | ---: | ---: |
| 64 small fragments, broad | 1 | 64 | 132.60 ms | 76.37 ms | 0.574–0.591 |
| 64 small fragments, broad | 1 | 8 | 45.82 ms | 41.99 ms | 0.883–0.948 |
| 64 small fragments, selective | 1 | 64 | 54.68 ms | 62.20 ms | 1.107–1.201 |
| 64 small fragments, selective | 1 | 8 | 8.94 ms | 25.08 ms | 2.734–2.839 |
| 256 fragments, selective | 32 | 256 | 5.99 s | 22.98 s | 3.833–3.857 |
| 256 fragments, selective | 32 | 64 | 3.37 s | 21.11 s | 6.159–6.326 |

Across all six stress settings and five repetitions, partial p95 was
3.00–3.87 times full p95 with one task per fragment and 4.81–6.35 times
full p95 with sized tasks. Fresh sessions showed the same direction. At
concurrency 1 with fresh sessions, sized p95 was 120 ms full and 582 ms
partial. A fresh session here still uses the warm OS page cache.

The 54 matrix workloads varied more. With whole-fragment tasks, partial
state was over 5% faster in all five pairs on 16 workloads and over 5%
slower on 16. With sized tasks the counts were 14 faster and 15 slower.
Only 25 workloads passed both builds' controls in both series. Restricting
the same counts to those 25 gives 11 faster and two slower for whole
fragments, nine faster and two slower for sized tasks.

## What the workers did

The stress table had 16,777,216 physical rows, 16,611,104 live rows and
15,888 matches. The full reader evaluated the BTree once per task. The
partial reader evaluated the predicate over every live row. The scanner's
row counter and the store's byte counter measure different things. In
particular, the reduction in rows reported by the indexed scanner did
not produce a proportional reduction in bytes read.

These values are medians across the five warm stress runs at concurrency
32. Read counts and bytes are worker totals per query. Payload includes all
pickled assignments, with the opaque state shown separately. First batch
and planning are query medians. CPU is driver CPU time per query.

| Reader | Tasks | Index evaluations | Rows scanned | Store reads | Store bytes | Payload bytes | State bytes | Planning | First batch | Driver CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 256 | 256 | 15,888 | 524 | 98,779,808 | 62,976 | 0 | 18.9 ms | 88.9 ms | 270 ms |
| Partial | 256 | 0 | 16,611,104 | 2,048 | 106,749,843 | 199,302 | 136,582 | 135.1 ms | 208.3 ms | 1,197 ms |
| Full | 64 | 64 | 15,888 | 332 | 98,779,808 | 18,368 | 0 | 12.0 ms | 88.1 ms | 168 ms |
| Partial | 64 | 0 | 16,611,104 | 1,856 | 106,749,843 | 71,878 | 55,750 | 55.3 ms | 158.9 ms | 1,082 ms |

In contrast, the 64-fragment broad filter returned 235,851 of 259,548 live
rows. Partial workers avoided 64 index evaluations on whole fragments while
reading 4,521,576 bytes against 4,193,896 for full workers. The timing
difference includes filtering, assignment transport and batch delivery.
This comparison does not isolate a single cost.

## How much metadata reached each worker?

The [worker probe](../../partial_state_probe.py) held the read to one
middle fragment. Each fragment contained 1,000 rows of two Int32 columns.
The worker selected `id` where `score >= 70`, returning 300 rows. On the
1,000-fragment table the full serialized manifest was 86,036 bytes. One
split needed only 273–277 bytes of partial state.

| Fragments | Full manifest (bytes) | State per split (bytes) | Session | Full / partial reads | Full / partial bytes read | Full / partial time (ms) |
| ---: | ---: | ---: | --- | ---: | ---: | ---: |
| 10 | 1,012 | 271–273 | Fresh | 2 / 2 | 5,637 / 3,668 | 0.95 / 0.87 |
| 10 | 1,012 | 271–273 | Warm | 2 / 2 | 3,668 / 3,668 | 0.63 / 0.69 |
| 1,000 | 86,036 | 273–277 | Fresh | 6 / 4 | 93,923 / 7,867 | 1.78 / 0.79 |
| 1,000 | 86,036 | 273–277 | Warm | 2 / 4 | 3,472 / 7,867 | 0.73 / 0.76 |

The table shows medians across 100 passes per session setting after two
warm-ups. Timing starts with the serialized assignment in hand and ends
after draining the reader in one process. It excludes planning, Ray and
network transport. The counts come from Lance's object-store counters and
include data reads. They do not measure S3 requests. The partial path still
locates the manifest version. It avoids downloading a full manifest on a
fresh open, while warm full readers can reuse cached metadata.

With the 256-fragment stress fixture, the full manifest was 27,801 bytes
and each single-fragment state was 530–535 bytes. Sending 256 states cost
136,582 bytes in aggregate. The saving per worker opening a single split
does not imply a saving across all assignments.

For comparison, these are median elapsed times for one worker consuming
all assignments with warm sessions. It reopens each full split or decodes
each state. The [separate slice probe](reader-checks.md#cost-of-a-slice-covering-an-entire-fragment)
instead keeps one dataset open. Both probes rotate the order and use 40
passes for 64 fragments and 15 for 256, after two warm-ups.

| Fragments | BTree | Filter | Full (ms) | Partial (ms) | Median paired partial/full |
| ---: | --- | --- | ---: | ---: | ---: |
| 64 | Complete | Broad | 281.88 | 82.04 | 0.291 |
| 64 | Complete | Selective | 49.49 | 75.91 | 1.528 |
| 64 | Partial | Broad | 114.51 | 79.67 | 0.695 |
| 64 | Partial | Selective | 51.39 | 76.57 | 1.492 |
| 64 | Absent | Broad | 63.15 | 79.62 | 1.260 |
| 64 | Absent | Selective | 60.11 | 76.58 | 1.275 |
| 256 | Complete | Selective | 345.89 | 807.57 | 2.332 |

## Controls and interpretation

The [proposed rule](../../PROTOCOL.md#proposed-decision-rule) checks the
entire five-run range. The table counts workloads where each arm's p95 was
at most 1.05 times its own build's per-fragment baseline on every run.
These denominators differ from the matched full reader above.

| Reader | Assignment | Matrix within limit / 54 | Worst ratio | Stress within limit / 6 | Worst ratio |
| --- | --- | ---: | ---: | ---: | ---: |
| Full | Fragment | 39 | 1.210 | 6 | 1.040 |
| Full | Sized | 43 | 2.503 | 6 | 0.584 |
| Partial | Fragment | 24 | 5.291 | 0 | 3.858 |
| Partial | Sized | 41 | 6.440 | 0 | 3.545 |

No strategy met both proposed targets across the matrix and stress runs.
On the six fully indexed selective matrix workloads, sized full and
partial tasks each reduced driver CPU by at least 20% in all repetitions
on two workloads. Sized full tasks also met that target in all six stress
settings. No partial arm did so on stress. No arm reached that target for
first-batch latency or peak driver RSS on any fully indexed selective
workload.

The two identical baseline arms stayed within ±5% on 36/54 full and
38/54 partial matrix workloads in calibration and 41/54 and 36/54 in
comparison. Both builds passed all six stress controls in calibration.
In comparison the full build at concurrency 1 with warm sessions reached
1.128 times baseline. Every other stress control passed. Treat differences
at the 5% margin as inconclusive where controls failed, including the
64-fragment selective examples at concurrency 1. This exploratory run
continued through the comparison series to show the whole matrix.

## Builds and verification

Both extensions use Lance 17.0.0-beta.4 at
`02f8df6212d8fbdbf470e49a9ed54d8c927467ef`, which includes
[`f1a405959`](https://github.com/lance-format/lance/commit/f1a405959b6d445f36c6698d5484f1c8be660b4d).
The second build adds only the [benchmark binding](https://github.com/geserdugarov/lance-open-source/blob/ba7c4dfaece17b5a28f2c42d8905b6b9ed7b84a9/python/python/ci_benchmarks/distributed_scan/patches/pr13567-benchmark-binding.patch).
Both ran the same clean harness. The raw files identify it as
`2337a10b80415d988ed610bff33c6f5d0c5c1808`. The reworded commit
`ba7c4dfaece17b5a28f2c42d8905b6b9ed7b84a9` has the identical Git tree
`9e4dd7040f65a365c2be1406f04a6f0496339a25`.

| Build | Source | Native extension SHA-256 | Benchmark tests |
| --- | --- | --- | --- |
| Full | `02f8df621` | `5de6a989cd3eb3217557ddb3bbefa828c495228ff0bb35688aa75d713b8f1d42` | 112 passed, 8 binding-specific skips |
| With binding | `4ef40bcc769f4d256cd0995d8996120fbb7173a9` | `f06b27ded5856a0531150eb8afff6b5827c40cfb220eb592462735e60e5b3b27` | 120 passed |

The host was `blue-vova`, an eight-core i7-9700K on the performance governor
with local NVMe storage. Both builds used `release-with-debug`, CPython
3.12.13, PyArrow 26.0.1 and Ray 2.61.0. Each process had two Lance CPU and
two I/O threads, with OpenBLAS and OpenMP limited to one thread. In the
[logical cluster check](../../cluster.md), actors on two different Ray nodes
on this host returned the reference rows for all five strategies. No
measurement here covers a physical network or a remote object store.

The 40 Ray runs took 5 h 57 min, from 03:31 to 09:28 Novosibirsk time.
All 3,600 untimed distributed scans matched the unsplit schema and row
multiset. All 345,600 measured queries returned the verified row count.
The ten snapshot versions and data and index fingerprints matched across
builds and repetitions. Every partial query carried state and reported zero
worker scalar index evaluations. The stress pilot with four queries per
case is excluded.

## Reproduce

The branch advanced to `3a8650bb6` during the final repetition. That
revision adds slice validation during serialization. All measurements above
use the earlier base and exclude that validation. From the repository root,
select the exact harness and binding used for this run.

```sh
harness=ba7c4dfaece17b5a28f2c42d8905b6b9ed7b84a9
git fetch https://github.com/geserdugarov/lance-open-source.git "$harness"
bench_checkout=$(mktemp -d)
git worktree add --detach "$bench_checkout" "$harness"
cd "$bench_checkout"
```

1. Follow the [measured two-build setup](https://github.com/geserdugarov/lance-open-source/blob/ba7c4dfaece17b5a28f2c42d8905b6b9ed7b84a9/python/python/ci_benchmarks/distributed_scan/README.md#reproduce).
   The patched build's
   `git rev-parse HEAD^{tree}` must give
   `ab4d9a972979b8f088374a23dcb3c3e10c6a4091`.
2. Run the [test command](https://github.com/geserdugarov/lance-open-source/blob/ba7c4dfaece17b5a28f2c42d8905b6b9ed7b84a9/python/python/ci_benchmarks/distributed_scan/README.md#verify-the-build-under-test) in
   each build and the [reader checks](reader-checks.md#reproduce-the-checks).
   Use a single shared fixture directory and separate output directories.
3. Follow the [campaign commands](../../PROTOCOL.md#calibration-and-comparison).
   Run calibration on both builds before comparison. Within each series run
   stock first, then the binding build, with matrix followed by stress.
   Use `arms=(worker-fragment worker-sized)` on stock and
   `arms=(partial-fragment partial-sized)` on the binding build. Keep all
   defaults, including 96 measured queries per case and seeds 11499–11503.
4. For the [matched table](matched-p95.md), join the two comparison case
   CSVs by campaign, layout, key index coverage, scan, concurrency, session,
   assignment shape and repetition. Check identical rows and task counts.
   Divide partial p95 by full p95 within each pair before taking the range.
   Report each build's median p95 separately.
5. Run the [partial state probe](https://github.com/geserdugarov/lance-open-source/blob/ba7c4dfaece17b5a28f2c42d8905b6b9ed7b84a9/python/python/ci_benchmarks/distributed_scan/README.md#reproduce) on the binding
   build with the same fixtures. Keep the raw JSON and CSV files outside Git.
