# Partial state, worker reads and driver cost

[December 25 report](README.md) · [Paired p95 results](matched-p95.md) · [Probe source](../../partial_state_probe.py)

**Opening from partial state took zero storage requests and zero bytes**
in all 1,200 isolated Ray accounting queries for the two partial readers.
Each of 60 workloads ran five times per reader, once with fresh sessions
and again with warm sessions for accounting. The probes below separate
that saving from subsequent reads and the work of producing the state.

## Reading one fragment

A worker received one preplanned assignment for the middle fragment.
Each fragment contained 1,000 rows of two Int32 columns. Selecting `id`
where `score >= 70` returned 300 rows. These are medians of 100 passes
after two warm-ups, with the starting reader rotated. Timing covers
unpickling through end of stream in one process. It excludes the driver,
Ray and network transport. Reads are Lance storage operations on local
NVMe with a warm OS page cache.

Each cell compares **full / partial** using `worker-fragment` and
`partial-fragment`. Totals include open, reader creation and scan.

| Fragments | Session | Open reads | Open bytes | Total reads | Total bytes | Elapsed (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 10 | Fresh | 1 / 0 | 1,969 / 0 | 2 / 1 | 5,637 / 3,668 | 0.979 / 0.790 |
| 10 | Warm | 1 / 0 | 0 / 0 | 2 / 1 | 3,668 / 3,668 | 0.773 / 0.736 |
| 1,000 | Fresh | 3 / 0 | 86,055 / 0 | 6 / 3 | 93,922 / 7,867 | 1.762 / 0.728 |
| 1,000 | Warm | 1 / 0 | 0 / 0 | 2 / 3 | 3,472 / 7,867 | 0.756 / 0.689 |

On the 1,000-fragment fixture the serialized manifest was 86,035 bytes
and each single-fragment state was 274–278 bytes. A fresh worker avoided
the full manifest download. A warm full reader could reuse cached
metadata and read fewer bytes overall. Partial readers bypass session
caches and scalar indices.

These fixtures used the main branch. A named branch can still fetch its
branch reference. The patched suite covered both manifest naming schemes,
dictionary reads without manifests, branch recreation, table replacement
and invalid slices.

## Opening all assignments

In the Ray stress fixture, eight actors shared the work of reading 256
fragments. The table gives median **open operations / bytes** summed over
workers for one isolated query before each warm concurrency-32 case (S6).
The second query reused the first one's sessions. The timed queries used
the same task shapes.

| Strategy | Tasks | Fresh open | Warm open | State bytes per query | Pickled bytes per query |
| --- | ---: | ---: | ---: | ---: | ---: |
| `worker-fragment` | 256 | 272 / 222,568 | 256 / 0 | 0 | 62,976 |
| `worker-sized` | 64 | 80 / 222,568 | 64 / 0 | 0 | 18,368 |
| `worker-index-aware-8` | 32 | 48 / 222,568 | 32 / 0 | 0 | 10,848 |
| `worker-reused` | 64 | 24 / 222,568 | 0 / 0 | 0 | 18,368 |
| `worker-no-index` | 64 | 80 / 222,568 | 64 / 0 | 0 | 18,368 |
| `partial-fragment` | 256 | 0 / 0 | 0 / 0 | 137,094 | 199,814 |
| `partial-sized` | 64 | 0 / 0 | 0 / 0 | 55,878 | 72,006 |

The full manifest was 27,801 bytes. Each partial state for one fragment
was small (532–537 bytes), yet sending 256 of them cost 137,094 bytes
before the rest of each assignment. State bytes are included in pickled
bytes. On this host handle reuse also eliminated warm open requests while
retaining worker indices. [Total worker reads](README.md#what-changes-when-workers-skip-the-index)
include later data and metadata requests.

## Driver and task times

These S6 times are medians of the five run medians in milliseconds.
Driver columns cover one query. Planning includes the pinned open,
splitting, state encoding, pickling and Python bookkeeping. Stage medians
need not sum to the planning median. Worker columns start at task entry.
Time to first batch includes initialization and omits tasks without a batch.

| Strategy | Driver open | Split | Encode | Pickle | Planning | Task init | Task first batch |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `worker-fragment` | 6.41 | 8.45 | 0 | 0.25 | 19.49 | 0.92 | 1.96 |
| `worker-sized` | 4.59 | 6.09 | 0 | 0.09 | 13.67 | 0.87 | 2.18 |
| `worker-index-aware-8` | 4.68 | 5.02 | 0 | 0.07 | 13.08 | 2.05 | 6.58 |
| `worker-reused` | 4.56 | 5.78 | 0 | 0.09 | 13.24 | 0.66 | 1.97 |
| `worker-no-index` | 4.77 | 7.52 | 0 | 0.09 | 16.12 | 0.91 | 3.15 |
| `partial-fragment` | 4.05 | 4.90 | 133.99 | 0.36 | 174.07 | 0.73 | 2.93 |
| `partial-sized` | 3.03 | 2.96 | 59.17 | 0.10 | 66.94 | 0.78 | 3.60 |

With worker indices disabled, the full and partial row-capped readers had
similar end-to-end p95s at S6. Their median times to first batch **at the
driver** were 122.14 and 168.03 ms. The partial path spent 59.17 ms
encoding state before dispatch. These elapsed times include scheduling
under 32 concurrent queries.

## Cost of encoding one split

The driver-only measurement held the number and shape of splits fixed.
It encoded 128 disjoint one-row slices of the middle fragment, one state
per slice. Input construction and the initial encoding pass were outside
the timed loop. Times are medians of 25 passes.

| Fragments in snapshot | Bytes for 128 states | Time per pass (ms) | Time per split (µs) |
| ---: | ---: | ---: | ---: |
| 10 | 35,072 | 0.252 | 1.966 |
| 100 | 35,200 | 0.293 | 2.291 |
| 1,000 | 35,456 | 0.707 | 5.526 |
| 4,096 | 35,584 | 2.144 | 16.752 |

Per-split time rose 8.5 times while total output grew by 1.5%.
[`serialize_partial_state`](../../../../../../rust/lance/src/dataset/scanner/partial_state.rs)
filters the snapshot's fragment list on every call. That step visits
`fragments × splits` entries when the driver serializes each split
separately. The timing trend is consistent with that walk. The probe also
includes validation and encoding. A useful follow-up would measure
looking up only the requested fragments while preserving manifest order
and slice validation.
