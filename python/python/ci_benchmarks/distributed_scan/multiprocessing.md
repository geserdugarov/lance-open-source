# Local multiprocessing runner

This runner measures planning placement using spawned Python processes and
local IPC. It shares the task planner, task reader, deterministic fixtures
and unsplit-scan verifier with the Ray campaign. [Strategies and build setup](README.md)

```
ci_benchmarks/distributed_scan/
├── __main__.py           # Command line: run a matrix of cases, write raw results
├── config.py             # Validated FixtureSpec, QuerySpec, PoolConfig, RunConfig
├── fixtures.py           # Deterministic generation, reuse and validation of fixtures
├── harness.py            # Worker pool, coordinator, verification and summaries
├── planning.py           # Shared task planner and reader selection
├── worker.py             # Worker process: reopen the snapshot, scan, stream batches
├── resources.py          # CPU time and peak resident memory of a process
├── environment.py        # Build identity and hardware recorded with the results
└── PROTOCOL_TEMPLATE.md  # What to fix before a timed campaign
```

## Arms

Select one or more comma-separated strategies with `--arm`. The default
is `baseline`, with `fragment` available for existing commands and case IDs.
Use `worker-fragment` and `partial-fragment` for whole candidate fragments.
`worker-sized`, `worker-no-index`, `worker-reused` and `partial-sized` cap
physical rows at `--target-rows`. `worker-index-aware-N` uses that row cap
for unindexed fragments and groups up to N indexed fragments. The default
cap for `worker-index-aware` is 8. `worker-reused` requires a warm session
because cold tasks each get their own session. The partial strategies
report no storage counters.

[Placement and worker behavior](README.md#strategies) · [Proposed qualification protocol](PROTOCOL.md)

```
coordinator (the invoking process)
├── per query: cache drop (cold) -> open snapshot -> plan tasks -> pickle payloads
├── dispatch: one inbound queue per worker, round-robin task placement
├── consume: one result pipe per worker; a shared semaphore bounds messages in transit
│   └── per batch: IPC decode, count rows/bytes, optionally retain for verification
└── early close: cancel message -> discard late batches -> wait for every task's end
worker process × N (spawned interpreter; LANCE_CPU_THREADS / LANCE_IO_THREADS set)
├── main thread: tasks, cancellations, resource requests, stop
└── task threads × local concurrency
    └── open snapshot or decode partial state -> scan assigned slices
        -> per batch: IPC encode -> wait for a transport credit (backpressure) -> send
        -> reader close -> end message
```

A query's latency spans planning, dispatch, native execution, IPC encoding,
transport, decoding and consumption of the last batch. A partial-state
reader pins the version encoded in the serialized state. Other tasks open
or reuse a handle by URI and version and check the version against the task.

## Running

Expose the benchmark package and run from the target build's `python/` as
described in the [build setup](README.md#reproduce). The following
command verifies three strategies against an unsplit native scan and writes raw results.

```shell
uv run --no-sync python -m ci_benchmarks.distributed_scan \
    --rows 100000 --layout skewed --index-coverage partial --deletions sparse \
    --arm worker-sized,worker-no-index,worker-reused --target-rows 8192 \
    --scan selective --projection narrow --queries 3 --verify \
    --output /tmp/dscan-smoke.json
```

A fixture, query, pool or run flag is named after the `FixtureSpec`,
`QuerySpec`, `PoolConfig` or `RunConfig` field it sets; `--help` lists them.
The fixture and query matrix is the product of every comma-separated list:

```shell
uv run --no-sync python -m ci_benchmarks.distributed_scan \
    --rows 1000000 --layout tiny,large,skewed \
    --index-coverage complete,partial,absent --deletions none,sparse \
    --scan full,selective,broad --projection narrow,variable_width \
    --queries 20 --warmup-queries 2 --output /tmp/dscan-matrix.json
```

The results file is replaced after every case, so an interrupted run keeps
the cases it finished. It holds a raw observation of about 1.5 kB for every
task of every query: the matrix above writes about 130 MB.

Vary resources independently; each combination of `--workers`,
`--local-concurrency`, `--lance-cpu-threads` and `--lance-io-threads` gets its
own worker pool, and `default` keeps Lance's choice:

```shell
uv run --no-sync python -m ci_benchmarks.distributed_scan \
    --layout skewed --index-coverage complete --scan selective,broad \
    --workers 1,2,4 --local-concurrency 1,4 \
    --lance-cpu-threads 2,default --lance-io-threads 8 \
    --concurrent-queries 1,4 --cache-state cold,warm \
    --output /tmp/dscan-resources.json
```

Measure an early close:

```shell
uv run --no-sync python -m ci_benchmarks.distributed_scan \
    --layout large --index-coverage absent --scan full \
    --batch-size 1024 --close-after-batches 1 --output /tmp/dscan-close.json
```

Fixtures are generated once under `--data-dir` (default
`~/lance-benchmarks-ci-datasets/distributed_scan`) and reused, see
[Reuse](#reuse). Use `--no-artifact-hash` to skip hashing the native extension
(useful with large debug builds). For timed runs use an optimized build, for
example `uv run maturin develop --profile release-with-debug`, and record it in
the protocol.

The same pieces can be driven from Python. Workers are started with `spawn`,
which re-imports the main module, so a script must guard its entry point:

```python
from ci_benchmarks.distributed_scan.config import (
    FixtureSpec, PoolConfig, QuerySpec, RunConfig,
)
from ci_benchmarks.distributed_scan.fixtures import get_fixture
from ci_benchmarks.distributed_scan.harness import WorkerPool, run_case

if __name__ == "__main__":
    fixture = get_fixture("/tmp/dscan", FixtureSpec(100_000, "skewed", "partial", "sparse"))
    with WorkerPool(PoolConfig(workers=2)) as pool:
        case = run_case(pool, fixture, QuerySpec("selective", "narrow"), RunConfig(verify=True))
    print(case["summary"]["latency_s"])
```

A failed task raises with its query, task, fragments, worker and the remote
traceback; a worker that exits raises with its exit code. Start a new pool
after either: the failed query's remaining messages are not drained.

## Fixtures

`get_fixture(data_dir, FixtureSpec(...))` returns a `FixtureInfo` with the
dataset `uri` and the `version` that every query must pin, together with the
live fragment IDs and row counts, the indexed fragment IDs, the fragments
removed by deletions, and the deleted and live row counts.

Every value is a function of the global row number `id` alone, without a random
number generator, so a specification always produces the same rows, and a row
has the same values under every layout:

| Column | Type | Values |
| --- | --- | --- |
| `id` | `int64`, not nullable | Unique row number |
| `key` | `int64`, nullable | `(id * 7919) % 1000`, so every key repeats; NULL when `id % 23 == 0` |
| `payload` | `utf8`, nullable | `(id * 37) % 97` consecutive letters starting at letter `id % 26`, including empty strings; NULL when `id % 31 == 0` |

| `FixtureSpec` field | Values | Meaning |
| --- | --- | --- |
| `rows` | `>= 1` | Rows written, before deletions |
| `layout` | `tiny` (64 fragments), `large` (2), `skewed` (16) | Equal fragments, or one fragment holding half of the rows and the rest sharing the remainder |
| `fragments` | `>= 1`, or `None` | Overrides the layout's fragment count |
| `index_coverage` | `complete`, `partial`, `absent` | BTree index `key_idx` on `key`. `partial` indexes the first half of the fragments, rounded up, and appends the rest afterwards |
| `deletions` | `none`, `sparse` | `sparse` deletes `id % 101 == 3` (about 1%) after indexing |
| `id_zonemap` | `False`, `True` | Also build a ZoneMap on sequential IDs covering all live fragments. Select the same fixture as the Ray matrix with `--id-zonemap` |

Lance removes a fragment once all of its rows are deleted, so a one-row
fragment can disappear; it is listed in `removed_fragment_ids` and is not
counted as indexed even though the index still lists it. A `partial`
specification whose deletions would leave no covered or no uncovered fragment
is rejected by `get_fixture` before anything is written; constructing the
`FixtureSpec` succeeds, since the check needs the deletions of every fragment.

### Reuse

A fixture is generated once under `data_dir`, in a directory named after the
specification and `FIXTURE_REVISION`, and reused by later runs. It is written
to a temporary sibling and renamed into place, so an interrupted generation
never leaves a partial dataset at the fixture's path, and concurrent callers
that generate the same fixture all use the one published first. Data files are
written in Lance file format 2.2 (`DATA_STORAGE_VERSION`) rather than the
library's default, which changes between releases. The format alone does not
fix the bytes: another Lance release can encode the same rows differently in
the same format. Reuse does, by accepting only the files that generation wrote,
so runs that reuse one fixture read the same bytes, while a fixture regenerated
by another Lance release may not. Bump `FIXTURE_REVISION` whenever the
generated data, layout, file format or naming changes.

The generator and the validation below need memory in two parts:

* row data: rows are read, generated and compared in batches of at most
  `BATCH_ROWS` rows, only a few of which are alive at a time, files are hashed
  in fixed-size blocks and deletions are counted arithmetically, so this
  part depends on `BATCH_ROWS`, not on the number of rows;
* fragment metadata: the planned fragment sizes, the expected and actual
  fragments with their row and deletion counts, and the fragment and index
  coverage lists hold a few entries per fragment, so this part grows with the
  fragment count. It is small for the layout defaults; budget for it when
  `fragments` is set to millions.

Lance's index build and the batches its scans read ahead are outside both.

Generation records in the dataset config a SHA-256 of the data and deletion
files (`dscan.data_sha256`), one of the index files (`dscan.index_sha256`), and
the version of the commit that records them (`dscan.version`), which is the
pinned version.

Every open, including the first, compares the dataset with the specification:

* that every file Lance reads is a plain entry of the fixture directory, which
  the fingerprints hash and a `cold` run evicts from the page cache by walking
  it without following linked directories: a fixture with base paths, such as
  a shallow clone even with local copies of its files, or with symbolic links,
  such as a `data` directory moved behind one, is rejected;
* the schema, including its schema and field metadata, which every scanned
  batch carries, and the live fragments with their physical and deleted rows;
* the data files: one per fragment in the pinned file format, holding every
  column, as generated;
* the index definitions: only `key_idx` on `key`, or none for `absent`, since
  any other index could serve a query and change the workload;
* the indexed fragments;
* every live row and its row address with the generator, so the deleted rows
  are the same physical rows;
* the data, deletion and index files with the recorded fingerprints, so they
  are byte for byte the files the generator wrote: rows that decode the same
  but are stored with other compression, or a BTree built from other keys that
  selects the right rows for every predicate below, are rejected;
* that the latest version is the generated one: a later commit leaves every
  file and row in place, but even one that only updates table metadata or
  config writes a new, possibly much larger manifest, which every open of the
  latest version reads, so it would change the measured open I/O;
* unless coverage is `absent`, the rows that each filtered predicate below
  selects through `key_idx`: a scan of `id` alone must be planned through the
  index, and its `id`s, in scan order, must equal those of the same scan with
  scalar indices disabled. A predicate that Lance plans as a flat scan despite
  the coverage is rejected, since it would measure no index. Both scans read
  `id` in batches of `BATCH_ROWS`, so this checks which rows the index selects,
  not the cases' projections or batch sizes; the values of those rows are
  covered by the row comparison above.

A dataset that differs, including unrelated data of the same shape or files
that are changed, is an error that asks for its removal rather than being
reused. So is one whose manifest, data or index files cannot be read; the read
error is kept as the error's cause. The fingerprints show that the files are
the ones written at generation, not that Lance wrote them correctly; the row
comparison covers that for the data, and the predicate comparison for the
index on the benchmark's predicates only.

Reuse is therefore much more expensive than one query: it reads every live row
with every column and regenerates it for comparison, hashes every data,
deletion and index file, and scans `id` twice for each filtered predicate,
through the index and without it. Budget it as several full scans of the
fixture, once per fixture and run.

## Cases

A `QuerySpec` names a predicate over the nullable, indexed `key` column and a
projection. NULL keys never match a predicate.

| `scan` | Filter | Rows with a non-NULL key |
| --- | --- | --- |
| `full` | none | all |
| `selective` | `key = 17` | about 0.1% |
| `broad` | `key >= 50` | about 95% |
| `empty` | `key < 0` | none, so every task is empty work |

| `projection` | Columns |
| --- | --- |
| `narrow` | `key`: fixed width, with duplicates and NULLs |
| `variable_width` | `id, key, payload` |

`batch_size` sets the rows per batch requested from the native scanner.

## Pool and run controls

Resources and query issuing vary independently. `PoolConfig` sets the worker
processes (`workers`), the tasks each one runs at the same time
(`local_concurrency`), their `LANCE_CPU_THREADS` / `LANCE_IO_THREADS`
(`lance_cpu_threads`, `lance_io_threads`; `None` keeps Lance's defaults), the
messages buffered between the workers and the coordinator
(`transport_capacity`) and `start_timeout_s`. `RunConfig` sets the `arm`
and `target_rows`, the `cold` or `warm` `cache_state`,
`concurrent_queries`, measured `queries` after `warmup_queries`,
`close_after_batches` for early close, `verify` against an unsplit scan, and
`idle_timeout_s`.

Set the thread variables before starting each benchmark worker. On the
development revision, Lance fixes the process-wide CPU configuration on
first use and reads the I/O setting when it constructs each object store.
[Compute configuration](../../../../rust/lance-core/src/utils/tokio.rs) ·
[Storage configuration](../../../../rust/lance-io/src/storage.rs)

Every value is validated when its object is constructed, so an invalid matrix
fails before a fixture is written or a worker is started. Counts must be
integers (not booleans) in range: `rows` is at most `2**63`, so every ID fits
the signed `int64` `id` column (the generator reduces IDs before multiplying,
so the formulas above hold exactly up to the last ID); `fragments` is at most
`2**32 - 1`, the number of assignable 32-bit fragment IDs, and no fragment may
exceed Lance's fragment capacity of `u32::MAX` rows; `lance_cpu_threads` is at
most one below the native `usize` maximum, because tokio adds the CPU runtime's
worker thread to it; `lance_io_threads` is at most `u32::MAX`, the standard
I/O scheduler's queue capacity; `transport_capacity` is at most the semaphore
limit `SEM_VALUE_MAX`; and `batch_size` at most `u32::MAX`, the largest batch
Lance plans. Timeouts are positive numbers of seconds, capped at
`threading.TIMEOUT_MAX`, the longest lock or event wait; a single connection
wait can accept less, so waiters poll in shorter steps. Names must be one of
the listed strings. A `cold` cache state drops the page cache with
`os.posix_fadvise` and is rejected on platforms without it, such as macOS.

## Results

The output JSON (format version 2) has `build` (Lance version, native artifact path, size and
SHA-256, source revision and dirty state, harness path and revision,
PyArrow/NumPy/Python versions),
`hardware`, `argv`, the coordinator's Lance read settings, and one entry per
case with its `fixture`, `query`, `pool` and `run` configuration, the workers'
Lance read settings, `resources`, `summary`, and the raw `queries` and `tasks`
observations. Only an explicit allowlist of `LANCE_*` variables that change how
Lance reads (thread pools, I/O scheduler settings and scan defaults, see
`RECORDED_LANCE_SETTINGS`) is recorded, so credentials in the environment never
reach published results. Verification and warmup queries are kept in the raw
lists with their tasks and their `phase` (`verify`, `warmup`, `measured`);
summaries use measured queries only. The verification result tables are
released, and freed Arrow memory is returned to the operating system, before
the measured phase starts. Task output schemas are compared decoded, metadata
included, so workers that serialize the same metadata in different orders
still agree.

### Metric definitions

Durations are seconds of `time.monotonic()`, which is system-wide on Linux, so
worker and coordinator timestamps are comparable on one host.

Per query (coordinator):

| Field | Definition |
| --- | --- |
| `latency_s` | Submission until the last task's end message is consumed and the tasks' output schemas are validated, including planning, transport, decoding and consumption. For an early-closed query it also includes the close |
| `first_batch_s` | Submission until the first batch is decoded by the coordinator |
| `cache_drop_s` | Time to write out and drop the fixture's page cache before a cold query, recorded on the first query of a wave of concurrent queries; excluded from latency |
| `open_s`, `split_s` | Snapshot open and split planning or live fragment enumeration |
| `state_s`, `state_bytes` | Time to encode partial state and total bytes before pickling |
| `pickle_s`, `payload_bytes`, `tasks` | Time to pickle assignments, their total serialized size excluding transport routing, and task count |
| `planning_s`, `planning_cpu_s` | Wall and process CPU time from submission through assignment preparation, including bookkeeping |
| `dispatch_s` | Handing every payload to the worker queues |
| `open_io` | Coordinator object-store `read_iops` / `read_bytes` while planning the query. Planning runs on one thread, so this is exact in both cache states |
| `batches`, `rows` | Consumed batches and rows |
| `wire_bytes` | IPC bytes of the consumed batches; each batch is a self-contained IPC stream, so this includes one schema header per batch. Batches discarded after an early close are not included |
| `arrow_bytes` | In-memory Arrow size of the consumed batches |
| `deserialize_s` | IPC decoding on the coordinator |
| `closed_early`, `early_close_s` | Whether the query was closed early, and the wall-clock time from the cancel request until every task reported its end |
| `discarded_batches` | Batches that arrived after the close and were dropped undecoded; absent when there were none |
| `tasks_completed`, `tasks_cancelled` | Terminal task states |

Per task (worker):

| Field | Definition |
| --- | --- |
| `worker_index`, `pid`, `fragment_ids`, `status` | Placement and `completed` / `cancelled` / `failed` |
| `dispatched_at`, `received_at`, `started_at`, `finished_at`, `completed_at_coordinator` | Coordinator dispatch, worker receipt, start on a task thread, end, and receipt of the end message by the coordinator |
| `exec_s`, `payload_decode_s` | `finished_at - started_at`, and unpickling of the task payload |
| `init_s`, `opened` | Task start through reader initialization and whether this task opened a snapshot or decoded state. Handle hits set `opened` to false |
| `open_s` | Pinned snapshot open or handle lookup and fragment lookup, absent for partial state |
| `reader_open_s` | Native scanner construction and planning, including state decoding for partial state |
| `first_batch_s` | Task start until the first native batch |
| `read_s` | Time inside the native reader |
| `serialize_s`, `transport_wait_s` | IPC encoding, and the time handing batches to the transport: the wait for a credit and the write to the result pipe, both of which a slow consumer prolongs |
| `close_s` | The reader's `close()` call, which signals the native scan and does not wait for it to stop |
| `batches`, `rows`, `wire_bytes`, `arrow_bytes` | Sent output |
| `open_io`, `plan_io`, `scan_io` | Storage `read_iops` and `read_bytes` through snapshot open, reader construction and execution respectively. Prefetch may move reads across the planning boundary. Absent for partial state |
| `io_scope` | `task` when the counters belong to this task alone; `shared` when concurrent warm tasks share the session's object store. Shared I/O cannot be split by task or query: `open_io`, `plan_io` and `scan_io` are omitted and the I/O is counted in the worker's `store_io` phase total. Absent for partial state |
| `scan_stats` | The scan's statistics, as Lance passes them to `scan_stats_callback` once the scan reaches its end. A scan that is closed early reports none |
| `process_cpu_s_delta` | Process CPU over the task; overlaps other tasks when they run concurrently in the same worker |

`scan_stats` fields:

| Field | Definition |
| --- | --- |
| `iops`, `requests`, `bytes_read` | Reads, read requests and bytes that the scan's execution plan counted. These are the scan's own counts, in other units than the object-store operations of `scan_io` |
| `indices_loaded` | Index opens that ran the loader, i.e. **loads** from storage. A cached index reports 0 |
| `scalar_index_evaluations` | Scalar index searches started by the task, including searches served from cache. On an instrumented build, a scan that searched no scalar index omits the native key and the harness records 0 |
| `parts_loaded`, `index_cache_hits`, `index_cache_misses` | Index pages loaded and page-level cache lookups |
| `index_comparisons` | Index-type-specific comparison count |
| `all_counts`, `all_times_ns` | Every native count and timing; keys may change, nested timings overlap |

Upstream commit `d8a8a8803` supplies this counter. For example, 64 warm
scanners can search a cached index 64 times while reporting zero loads.
The v15.0.0 baseline and the v16.0.0-beta.6 pruning comparison predate the
counter. When publishing runs from those builds, mark this metric unavailable.
Their raw `all_counts` omits the key even when a search ran, so the normalized
zero conveys no measurement. [Upstream scan counter](https://github.com/lance-format/lance/pull/12111)

Per process (`resources`), over the measured phase of a case:

| Field | Definition |
| --- | --- |
| `cpu_user_s`, `cpu_system_s` | CPU of every thread of the process, including Lance's thread pools |
| `peak_rss_bytes`, `peak_rss_scope` | Peak resident memory. `phase` on Linux, where the high-water mark is reset at the start of the phase; `process_lifetime` elsewhere |
| `rss_bytes_start`, `rss_bytes_end` | Resident memory at the phase boundaries |
| `store_io` (workers) | Every object-store read of the worker in the phase: task-scoped I/O plus I/O drained from its warm sessions when the phase ends, when no task is in flight. Absent when the worker ran a partial scan in the phase |

The coordinator's CPU includes page-cache drops for cold queries. Its resident
memory at the start of a phase includes what earlier work in the same process
left behind: fixtures generated by this run and the raw observations of the
cases before it. Compare `peak_rss_bytes - rss_bytes_start` between cases, or
run the compared cases from fresh processes on existing fixtures. Within a
phase the observations of finished queries wait in a temporary file, so the
number of measured queries and of tasks does not add to the peak.

`summary.store_io` has `scope: "case"`: the object-store requests and bytes of
the whole measured phase, split into `coordinator` (sum of query `open_io`)
and `workers` (sum of worker `store_io`), with `measured_queries` for a
per-query mean. It is available for every full reader, including concurrent
warm tasks, whose I/O has no task or query scope. `workers` is absent for
the partial strategies.

Summary distributions use the nearest-rank percentile (`p50`, `p95`) plus
`max` and `mean`. `task_init_s` and `task_first_batch_s` summarize individual
tasks. Per-query totals include `worker_opens`, `worker_open_s`,
`worker_reader_open_s`, `worker_serialize_s`, storage counters
`store_{open,plan,scan}_read_{iops,bytes}` and scan statistics including
`scan_iops`, `scan_requests`, `scan_bytes_read`, `indices_loaded`,
`parts_loaded` and `scalar_index_evaluations`. A query whose task did the work
without its value being observed (I/O of tasks sharing a session, or the
statistics of a scan closed early) is counted in `unavailable_queries` instead
of being summed from the other tasks; a task that never reached the stage,
such as one cancelled before it started, contributes zero. `task_exec_skew`
and `task_rows_skew` are, per query, the maximum task value divided by the
mean task value (1.0 is perfectly balanced).

## Cache control and its limitations

* `warm`: every worker keeps one Lance session per dataset across tasks and
  queries, and the coordinator keeps one session. Warmup queries fill the
  index and metadata caches before measurement. A worker's session also
  survives across cases that share its pool. Only `worker-reused` retains
  handles for subsequent scans. Partial-state readers reuse only the
  session's data file metadata.
* `cold`: the coordinator and every task use a fresh Lance session, and before
  each query the coordinator writes the dataset files out and drops them from
  the operating-system page cache with `posix_fadvise(POSIX_FADV_DONTNEED)`.
  Concurrent cold queries run in waves of `--concurrent-queries`: the cache is
  dropped once, the wave starts, and the next wave waits for its last query,
  so no drop runs while a query is being timed.
* The page-cache drop only works for local paths on platforms with
  `posix_fadvise`, cannot evict pages that another process keeps mapped, and
  does not touch storage-device caches. Queries of one cold wave share the
  pages that the others have read by then.
* Process-wide state is not reset by either state: Lance's native thread pools
  and allocator, Python import state, and the warm sessions of other datasets.
  Fresh sessions use fresh object-store registries, so connection pools are not
  reused across cold tasks.
* Object-store I/O counters are attributed to a task only when no other task
  can share its session (`io_scope`); otherwise only the case-scope totals in
  `summary.store_io` cover them.

## Other limitations

* Source revisions identify tracked, in-place packages. For a wheel the Lance
  source revision is unknown and the extension hash identifies the binary.
* `--verify` holds the complete distributed and native results in memory and
  sorts both, so verify at a row count that fits.
* The harness targets Linux. Timing, CPU and RSS use POSIX facilities
  (`resource`, `/proc`). Without `resource` the worker pool refuses to start,
  and without `os.posix_fadvise` a `cold` run configuration is rejected.
* An early close is timed from Python. A cancelled task stops between batches,
  so a read that is in progress finishes first, and closing its reader only
  signals the native scan: reads the scan had already dispatched can complete
  in the background after the task's end. They are missing from that task's
  `scan_io`, and in a warm session they are counted in a later snapshot of
  the session's object store.
* Messages are length-prefixed frames that the coordinator assembles from
  whatever has arrived. A worker that dies, even while sending a batch, closes
  its result pipe, so the coordinator reports its exit code. `--idle-timeout-s`
  bounds the time from dispatching work or receiving the last complete message
  to the next complete message, including a frame still being assembled; the
  coordinator's own planning does not count. A worker that stalls in the
  middle of a message therefore times out, and shutdown terminates it rather
  than waiting for the message.
* Batches of all workers share one bounded transport, so a slow consumer
  throttles every worker. Concurrent queries are consumed by one coordinator
  thread, which also plans; a long planning step delays consumption of other
  queries.
* Task placement is static round-robin; a skewed layout therefore shows up as
  task and worker skew rather than being rebalanced.

## Tests

From the target build's `python/`, use the benchmark checkout and import
directory from the reproduction instructions. [Cross-build test setup](README.md#verify-the-build-under-test)

```shell
uv run --no-sync python -m pytest --import-mode=importlib \
    "$bench_checkout/python/python/tests/test_distributed_scan_benchmark.py"
```
