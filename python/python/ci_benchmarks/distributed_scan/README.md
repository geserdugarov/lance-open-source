# Distributed scan benchmark

Fixtures and case configuration for a multi-process benchmark of
projected/filtered scans that an external engine splits into tasks and runs on
separate worker processes. It is the U0 planning-placement benchmark of the
[distributed scan plan](../../../../plans/distributed-scan-upstream-plan.md),
a follow-up to [lance#5731](https://github.com/lance-format/lance/issues/5731):
every arm (worker planning or coordinator-prepared selections, per-fragment or
sized tasks) is measured on the same fixtures and cases. The module layout:

```
ci_benchmarks/distributed_scan/
├── config.py    # Validated FixtureSpec, QuerySpec, PoolConfig, RunConfig
└── fixtures.py  # Deterministic generation, reuse and validation of fixtures
```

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
(only `fragment` so far), the `cold` or `warm` `cache_state`,
`concurrent_queries`, measured `queries` after `warmup_queries`,
`close_after_batches` for early close, `verify` against an unsplit scan, and
`idle_timeout_s`.

Set the thread variables before starting each benchmark worker. On the
development revision, Lance fixes the process-wide CPU configuration on
first use and reads the I/O setting when it constructs each object store.
[Compute configuration](../../../../rust/lance-core/src/utils/tokio.rs) ·
[Object store configuration](../../../../rust/lance-io/src/object_store.rs)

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

## Tests

Run from `python/` after `make install`:

```shell
uv run pytest python/tests/test_distributed_scan_benchmark.py
```
