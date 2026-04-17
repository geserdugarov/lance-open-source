# Distributed operations in Lance

Lance supplies snapshot-scoped reads, worker-side writes and a manifest
commit path. A caller can execute the work in separate processes that share
storage. The table version determines which files and index segments each
reader sees. [Source revision](00-overview.md) · [Table runtime](../../rust/lance-table-runtime/README.md)

| Operation | Worker result | Publication or query completion |
| --- | --- | --- |
| Ingestion | `write_fragments` writes data files and returns fragment metadata. | A caller gathers the selected metadata and commits an `Overwrite` for creation or an `Append` to an existing dataset at a read version. [Distributed writes](../../docs/src/guide/distributed_write.md) |
| Merge insert | Python's `execute_uncommitted` returns a transaction and merge statistics. Java's `Dataset.mergeInsertUncommitted` returns an `UncommittedMergeInsertResult`. | Pass the prepared transaction to `LanceDataset.commit` in Python or the result to `Dataset.commitTransaction` in Java to preserve the row information used for conflict checks. [Python builder](../../python/python/lance/_dataset/merge_insert.py) · [Java dataset API](../../java/src/main/java/org/lance/Dataset.java) |
| Vector index creation | A fragment-scoped build returns an uncommitted segment. | The caller optionally merges compatible groups, then publishes one named index. [Creation and merge](05-distributed-vector-index-creation.md) |
| Vector segment merge | `execute_index_merge_task` (Rust and Python) merges one task's segments of a published index at the plan's pinned version and returns an `IndexMergeResult`. | `commit_index_merge_results` checks each output against its sources, copies it under a new UUID and replaces exactly those sources. [Segment merge](05-distributed-vector-index-creation.md#merging-the-segments-of-a-committed-index) |
| Bitmap index creation | Each fragment-scoped build writes `bitmap_page_lookup.lance` under a Lance-generated segment UUID. | Publish the returned segments with `commit_existing_index_segments`. Unpublished legacy shards must be rebuilt from their source fragments. [Segment builder](../../rust/lance/src/index/create.rs) · [Bitmap format and builder](../../rust/lance-index/src/scalar/bitmap.rs) |
| Full-text index creation | Each worker calls `create_index_uncommitted` with `"INVERTED"` and its fragment IDs. Lance assigns a distinct UUID and writes a complete segment. | Optionally merge groups with `merge_existing_index_segments`, then publish with `commit_existing_index_segments`. The deprecated `merge_index_metadata` returns an error. [Python index API](../../python/python/lance/dataset.py) · [Segment builder](../../rust/lance/src/index/create.rs) |
| Index optimization | Build and merge tasks from `OptimizeIndicesPlan` return segment results. Bounded tasks support FMIndex, compatible v1 ZoneMap segments and JSON paths backed by BTree, Bitmap or NGram. | The caller commits the results with the planning options, including any selection of vector segment UUIDs. [Optimizer](../../rust/lance/src/index/optimize.rs) |
| Compaction | A planned task rewrites fragments or repacks columns within one fragment. Java's `Compaction.planCompactionGroups` accepts explicit fragment groups. Rust's `plan_groups_with_output_bases` can direct each group's rewrite to a registered storage base. | In a mixed run Lance commits the rewrite first, then the repack. Failures can carry a publication outcome for each phase. [Java planner](../../java/src/main/java/org/lance/compaction/Compaction.java) · [Rust planner](../../rust/lance/src/dataset/optimize/planner.rs) · [Compaction commit](../../rust/lance-table-runtime/src/optimize/commit.rs) |
| Explicit column placement | Rust's `plan_repack_columns_with_output_bases` groups top-level non-Blob fields by output file within each V2 fragment. Each group can use primary storage or a registered base. | One executor runs the whole plan serially and publishes one data replacement. Fragment IDs, physical row addresses and index coverage survive the move. [Repack API](../../rust/lance/src/dataset/optimize.rs) |
| Cleanup | Rust's `CleanupOperation::plan_distributed` freezes the retention decisions for one snapshot and emits work items. Workers run `scan_partition` on each item. The coordinator passes one completion per item to `finish_scan` and distributes its summary. Each `merge_partition` uses the summary and its share of the records to produce delete records and a receipt, even for an empty partition. These steps leave objects intact. | One finalizer calls `execute_delete_plan` under a caller-supplied `CleanupDeleteFence`. It validates every receipt, fails if tags, branches or manifests changed since planning, then deletes payloads, descriptors and manifests in that order. The scheduler must exclude concurrent writers during finalization and replan after a failed attempt. [Distributed cleanup](../../rust/lance/src/dataset/cleanup/distributed.rs) |
| Scans and vector search | A scanner can restrict reads to fragments or to physical row ranges within them, and a vector query to selected segment UUIDs. `plan_splits` (Java `LanceScanner.planSplits`) groups scan ranges by physical rows or estimated bytes. The experimental `serialize_partial_state` (Java `Dataset.serializePartialState`) trims the manifest to one split's fragments. | Lance applies its snapshot's visibility and scoring rules to the requested scope. The caller owns dispatch and combines the workers' results. [Scanner API](../../python/python/lance/dataset.py) · [Search execution](03-index-on-disk-and-search.md) |
| Aggregates over scan splits | `plan_aggregate_splits` (Java `LanceScanner.planAggregateSplits`) plans the splits of a scan that sets an aggregate. Each worker's `execute_aggregate_split` returns batches of partial states. | The coordinator passes every batch exactly once, in any order, to `AggregateSplitPlan.merge`, which cannot detect a duplicate batch. Lance merges COUNT, SUM, MIN, MAX and AVG with optional grouping and `DISTINCT`, and FIRST_VALUE, LAST_VALUE, ARRAY_AGG and STRING_AGG with an `ORDER BY`. Sample and population variance, standard deviation and covariance merge without `DISTINCT` or an aggregate `ORDER BY`, and so does `CORR` without `GROUP BY`. Partial states are exchangeable only between processes on the same Lance build. [Aggregate splits](../../rust/lance/src/dataset/scanner/aggregate_split.rs) · [Aggregate guide](../../docs/src/guide/read_and_write.md#aggregate-scan-splits-in-rust) |
| Full-text search | Rust match, phrase and compound execution nodes accept `with_segment_partition_scopes` for explicitly selected segments. Workers can search disjoint lists of persistent postings partition IDs within one segment. On a table with stable row IDs, `with_stable_row_id_tiebreak` makes a node order equal scores by stable row ID before it applies its limit. It still emits row addresses. | For distributed fuzzy or last-term prefix matching, give workers the same corpus-wide `PreparedBm25Query` so token expansion and scoring agree. [Segment selection](../../rust/lance/src/io/exec/fts/selection.rs) · [Match execution](../../rust/lance/src/io/exec/fts/match_query.rs) |

When prewarming full-text positions, a worker processes selected segments
one at a time and bounds concurrent reads inside each partition. Requests
for postings alone can warm multiple segments in parallel. [Segment prewarm](../../rust/lance/src/index/prewarm.rs) · [Posting reads](../../rust/lance-index/src/scalar/inverted/index/posting_prewarm.rs)

Modern native Match and Phrase queries and direct indexed cursor pages
charge search allocations to the DataFusion task memory pool. A worker
using a finite pool can receive a retryable `ResourcesExhausted` error
when the pool refuses a reservation. Single-query IVF search and batches
with quantized refinement reserve partition bytes from the same pool.
They wait for running probes to finish and allow an idle search to start
one partition even when it exceeds the budget. Rust's
`MergeInsertBuilder::with_runtime_env` gives a merge the caller's memory
pool and disk manager. `UpdateJoinOptions::with_runtime_env` does the same
for a fragment's column update. [FTS execution](../../rust/lance/src/io/exec/fts/) · [Indexed pagination](../../rust/lance/src/dataset/scanner/pagination_exec.rs) · [IVF partition admission](03-index-on-disk-and-search.md#fixed-and-automatic-probing) · [Merge insert builder](../../rust/lance/src/dataset/write/merge_insert/builder.rs) · [Update join options](../../rust/lance/src/dataset/update_join_options.rs)

## Two writers and one publication

Both worker bodies run locally in this example. Each produces a data file
for the same new dataset. The publisher passes both sets of fragment
metadata to one commit. Reopening version 1 sees all four rows. [Fragment writer](../../python/python/lance/fragment.py) · [Distributed write guide](../../docs/src/guide/distributed_write.md)

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import lance
import pyarrow as pa
from lance.fragment import write_fragments

schema = pa.schema([("id", pa.int64()), ("text", pa.string())])
with TemporaryDirectory() as scratch:
    uri = str(Path(scratch) / "example.lance")
    worker_inputs = [
        pa.table({"id": [1, 2], "text": ["one", "two"]}, schema=schema),
        pa.table({"id": [3, 4], "text": ["three", "four"]}, schema=schema),
    ]
    fragments = []
    for batch in worker_inputs:
        fragments.extend(write_fragments(batch, uri, schema=schema))

    operation = lance.LanceOperation.Overwrite(schema, fragments)
    lance.LanceDataset.commit(uri, operation, read_version=0)
    dataset = lance.dataset(uri, version=1)
    assert len(dataset.get_fragments()) == 2
    assert sorted(dataset.to_table(columns=["id"])["id"].to_pylist()) == [1, 2, 3, 4]
```

## Snapshot boundaries

**Planning filtered scans.** Rust's `Dataset::candidate_fragment_ids`,
Python's `dataset.fragment_ids(filter=...)` and Java's
`Dataset.candidateFragmentIds(String filter)` use snapshot metadata to find
fragments that may match. Uncovered fragments and inconclusive cases stay
in the result. Java returns unsigned 32-bit IDs in an `int[]`. Pass their
bit patterns through to `ScanOptions.Builder.fragmentIds`, including IDs
that appear negative. Python's `scanner.scan_batches()` streams batches
tagged with their source fragment. To split a large fragment, pass
physical row ranges as fragment slices. Rust's
`fragment_slice_planning_metadata` returns a fragment's trusted physical
row count and whether it can be sliced without reading data files. Java's
`Dataset.getFragmentPlanningStatistics()` returns these with base data-file
sizes for every fragment in manifest order. `LanceScanner.planSplits`
returns the Rust plan as lists of `FragmentSlice`, which carries a fragment
ID above the signed range as a negative `int`. [Fragment pruning](../../rust/lance/src/dataset/fragment_pruning.rs) · [Java dataset API](../../java/src/main/java/org/lance/Dataset.java) · [Tagged batches](../../python/python/lance/_dataset/scanner.py)

**Sizing splits by scalar index coverage.** Ordinary and aggregate scans
can group more consecutive indexed fragments to amortize a search and
fewer unindexed fragments to bound scanning.

| Binding | Planners | Where to set the limits |
| --- | --- | --- |
| Rust | `plan_splits_by_index`, `plan_aggregate_splits_by_index` | `IndexSplitPolicy` alongside `SplitOptions` |
| Python | `plan_splits`, `plan_aggregate_splits` | Keyword arguments `indexed_max_fragments`, `unindexed_max_fragments`, `unindexed_max_rows`, `unindexed_max_bytes` |
| Java | `planSplits`, `planAggregateSplits` | `SplitOptions.builder()` methods `indexedMaxFragments`, `unindexedMaxFragments`, `unindexedMaxRows`, `unindexedMaxBytes` |

With a policy limit set, each change in coverage starts a new split.
Indexed limits require known coverage by every selected search in the scan
filter, even under `OR`. Overlays, unknown coverage and scans with a row
ID mask use unindexed limits.
The unindexed row and byte limits can tighten the general caps. A group
without any applicable limits gets one split per nonempty fragment.
Omitting all four options preserves ordinary split boundaries.
[Split sizing examples](../../docs/src/guide/read_and_write.md#size-splits-by-scalar-index-coverage)

Workers apply the same filter regardless of split size. A scalar search
only covers fragments selected by both the slices and any explicit fragment
list. If none are indexed, the worker skips the search. Split planning
prunes fragments with the indices the scan can use. It reads no file of an
index that `use_scalar_index(false)` disables or
`with_ignored_scalar_indices` names. When live counts
are available, `explain_plan` reports `indexed_rows=N/M` for **whole
selected fragments**. A two-row slice of an indexed fragment with 200 live
rows reports `200/200`. [Scan source](../../rust/lance/src/dataset/scanner/source.rs) · [Slice examples](../../rust/lance/src/dataset/scanner/split.rs)

`max_bytes` prorates the sizes of relevant base files by physical row
count. It excludes overlays, deletion files and separately stored Blob v2
payloads. A single row can exceed the cap. Use `max_rows` when reading
those payloads as binary. [Split options](../../rust/lance/src/dataset/scanner/split.rs)

**Opening a split without the manifest.** A worker that opens the dataset
downloads the whole manifest, which grows with the fragment count. The
experimental `serialize_partial_state` on Rust's `Dataset` and Python's
`LanceDataset`, or `serializePartialState` on Java's `Dataset`, encodes the
snapshot with only the fragments one split names, together with its slices.
The worker passes the bytes to `scan_partial_state` with the URI and its own
storage options, the columns and an optional SQL filter. Rust takes a
`DatasetBuilder` and returns a stream. Python's `lance.scan_partial_state`
takes the storage arguments of `lance.dataset` and returns a
`RecordBatchReader`. Java's `LanceScanner.scanPartialState` takes the
storage options, base store parameters and session of a `ReadOptions` and
returns an `ArrowReader`. The encoded snapshot replaces any version or ref
on those options. The worker sends no request for the manifest file.
Such a scan uses no scalar index and rejects `_rowoffset`. Workers that
share a session cache the metadata of data files under the keys a full open
uses. Every task still reads the deletion files and row ID sequences of its
fragments, and a worker without a session caches nothing.
The bytes are valid only for the same Lance version, and the
caller must send them to the table they came from. Serialization rejects a
slice of a fragment missing from the snapshot, and one past its fragment's
end when the manifest has a trusted physical row count, which needs a writer
version.
Each worker sets its own batch size, readahead, I/O buffer and late
materialization through Rust's `PartialScanOptions` for
`scan_partial_state_with_options`, Python's keyword arguments or Java's
`PartialScanOptions`. Rust and Python also take a statistics callback. The
bytes do not carry these settings. [Partial table state](../../rust/lance/src/dataset/scanner/partial_state.rs) · [Python worker](../../python/python/lance/_dataset/scanner.py) · [Java worker](../../java/src/main/java/org/lance/ipc/LanceScanner.java) · [Examples](../../docs/src/guide/read_and_write.md#scan-splits-from-a-partial-table-state)

For Torch input, `lance.torch.data.LanceDataset` can project nested
fields and metadata such as `_rowid`. When `default_scan_options` select
a subset and there is no explicit sampler filter, `ShardedBatchSampler`
divides consecutive batches of that saved scan among ranks. Each rank
holds all selected row IDs in memory. Account for that cost when choosing
between batch sharding and direct fragment assignments. With fragment
sharding, a saved `limit`, `offset` or search applies to the whole scan:
each rank runs that scan in order and keeps the rows stored in its own
fragments.
[Torch dataset](../../python/python/lance/torch/data.py) · [Batch sampler](../../python/python/lance/sampler.py)

Bind values such as the query timestamp once, then apply the same predicate
on every worker at the pinned version. `plan_splits` refuses a filter or
projection calling a function such as `now()`. It accepts a row ID mask
from Rust's `with_row_id_prefilter`, Python's `row_addr_allowlist` and
`row_addr_blocklist` or Java's `rowIdAllowlist` and `rowIdBlocklist`.
Splits carry only physical ranges, so give every worker the same mask.
Each worker resolves the whole mask and applies the filter to the masked
rows without a scalar index search. A PyArrow
expression filter asking for case-insensitive matching raises an error,
because Lance would match it case-sensitively. Write it in SQL, for example
with `ILIKE`. If the SQL
uses a custom scalar function, call Rust's `register_filter_function` in
each process that plans that filter string. Registration is process-local. A
worker reusing a dataset handle for a serialized filtered read can check it
against the coordinator's embedded manifest. [Filter function registry](../../rust/lance-datafusion/src/udf.rs) · [Row ID masks](../../docs/src/guide/read_and_write.md#plan-scan-splits) · [Snapshot identity](04-lance-versions.md)

For an eligible native scalar-index scan with stable row IDs, Lance can
apply offset and limit to the live matches in the requested fragment order.
The exported plan retains the limit so a distributed executor can apply
additional visibility rules before selecting the page. If an explicit V2
scan repeats a fragment ID, Lance applies pagination above the scan because
each occurrence can need a different range. [Scan planner](../../rust/lance/src/dataset/scanner/plan.rs)

**Storage scope.** Registered bases on the same storage authority reuse
the primary store configuration by default. This includes shallow clones and branches
opened directly at `<root>/tree/<branch>`. For a base on another authority,
supply independent options on each worker through Python's `base_store_params`,
Rust's `DatasetBuilder::with_base_store_params` or Java's
`ReadOptions.Builder.setBaseStoreParams`. An exact URI or the longest
matching prefix takes precedence over primary store reuse. Writes to
`target_bases` through an open table resolve the same bindings, including
per-call overrides. The most specific URI match wins. A table
identifier omits these runtime bindings, so pass the configured handle to
the filtered-read decoder. [Storage resolution](../../rust/lance-table-runtime/src/base.rs) · [Target-base writes](../../rust/lance-table-runtime/src/write/bases.rs) · [Table identifier](../../rust/lance/src/io/exec/table_identifier.rs)

Cross-store reads never inherit primary credentials. Remote tables cannot
read local bases or local external blobs. By default, Lance also rejects
unregistered external blobs (`base_id = 0`). For trusted legacy tables,
Rust and Python expose a read option, `allow_external_blob_outside_bases`,
that permits unregistered blobs and cross-store bases without explicit
bindings when the session policy allows it. [Python read options](../../python/python/lance/__init__.py) · [Java read options](../../java/src/main/java/org/lance/ReadOptions.java)

When preserving a managed Blob on another registered base, a worker can
refer back to primary storage through a registered root. A differently
spelled root must match the dataset's storage authority, store prefix,
path and effective options. It must also share the backend or use the same
built-in local or cloud provider. [Root selection](../../rust/lance-table-runtime/src/blob/managed.rs)

**Cursor pagination.** Rust's `Scanner::paginate` supports whole-snapshot
scans in manifest order, with an explicit sort, with exact row-level
full-text search, or with a single-vector nearest-neighbor query. Explicit
sorts break ties by physical row address.
Full-text pages order by descending normalized score, then ascending
`_rowaddr`, including on stable-row-ID tables. Vector pages cover an
unindexed column or IVF_FLAT, IVF_PQ, IVF_SQ and IVF_RQ segments and break
distance ties by ascending `_rowid`. By default a later page can hold a row
closer than rows already returned. `VectorPaginationMode::StrictDistanceOrder`
omits such rows to keep distances non-decreasing. Consume the page through
`try_into_stream_with_metadata` to clean EOF before reading
`QueryMetadata.next_page_token`. Resuming checks both the snapshot and
query. Custom fragment subsets and physical row selections remain outside
the cursor API. Python's `scanner.to_page` pages plain and sorted scans, not
searches. [Page request](../../rust/lance/src/dataset/scanner/pagination.rs) · [Pagination execution](../../rust/lance/src/dataset/scanner/pagination_exec.rs) · [Vector pagination](../../rust/lance/src/dataset/scanner/pagination_vector.rs)

For scalar scans and simple row-level term or positive OR text searches,
Python's `scanner.to_table_with_total_hits()` returns the page and the
visible match count before offset and limit on the same snapshot. With
`up_to=N`, a count reaching the cap has relation `"gte"`. Smaller counts
have relation `"eq"`. Vector search is unsupported. [Python scanner](../../python/python/lance/_dataset/scanner.py)

**Search scope.** An explicit segment selection with no fragment restriction
searches the selected segments. For an ordinary full-table vector query,
Lance searches indexed candidates, uncovered fragments and stale rows inside
covered fragments. A newer overlay on the vector field can make one row stale
while its neighbors remain searchable in the segment. With `fast_search=True`,
Lance excludes that stale entry and skips the flat fallback that would read
its new value. Fragment coverage alone cannot describe this selection.
[Vector planner](../../rust/lance/src/dataset/scanner/vector.rs) · [Overlay visibility](../../rust/lance/src/index/visibility.rs)

Rust workers can call `Dataset::resolve_vector_target` on the pinned
snapshot. The target supplies segment ownership, fallback fragments and
stale overlay addresses. `search_vector_segment` returns logical row IDs
and distances tagged with their score domain. Java's
`Dataset.planVectorIndexPartitions` ranks one segment's IVF partitions for a
batch of queries, and `Dataset.searchVectorIndexPartitions` searches the
partitions assigned to a worker, returning logical row IDs with distances
in native index units. The Rust scanner handles cases outside direct
retrieval, including quantized refinement. A direct segment search
enforces any supplied upper bound on approximate scores. The scanner can
defer it to exact refinement while still using it to decide when to stop
probing. [Retrieval APIs](../../rust/lance/src/dataset/retrieval/mod.rs) · [Direct scoring](../../rust/lance/src/dataset/retrieval/vector.rs) · [Java dataset API](../../java/src/main/java/org/lance/Dataset.java)

**Assigned BM25 search.** Rust's `CheckedIndexedBm25` imports statistics
exported by `Scanner::fts_global_statistics`. The exporter bounds concurrent
segment opens by memory and I/O parallelism and releases the handles as
it accumulates statistics. [Global statistics](../../rust/lance/src/dataset/scanner/fts.rs)

Python workers construct a process-local context with
`dataset.checked_indexed_bm25` and call
`search_indexed_segments` with their assigned UUIDs. Keep the original
query, index name, pinned URI/version, `expected_snapshot_identity` and
trusted `dataset.fts_global_statistics` bytes together. The identity
check verifies the worker's handle. It cannot verify the origin of the bytes.

This path searches committed segments for an exact, unboosted row-level
`MatchQuery` on a top-level UTF8 field. It omits unindexed rows. The
returned Arrow batch carries logical row IDs, Float32 scores, segment
UUIDs, ordinals and ranks. `segment_limit` applies to **each segment**.
For global top-k over the indexed corpus, assign each segment once,
allow at least k candidates per segment and merge using the returned
`lance.fts.rank_policy`. Use uncapped results if later filtering or
deduplication could remove candidates. On stable-row-ID tables, resolve
physical addresses to break ties. [Checked BM25 import](../../rust/lance/src/dataset/retrieval/bm25_import.rs) · [Python merge example and limits](../../docs/src/guide/read_and_write.md#checked-indexed-bm25-candidates)

**Assigned scalar filtering.** Rust's `evaluate_scoped_exact_scalar_filter`
returns an exact physical address mask or `RequiresResidual` when the
selected indices cannot answer the entire predicate. For a single-key
B-tree, Bitmap, LabelList, ZoneMap or BloomFilter index,
`evaluate_assigned_scalar_filter` takes
the index name, predicate, segment UUIDs and a fragment scope. It rejects
a LabelList segment of format version 0, which does not track nulls, and
segments of different index types under one name. It
returns physical row-address masks.
The lower bound gives guaranteed matches and the upper bound contains
all possible matches. B-tree, Bitmap and LabelList need a complete exact
index plan. ZoneMap and BloomFilter prune: with full coverage they return
an upper bound alone and require a residual, so the worker rechecks the
full predicate on the candidate rows. A standalone `IS NULL` stays exact
when the index stores a null bitmap, as does ZoneMap's `IS NOT NULL`.
Check evaluation coverage separately. If a contributing segment is missing
or an overlay makes the index stale, coverage and the lower bound are empty.
The upper bound spans the requested fragments, so the worker must evaluate
the full predicate on current rows. The `TwoMask` format carries both bounds
and evaluation coverage. Send the original scope and snapshot separately
with a raw Rust result.
[Assigned scalar evaluation](../../rust/lance/src/dataset/retrieval/scalar.rs) · [Result format](../../rust/lance-select/src/result.rs)

Python's `dataset.evaluate_assigned_scalar_filter` takes the SQL predicate,
`index_name`, `expected_snapshot_identity`, `scope_fragments` and
`assigned_segments`. Its `ScalarIndexEvaluation.to_arrow()` adds request
metadata to the two control rows. With exact bounds and full coverage,
`iter_row_addresses()` yields physical addresses for `take_row_addrs` on
the same snapshot, even with stable row IDs. If `requires_residual` is
true, evaluate the full predicate on the unresolved scope. An empty
assignment alone cannot prove there are no matches.
[Python assignment and fallback](../../docs/src/guide/read_and_write.md#assigned-scalar-index-evaluation)

**Publication and retention.** All publishers for a table must use the same
commit protocol. A registered object-store provider can declare its default
commit handler. An explicitly supplied handler or external coordinator takes
precedence. A table created with `enable_table_uuid` keeps a persistent UUID
across its versions and branches. A commit is rejected when the latest
manifest carries a different UUID than the version its transaction read, a
best-effort guard against a table recreated at the same URI. A recreated
table or branch also reuses version numbers. `read_snapshot` in Rust and
Python and `readSnapshot` in Java return a serializable `ReadSnapshot` that
names the table, the branch and the version. A publisher in another process
passes it to Rust's `CommitBuilder::with_read_snapshot`, as `read_version`
to Python's `LanceDataset.commit` or to Java's `CommitBuilder.readSnapshot`.
The commit fails if the table or branch was deleted or recreated since the
read. `execute_batch` and `execute_with_decision` reject a snapshot, so
index segment publication cannot carry one. [Provider contract](../../rust/lance-io/src/storage/providers.rs) · [Commit handler resolution](../../rust/lance-table/src/io/commit.rs) · [Table UUID](../../docs/src/format/table/index.md#table-uuid) · [Read snapshot](../../rust/lance-table-runtime/src/commit/read_snapshot.rs)

Writing a fragment or segment precedes publication. A failed worker can
leave an unreferenced file behind. On a returned build error, Lance makes a
best-effort cleanup of segment directories whose UUIDs it allocated. A caller
that supplied a UUID owns its directory. A Rust publisher can attach owned
fragments, data files, deletion files, Blob payloads and index directories
to `CommitBuilder` with `with_artifacts`. The builder attempts cleanup only
when it can confirm that publication failed. It keeps the files after an
ambiguous timeout and for appends with an idempotency key, since an earlier
attempt may have published them. [Commit artifacts](../../rust/lance-table-runtime/src/commit/artifacts.rs) · [Commit builder](../../rust/lance-table-runtime/src/commit/builder.rs)

A source tag retains the selected manifest and its referenced files.
Cleanup protects uncommitted index files for seven days by default.
Python's `unverified_min_age` and Rust's `with_unverified_min_age` set this
period. Setting `delete_unverified=True` waives it. Python rejects combining
that flag with an explicit minimum age. By default, cleanup reports an
error on an old tagged version.
`error_if_tagged_old_versions=False` lets it clean around retained tags.
Cleanup of a source table cannot see shallow clones at other URIs. Tag the
source version before cloning and keep the tag while a clone reads the
shared files.
Cleanup, version expiry and restore verify the snapshot their handle holds
against the stored manifest. Shallow and deep clones verify their source the
same way, and so does a tag or branch created without an explicit reference,
which uses the checked-out version. A handle opened before the table was
dropped and recreated at the same URI fails and must be reopened. Coordinate
a drop and recreate with any running cleanup.
[Retention checks](../../rust/lance/src/dataset/version_retention.rs) · [Index build cleanup](../../rust/lance/src/index/create.rs) · [Cleanup policy](../../rust/lance/src/dataset/cleanup.rs) · [File classification](../../rust/lance/src/dataset/cleanup/file_verdict.rs) · [Shallow clones and cleanup](../../docs/src/guide/tags_and_branches.md#shallow-clones-and-cleanup)

For a deep clone, Rust's `Dataset::explain_deep_clone` estimates source
copy operations and bytes before writing. It excludes generated metadata
and rewritten Blob descriptors. Python's `deep_clone(..., resume=True)`
can reuse completed copies on a native local destination. Enable it from
the first attempt and retry the same snapshot and destination. The source
needs a persisted transaction identity and must have no managed blobs or
external bases. [Clone preview](../../rust/lance/src/dataset/clone_preview.rs) · [Python clone API](../../python/python/lance/dataset.py)

**Promoting a tag.** `tags.observe` in Rust, Python and Java reads a tag
and returns a single-use snapshot. Its `update` fails if the tag was
written or deleted in between. Its `publish` takes a checked-out version
and replaces the tag's target and whole metadata map in one conditional
write. Native memory, supported Unix filesystems,
and native GCS and Azure stores with the default HTTP transport support
it. After a lost cloud response, read the tag again before promoting.
The snapshot's `delete` removes the tag only if it is unchanged, on a
supported Unix filesystem. For a branch, `branches.inspect_deletion` returns
its identifier with the tags and branches that block deletion.
`delete_if_matches` (Java `deleteIfMatches`) then spares a branch recreated
under the same name.
[Tag observation](../../rust/lance-table-runtime/src/refs.rs) · [Tag publication](../../rust/lance-table-runtime/src/refs/target.rs) · [Python tags](../../python/python/lance/_dataset/refs.py)

**Scalar index maintenance.** On stable-row-ID tables, ordinary and
bounded optimization can leave older address-based scalar segments in
place after a deletion. Scans mask the deleted addresses. Legacy row-ID
segments still require cleanup, as do inverted segments whose BM25 corpus
statistics depend on live rows. Explicit merges honor the requested
selection. With `segment_size_ratio`, a large inverted segment with deleted
rows stays until its size selects it. Scans mask those rows, and they still
count in its BM25 statistics. [Selection rules](../../rust/lance/src/index/append.rs) · [Deletion tests](../../rust/lance/src/index/tests/optimize_deletions.rs)

A merge of segments built at different versions accounts for overlays on
the indexed field. Row-based indices, full-text included, drop stale
entries and index the current values. ZoneMap and BloomFilter rebuild the
summaries of affected fragments. The merged segment's `dataset_version`
advances to the merge snapshot only when its values and row references are
current. A default optimization also refreshes a scalar segment that covers
every fragment once an overlay on its indexed field is newer than it. A
bounded plan for that case can hold merge groups and no build tasks.
Explicit merges and `segment_size_ratio` keep their own selection.
[Overlay refresh](../../rust/lance/src/index/scalar/merge.rs) · [Refresh selection](../../rust/lance/src/index/optimize.rs)

FMIndex merge, remapping and fragment discovery can process partitions
concurrently within memory and I/O limits. A pure merge copies and renumbers
partitions in order, preserving their Burrows–Wheeler and suffix-array data.
Tombstones keep document positions stable when addresses are removed. A staged
merge that needs tagged fragment-reuse translation rebuilds the affected
coverage from the current snapshot. [FMIndex partition merge](../../rust/lance-index/src/scalar/fmindex.rs) · [Staged FMIndex merge](../../rust/lance/src/index/scalar/fmindex.rs)

For JSON path indices, updates use the persisted extracted key type.
Bounded optimization delegates to the BTree, Bitmap or NGram merger after
checking that segments share the path and have compatible targets. A pure
consolidation can reuse the backing index data. If
compaction moved rows covered by a staged NGram-backed JSON segment, the
publisher must rebuild that segment from the current dataset. Lance checks
the backing type and coverage per segment, including when a concurrent
commit forces a rebase. [JSON segment merger](../../rust/lance/src/index/scalar/json.rs) · [Segment publication](../../rust/lance/src/index/lifecycle.rs) · [Conflict checks](../../rust/lance-table-runtime/src/commit/conflict_resolver/check/create_index.rs)

**Budgeting compaction.** `max_source_fragments`, `max_source_rows` and
`max_source_bytes` cap the source work that one plan admits. Python's
`Compaction.plan_with_budget` returns the worker plan together with a
`source_budget` summary from the same pass. When `is_blocked` is set, a
budget held back even the first task, and the next-task fields give what
that task needs. [Python compaction API](../../python/python/lance/optimize.py)

With a session read memory limit, a compaction task charges its decoded
batches, Blob v2 payloads and writer-held batches to that budget. Under a
cgroup memory limit below 2 GiB, a process-wide gate admits at most four
tasks at once and each task reads one fragment at a time. [Compaction memory bounds](../../rust/lance-table-runtime/src/optimize/budget.rs)

Binary-copy compaction can overlap reads with ordered writes within
store and buffer limits. Concurrent vector remappers share a decoded-byte
budget. A highly compressed FLAT or SQ partition can require many times
its file size in memory, so large partitions are remapped in row ranges.
[Binary copy](../../rust/lance-table-runtime/src/optimize/binary_copy/pipeline.rs) · [Decoded-byte budget](../../rust/lance/src/index/vector/bounded_partition_stream.rs) · [Streaming remap](../../rust/lance/src/index/vector/builder/streaming.rs)

**Recovering compaction.** A rewrite preserves the relative order of
surviving rows within each task. New fragment IDs can change the overall
row order. A row offset from the old version can then identify a different row.
[Compaction ordering](../../docs/src/guide/read_and_write.md#compact-data-files)

Rust's `compact_files_with_progress` reports zero completed tasks at
planning time and advances after each successful task. A count of
`total_tasks` can precede a failed commit. Wait for the operation to
succeed before recording publication. [Progress callback](../../rust/lance/src/dataset/optimize.rs)

Rust's `commit_compaction_with_outcome` and
Python's `CompactionCommitError` expose separate `rewrite` and `repack`
outcomes on failure. A published phase carries its version and metrics. If
publication is unknown after a timeout, the manifest write may still land.
Reconcile that phase with the table before retrying its tasks. [Rust commit API](../../rust/lance/src/dataset/optimize.rs) · [Python phase outcomes](../../python/python/lance/optimize.py)

Python's `reclaim_dead_columns=True` selects up to one eligible primary-storage
V2 file per fragment with both dead slots and live columns. For example, after
an embedding is recomputed, this can remove its old column from a shared file
while leaving the replacement embedding file in place. Older snapshots retain
their files until cleanup. Whole-fragment rewrites take precedence when both
kinds of work are eligible. [Compaction options and examples](../../docs/src/guide/read_and_write.md)

**Concurrent deletes.** When only deletes touched a fragment, a rebased
delete can union overlapping deletion vectors. Rust's
`DeleteResult::num_deleted_rows` counts the rows that commit newly removed.
Overlapping rows still cause a retryable conflict if either operation is
an update. [Transaction rules](../../docs/src/format/table/transaction.md#delete) · [Deletion merge](../../rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs)

**Concurrent schema changes.** An append whose files write a column that
a concurrent commit dropped still commits, without that column's values.
If a later commit in the window gives the dropped field ID to a new column,
the append gets a retryable conflict. [Append checks](../../rust/lance-table-runtime/src/commit/conflict_resolver/check.rs)

**Retrying an append.** Rust's `CommitBuilder::with_append_idempotency_property`
deduplicates an append to an existing branch, or several append
transactions committed together with `execute_batch`. Every attempt must
use the same nonempty property value and original read version, and every
transaction in a batch must carry that value. If that append
already committed, the error exposes its version. Retain the intervening
transaction history so the check can establish the outcome. For a single
append transaction, Python's `LanceDataset.commit` takes
`append_idempotency_property` and raises `AppendAlreadyCommittedError` with
`committed_version`. Java's `CommitBuilder.appendIdempotencyProperty` throws
`AppendAlreadyCommittedException`.

Python's `LanceDataset.commit_batch` lacks the idempotency option. It
generates a new UUID for the merged transaction and returns it only after
success. If the publisher needs to retry after a lost response, use
`LanceDataset.commit` with one keyed `Append` transaction containing all
selected fragments from the first attempt onward. [Python commit API](../../python/python/lance/dataset.py) · [Batch commit](../../rust/lance-table-runtime/src/commit/builder.rs)

The retry deadline bounds backoff and the snapshot refresh before the
next attempt. A commit already in progress can finish after that deadline.
[Commit retries](../../rust/lance-table-runtime/src/commit/retry.rs)

Each external transaction file has a fresh per-attempt filename. For
recovery, follow the committed manifest and read the logical transaction
UUID or idempotency property from its transaction record. A custom Rust
commit handler can receive that UUID and the original read version through
`commit_with_transaction_id` for both inline and external transactions.
Cleanup and version expiry find the snapshots they keep through the
handler's `resolve_cleanup_location`. Override it with a read-only lookup
when `resolve_version_location` can register or repair a version.
History reads, version listings and `tracked_files` on a named branch verify
its identity if the name and version are reused after branch recreation. [Commit builder](../../rust/lance-table-runtime/src/commit/builder.rs) · [Commit handler](../../rust/lance-table/src/io/commit.rs) · [Transaction records](../../rust/lance-table-runtime/src/commit/publish.rs)

**Staging writes.** Rust's experimental `Dataset::begin_experimental_transaction`
stages several appends, deletes, updates and merge inserts in one process
and commits them as one version. `StagedChanges` in `lance-table` records each write as an
ordered step and maintains the working manifest. The transaction's
`scan` reads the staged rows and pins the base version, so the commit then
needs that version to still be the latest. A `delete` or `update` asserts
that the cells it read are unchanged, or pins the base version when it
cannot. A staged snapshot cannot be serialized for workers or indexed.
Cleanup does not protect staged files.
A failed commit may still have landed. Compare the transaction's `id` with
the dataset history before writing the rows again. [Staged transactions](../../rust/lance/src/dataset/staged.rs) · [Working manifest](../../rust/lance-table/src/transaction/staged.rs)

**Concurrent action sets.** A `CompositeOperation` must carry the nonzero
version it read. Lance compares the manifest entries each step depends on
across the commit window. It also checks facts recorded by intervening
transactions, such as inserted rows or written keys. Mixed pairs of action
sets and named operations use the same checks in either commit order.
For example, a named `Project` depends on the entire schema it replaces.
Conflict messages name the affected user steps. [Named operation footprints](../../rust/lance-table/src/transaction/action/footprint/legacy.rs)

If applying the actions to the latest manifest
fails after a concurrent commit, Lance replays them at their read version.
Success there yields a retryable conflict. Rejection at both versions
preserves the latest rejection. An unsupported feature or a failure to load
replay inputs surfaces its own error. [Action-set conflict window](../../rust/lance-table/src/transaction/action/footprint/window.rs) · [Commit conflict classification](../../rust/lance-table-runtime/src/commit/transaction.rs)

**Concurrent configuration writes.** A named `UpdateConfig` that replaces
the dataset config removes every omitted key. Even an empty replacement
conflicts with another replacement, a nonempty incremental edit or an
overwrite that sets config keys, in either commit order. An empty incremental
patch leaves the map untouched. [Named conflicts](../../rust/lance-table/src/transaction/conflicts.rs) · [Config replacement tests](../../rust/lance-table-runtime/src/commit/conflict_resolver/tests/config_replacement.rs)
