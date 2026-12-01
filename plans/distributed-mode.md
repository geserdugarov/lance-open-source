# Distributed mode development

**Proposal.** Start with a recoverable, multi-worker vector index build on
shared storage. Then use the same snapshot and task ownership rules for
distributed reads and vector search. Use Lance-Ray as the first runner. Lance
owns the meaning of a row, index coverage and publication. The runner owns
placement, attempts, resource budgets and recovery. [Existing distributed operations](docs/06-distributed-current-state.md) · [Lance-Ray search implementation at the reference revision](https://github.com/lance-format/lance-ray/blob/f155c32425bd3664c88fb4d1c17a3ef7a6314bbe/lance_ray/search.py)

## Publish a recoverable index build

1. **Record the input.** Resolve the table identity, branch identity and
   manifest version once. A deleted branch can be recreated at the same name
   and version. A Rust worker can compare `Dataset::snapshot_identity()`
   with the recorded identity when the source manifest supplies one. Give the
   job its own source tag and verify that it still selects the recorded
   snapshot on recovery. If a tag update conflicts or
   an S3 acknowledgement is lost, read the tag before retrying. Persist the
   target field ID, intended fragments, metric, index parameters and model
   digests alongside the job ID. For the first physically merged build,
   prepare a shared IVF model and PQ codebook once. Python's
   `IndicesBuilder.prepare_global_ivf_pq` supports CPU and optional cuVS
   training. Distribute the same arrays to all fragment workers. [Snapshot identity](../rust/lance/src/dataset/snapshot_identity.rs) · [Tag update semantics](../docs/src/guide/tags_and_branches.md) · [Shared model preparation](../python/python/lance/indices/builder.py)
2. **Dispatch disjoint fragment groups.** Each worker opens the pinned source,
   verifies the model and calls `create_index_uncommitted`. Give each attempt a
   fresh segment UUID. Keep data on shared storage and return the native
   segment metadata with the job, task and attempt IDs. Bound concurrent
   workers and in-flight batches so shuffle and model memory fit on each host.
3. **Select the output.** Persist one successful attempt for each task. Check
   the job, source, field and model identity, unique UUIDs and the exact union
   of fragment coverage. Reject gaps and overlaps before publication. Compare
   committing the segments directly with merging bounded groups of compatible
   worker outputs. Measure both build time and query fanout.
4. **Publish and recover.** Persist the selected UUIDs and publication intent
   before invoking `commit_existing_index_segments`. Use a single authorized
   publisher. On a timeout or restart, check the retained manifest history for
   that intent, even if a later commit has replaced the index. Record the
   committed version and verify effective coverage against the intended rows.
   For a full build of a supported single-vector IVF index, request
   `include_coverage_gaps=True` at that version. Require zero
   `coverage.missing_live_rows` and check overlay replay separately. If the
   count is unavailable, compare eligible row IDs with the selected outputs.
   For a partial replacement after compaction, include the retained segments
   in this check. Two workers' original fragments can now share one live
   fragment whose coverage depends on both segments.
   If history is insufficient to determine the outcome, hold the job for
   reconciliation. A new coordinator can take over once the previous publisher
   is fenced from both the job record and the commit path.

The first end-to-end test should kill a worker after its files are written,
run two attempts of one task, and drop the commit acknowledgement. After
recovery, one logical index must be visible with exactly the selected
segments and coverage. Repeat with a concurrent append, a fragment rewrite,
and a coordinator restart before retiring the source tag. Track any
caller-assigned segment UUIDs so that recovery can retire losing attempts
after it establishes which outputs were published. Cleanup can reclaim
uncommitted index files after seven days. Keep build and recovery within that
window with `delete_unverified=False` and `error_if_tagged_old_versions=False`,
or suspend cleanup for longer jobs. [Segment build and commit rules](docs/05-distributed-vector-index-creation.md) · [Concurrent reindex tests](../rust/lance/src/dataset/optimize/tests/concurrent_reindex.rs)

## Extend the runner to writes and maintenance

- **Ingestion.** Dispatch Python's `write_fragments` or Rust's
  `InsertBuilder::write_uncommitted_fragments_stream` and publish one
  selected result per input group. For an append to an existing branch,
  the Rust publisher can use `with_append_idempotency_property`.
  Persist the property name, value and
  original read version for every retry. A duplicate reports the version that
  won. To commit several workers' append transactions with `execute_batch`,
  put the same value on each of them. A Python publisher passes
  `append_idempotency_property` to `LanceDataset.commit` and reads
  `committed_version` from `AppendAlreadyCommittedError`. For `commit_batch`,
  persist the logical transaction UUID and match it against
  `read_transaction(version)` in retained history. Each attempt can write a
  different transaction filename. Keep the files on an ambiguous response.
  A keyed append can reuse files published by a previous attempt.
  Test a lost acknowledgement followed by another commit and account for every
  input row exactly once. [Rust commit builder](../rust/lance-table-runtime/src/commit/builder.rs) · [Python transaction API](../python/python/lance/dataset.py)
- **Optimization.** Transport Lance's native optimization plan, task results
  and original planning options. Run its build and merge stages on workers.
  Test a missing result in bounded consolidation and require complete selected
  coverage at commit. For an IVF append with rebalancing enabled, leave task
  and segment row bounds unset. Check both a small append that adds a delta
  and a growing partition that triggers a merge of the shared-model suffix.
  On a Dot IVF_PQ index, compare unrefined recall after the append with a
  single build over all rows. A concurrent overlay can invalidate the merged
  coverage at commit. Lance reports a retryable conflict when that coverage
  was valid at the publisher's read snapshot and invalid input otherwise.
  Refresh the dataset and rerun the optimization.
  Exercise Python's `segments_to_consolidate` by splitting one large selected
  segment. Pass the UUID selection and `max_rows_per_segment` to both plan
  and commit, then check that the other segments keep their coverage.
  Repeat on a shallow clone with inherited and local segments. Verify
  that consolidation writes to the clone and leaves the source files intact.
  [Optimizer](../rust/lance/src/index/optimize.rs) · [Optimization options](../rust/lance-index/src/optimize.rs) · [Consolidation tests](../rust/lance/src/index/optimize/consolidate/tests.rs)
- **Scalar indices.** Run the same bounded optimizer on an FMIndex with an
  appended fragment and existing partitions. After the merge, compare
  substring matches with a scan of the same snapshot, including deleted
  and overlay-updated text. Exercise bounded JSON path optimization with
  BTree, Bitmap and NGram targets. Compare each merged index with a scan
  of the same JSON path after an append and a deletion. If compaction moves
  rows during a staged NGram-backed JSON build, rebuild the affected segment
  from the current dataset before publishing it. [FMIndex partition merge](../rust/lance-index/src/scalar/fmindex.rs) · [JSON segment merger](../rust/lance/src/index/scalar/json.rs) · [Staged publication tests](../rust/lance/tests/scalar_merge/mod.rs)
- **Full-text indices.** Let each worker build an independent `INVERTED`
  segment with a Lance-generated UUID. Publish the selected segments,
  replace text in one fragment and append a new segment for that fragment.
  Before merging, verify that a search for the removed term excludes the
  changed row. After a deletion and optimization, compare BM25 scores
  with a fresh build. [Segment coverage](../rust/lance/src/io/exec/fts/segments.rs) · [Deletion tests](../rust/lance/src/index/tests/optimize_deletions.rs)
- **Compaction.** Transport native compaction tasks and return their results to
  the publisher. Plan with Python's `Compaction.plan_with_budget` so the
  scheduler can tell a table with no work from one whose first task exceeds
  a source budget. Exercise a mixed rewrite and column repack with a failure
  after the rewrite commits. Persist the per-phase status from
  `CompactionCommitError`, including the version of a published rewrite.
  Retry only work confirmed unpublished. Reconcile an unknown phase before
  releasing its files or dispatching a replacement. [Compaction commit](../rust/lance-table-runtime/src/optimize/commit.rs) · [Python phase outcomes](../python/python/lance/optimize.py)
- **Column placement.** To separate embeddings from wide payloads, send
  Rust's `plan_repack_columns_with_output_bases` result to one executor.
  It runs the plan serially and publishes one data replacement. First
  use two prefixes in one store and open the table with the primary
  configuration. Then put the payloads in another store and verify that
  the default open fails until workers supply independent `base_store_params`.
  In both cases check that an embedding-only scan skips the payload files
  and that fetching the winning rows by ID returns the original payloads.
  For a recomputed embedding, exercise `reclaim_dead_columns=True` and check
  that the replacement file keeps its path. [Multi-base repack tests](../rust/lance/tests/repack_output_bases.rs) · [Reclamation options](../docs/src/guide/read_and_write.md)

## Distributed reads and vector search

Start with projected scans on disjoint fragments and exact search over a
pinned snapshot. For a filtered scan, bind the predicate once and use
`dataset.fragment_ids(filter=...)` to select candidate fragments. A
Java driver can use `Dataset.candidateFragmentIds(filter)`. Include a
fragment ID with the high bit set and pass it through to the worker scan
with the same bit pattern. Keep fragments with inconclusive statistics.
For a Rust runner using a custom filter function, register it in each
process that plans the filter string. Each worker applies the bound
predicate and the snapshot's deletions, then streams Arrow batches with
bounded queues. Compare one scanner per fragment with the size-bounded
splits from `plan_splits`, which packs small fragments and cuts large ones
into `fragment_slices`. A Java driver calls `LanceScanner.planSplits` and
passes each split to `ScanOptions.Builder.fragmentSlices`. Check that each
live row is returned once. For scans reading Blob v2 payloads as binary,
cap physical rows with `max_rows` and measure payload bytes separately.
`max_bytes` excludes payloads stored outside the data file. Sum
`scalar_index_evaluations` from each scan's `ScanStatistics.all_counts`,
treating an absent key as zero. This counts repeated scalar searches even
when the index is warm. Read `indexed_rows` on the `ScalarIndexQuery` line
of a worker's plan to see how much of its scope the scalar index covers.
[Fragment pruning and filter registration](docs/06-distributed-current-state.md#snapshot-boundaries) · [Scan counters](../python/python/lance/lance/__init__.pyi)

For an unfiltered Rust projection, compare a scanner with
`lance_table_runtime::scan_fragments` on the same fragments. Construct
`FragmentReadContext::from_manifest` with the worker's `TableStorage` and
the pinned manifest. Assign a noncontiguous subset and compare `_rowid`,
`_rowoffset` and projected values across deletions and overlays. A worker
using only the subset to count offsets would return different positions.
[Fragment reads](../rust/lance-table-runtime/src/fragment/read_context.rs)

For serialized filtered reads, embed the planning manifest with
`table_identifier_from_dataset_with_manifest` before dispatch. Test a
worker that supplies a handle to another table recreated at the same URI
and version. Both filtered-read decoders must reject it. In a separate case,
let a reopened handle learn file sizes and verify it still matches the
planned snapshot. For a named branch, open the worker handle directly at
the planned physical URI, such as `<root>/tree/dev`. Verify that it reads
the same rows and that a handle at a different URI fails even at the same
version. For a cross-store base, supply the worker's own `base_store_params`
when opening the handle and pass it to the decoder.
[Table identifier](../rust/lance/src/io/exec/table_identifier.rs) · [Filtered-read round trips](../rust/lance/src/io/exec/filtered_read_proto.rs)

For an ordered scan, compare the merged worker output with a paginated
whole-snapshot Rust scan. Put equal sort keys in different fragments and
across a page boundary. Consume each reference page to EOF and resume with
its token on the pinned snapshot. Use the runner's fragment assignments to
track worker progress. For exact full-text search, include equal BM25 scores
on opposite sides of a page boundary. Compare the merged results with
whole-snapshot cursor pages ordered by score descending and physical row
address ascending. For a client that pages by stable row ID, enable
`with_stable_row_id_tiebreak` on each worker's full-text node and update a
tied row between two pages. Fragment subsets cannot resume a whole-snapshot
cursor.
[Pagination execution](../rust/lance/src/dataset/scanner/pagination_exec.rs)

For exact search, merge the local top-k from each disjoint selection using
the same distance and tie policy. Fetch wide payload columns after final
selection. A Python driver can pass the ranked Arrow `_rowid` array or
chunked array directly to `take_row_ids` on the pinned dataset. Pass
`missing_row_policy="error"` so a missing candidate fails the fetch before
payloads are paired with scores. Check the returned order across fragment
and chunk boundaries. [Python take API](../python/python/lance/dataset.py)

For approximate nearest-neighbor (ANN) search, assign each selected segment
to one task. Estimate the work for the probed partitions from the pinned
snapshot's `ivf.partition_bytes`. If the layout cannot report byte counts,
use `partition_entry_counts` when available. Measure bytes and request
counts on both cold and warm handles. An eligible IVF-PQ, IVF-RQ, IVF-SQ
or IVF-FLAT auxiliary partition can fit in one range request when its
column pages align. A reused IVF handle or resident RaBitQ codes can remove
reads, and a prefilter that selects no rows can skip the partition search. [IVF scan statistics](docs/03-index-on-disk-and-search.md#8-caching) · [Single-range reads](../rust/lance-file/src/reader/single_get.rs)

In Rust, resolve the query's full scope with `Dataset::resolve_vector_target`
before dividing work by segment. Use the resulting coverage to assign both
uncovered fragments and stale overlay addresses to `flat_search_fragments`.
Run `search_vector_segment` for the indexed candidates and preserve their
score domain through the merge. For example, an overlay can
move one indexed vector close to the query. A segment task using
`fast_search=True` excludes its stale entry, and a task scanning only
uncovered fragments misses the updated vector. Give each fallback row one
owner. When shipping a native ANN sub-index plan, check that its quantized
refinement factor survives transport and express required masks through the
prefilter child. The encoder rejects standalone overlay and external masks.
Use the complete core scanner if the adapter cannot represent a restriction
or identify the fallback rows. [Retrieval kernels](../rust/lance/src/dataset/retrieval/mod.rs) · [Search scope and fallback](docs/03-index-on-disk-and-search.md#5-unindexed-fragments-the-delta-at-query-time) · [ANN plan transport](../rust/lance/src/io/exec/ann_proto.rs)

Keep candidate IDs and distances through the global merge. Match the core
planner's candidate budget and prefilter/postfilter order. For a mixed
ANN/flat result, use exact scores by default. When only quantized refinement
was requested, retain the indexed RQ or SQ8 scores and put the flat scores
on the same distance scale. For cosine queries on IVF_RQ and on the flat
and HNSW variants of PQ and SQ, compare scanner scores and range bounds in
`1 - cos` units across indexed and fallback rows before truncating to the
final k. Treat a missing worker result as a failed query. [Refinement rules](docs/03-index-on-disk-and-search.md#6-exact-and-quantized-refinement)

For XTR multivector search, compare unrefined cosine distances on
`IVF_HNSW_SQ` with the single-node scanner. Include a document with a
token distance below the lower bound but a combined distance inside the
range. Apply the bounds after combining token scores for each document.
[Multivector scoring](docs/02-vector-indices.md#multivector-search-warp)

## Acceptance and scaling

Use a multi-fragment fixture with two index segments, an uncovered append,
a deletion, an updated vector inside a covered fragment and a compaction
that remaps row addresses. Check returned row identities and distances
against single-node Lance at the same version and options. Use exact search
with the index disabled as ground truth for L2, cosine and Dot. Require
recall@k of at least 0.5 in the index tests and measure against the workload's
quality target. Include prefiltered and postfiltered requests, stable row
IDs and a tie at the top-k boundary.

Once these cases pass, compare 1, 2, 4 and 8 workers on the same input.
Report rows per second, p95 query latency, driver and worker peak memory,
shuffle and candidate bytes, and per-task skew. Normalize throughput to the
single-worker run and record object-store and CPU concurrency settings so an
I/O or driver bottleneck is visible. For a Rust worker, set `ComputeConfig`
before the first use of the compute pool or its defaults, and set
`ObjectStoreParams::io_parallelism` when opening the store. [Compute configuration](../rust/lance-core/src/utils/tokio.rs) · [Store options](../rust/lance-io/src/object_store.rs)

To measure read backpressure, give each Rust worker one `Session` configured
with `with_read_memory_limit(bytes)` and use it to open the worker's datasets.
For projected fields of known decoded width, set `DecodedColumnWidths`
on the worker's scanner or decoded `FilteredReadExec`. The serialized plan
does not carry these estimates. Record `read_budget_wait_time` alongside
peak process memory. An index load on a cache miss reserves its estimated
size from the same limit. Count index cache residency separately. A queued
output batch can retain a read-budget reservation until its last owner
releases it. With a finite DataFusion task pool, a single-query IVF search
also reserves each partition's encoded bytes and loads partitions without
the WaRP request planner. Record the pool limit with the request counts.
Use the same worker settings for the CPU baseline in the NPU experiment.
[Session read budget](../rust/lance/src/session.rs) · [Overdraft lifetime](../rust/lance-io/src/read_budget.rs) · [NPU acceleration](npu-acceleration.md)
