# Distributed mode development

**Proposal.** Start with a recoverable, multi-worker vector index build on
shared storage. Then use the same snapshot and task ownership rules for
distributed reads and vector search. Use Lance-Ray as the first runner. Lance
owns the meaning of a row, index coverage and publication. The runner owns
placement, attempts, resource budgets and recovery. [Existing distributed operations](docs/06-distributed-current-state.md) · [Lance-Ray search implementation at the reference revision](https://github.com/lance-format/lance-ray/blob/f155c32425bd3664c88fb4d1c17a3ef7a6314bbe/lance_ray/search.py)

## Publish a recoverable index build

1. **Record the input.** Resolve the table identity, branch identity and
   manifest version once. A deleted branch can be recreated at the same name
   and version. Compare Rust's `Dataset::snapshot_identity()` or Python's
   `dataset.snapshot_identity` with the recorded identity on every worker
   when available. The checked Python retrieval APIs require this identity.
   Record `dataset.uuid` when available and log the writer version and
   feature flags from `dataset.manifest_info()` for diagnostics. Give the
   job its own source tag and verify that it still selects the recorded
   snapshot on recovery. If a tag update conflicts or
   an S3 acknowledgement is lost, read the tag before retrying. Persist the
   target field ID, intended fragments, metric, index parameters and model
   digests alongside the job ID. Validate the column, metric and index
   type before training or allocating workers. For the first physical
   merge, prepare a shared IVF model and PQ codebook once. Python's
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
   direct publication of query-ready segments with merging bounded groups
   of compatible worker outputs. Test an `IVF_RQ` build whose last group
   has one row-major shard. Merge that group too and record the new packed
   segment UUID for publication. Measure build time, publisher peak memory
   and query fanout as the number of segments grows.
4. **Publish and recover.** Persist the selected UUIDs and publication intent
   before invoking `commit_existing_index_segments`. Use a single authorized
   publisher. On a timeout or restart, check the retained manifest history for
   that intent, even if a later commit has replaced the index. In Python,
   open the branch head and page back with `versions_before`, starting at
   `dataset.version + 1`. Inspect the segment UUIDs in those snapshots.
   `transaction_history` lists the retained operations and the version gaps
   that cleanup left. Treat a gap as insufficient history.
   A retry deadline can expire while a commit is in progress. Record the
   committed version and verify effective coverage against the intended rows.
   For a full build of a supported single-vector IVF index, request
   `include_segment_stats=True` and `include_coverage_gaps=True` at that
   version. Check `coverage.uncovered_fragment_ids` for any live fragments
   the job was meant to cover.
   Within covered fragments, require zero `coverage.missing_live_rows` and
   check overlay replay separately. If coverage or the count is unavailable,
   compare eligible row IDs with the selected outputs.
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
after it establishes which outputs were published. A source tag protects the
input snapshot. For uncommitted outputs, keep `delete_unverified=False`
and ensure every cleanup run uses an `unverified_min_age` longer than the
build and recovery window. The default is seven days. To clean around
retained tags, set `error_if_tagged_old_versions=False`. Suspend cleanup if
the oldest output might age out before recovery. [Segment build and commit rules](docs/05-distributed-vector-index-creation.md) · [Concurrent reindex tests](../rust/lance/src/dataset/optimize/tests/concurrent_reindex.rs)

## Extend the runner to writes and maintenance

- **Ingestion.** Dispatch Python's `write_fragments` or Rust's
  `InsertBuilder::write_uncommitted_fragments_stream` and publish one
  selected result per input group. For an append to an existing branch,
  the Rust publisher can use `with_append_idempotency_property`.
  Give each logical append a unique nonempty property value. Preserve the
  property name, value, original read version and intervening history for
  retries. For Rust's `execute_batch`, put the same value on every input
  transaction. In Python, collect the selected fragments in one `Append`
  transaction and pass `append_idempotency_property` to `LanceDataset.commit`.
  A duplicate raises `AppendAlreadyCommittedError` with `committed_version`.
  Python's `commit_batch` generates a fresh merged UUID internally and
  returns it only on success. Replaying a batch after a lost response can
  duplicate every row. Retain the files if publication is uncertain.
  A keyed append can reuse files published by a previous attempt.
  For a single keyed `Append`, take a `ReadSnapshot` when the job records
  its read version and pass it to the commit. Recreate the branch at the
  same version before publication and check that the commit fails.
  Test a lost acknowledgement followed by another commit and account for every
  input row exactly once. On a stable-ID fixture with no other data changes,
  verify the net insertion count with
  `dataset.delta(compared_against=read_version).change_counts()`.
  [Rust commit builder](../rust/lance-table-runtime/src/commit/builder.rs) · [History and row changes](docs/04-lance-versions.md)
- **Optimization.** Transport Lance's native optimization plan, task results
  and original planning options. Run its build and merge stages on workers.
  Test a missing result in bounded consolidation and require complete selected
  coverage at commit. For an IVF append with rebalancing enabled, leave task
  and segment row bounds unset. Check both a small append that adds a delta
  and a growing partition that triggers a merge of the shared-model suffix.
  On a Dot IVF_PQ index, compare unrefined recall after the append with a
  single build over all rows. Build a delta segment over a fragment after
  an overlay updated its vectors, then merge it with an older segment. With
  `fast_search=True` the merged index must still return those rows.
  A concurrent overlay can invalidate the merged
  coverage at commit. Lance reports a retryable conflict when that coverage
  was valid at the publisher's read snapshot and invalid input otherwise.
  Refresh the dataset and rerun the optimization.
  Exercise Python's `segments_to_consolidate` by splitting one large selected
  segment. Pass the UUID selection and `max_rows_per_segment` to both plan
  and commit, then check that the other segments keep their coverage.
  Repeat on a shallow clone with inherited and local segments. Verify
  that consolidation writes to the clone and leaves the source files intact.
  [Optimizer](../rust/lance/src/index/optimize.rs) · [Optimization options](../rust/lance-index/src/optimize.rs) · [Consolidation tests](../rust/lance/src/index/optimize/consolidate/tests.rs)
- **Segment merge.** Reduce a published vector index with Lance's
  `plan_index_segment_merge`. Run its tasks on workers, commit the round and
  merge the outputs in a second round. Return two attempts of one task and
  commit the round in two calls. An append between plan and commit must not
  fail the round. An update to an indexed vector in a source's fragment must,
  and the runner plans again. Check recall against exact search after each
  round, including `IVF_RQ` and `IVF_PQ`, whose merged codes are restored
  before the next merge. Schedule cleanup for the losing outputs.
  [Segment merge](docs/05-distributed-vector-index-creation.md#merging-the-segments-of-a-committed-index)
- **Scalar indices.** Run the same bounded optimizer on an FMIndex with an
  appended fragment and existing partitions. After the merge, compare
  substring matches with a scan of the same snapshot, including deleted
  and overlay-updated text. On a table whose B-tree covers every fragment,
  update one indexed value through an overlay and plan a default bounded
  optimization. The plan has merge groups and no build tasks. After its
  commit a second plan is empty. Exercise bounded JSON path optimization with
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
  a source budget. Track completed tasks separately from publication,
  as Rust's `compact_files_with_progress` does. Exercise a mixed rewrite
  and column repack with a failure after the rewrite commits. Persist the
  per-phase status from `CompactionCommitError`, including the version
  of a published rewrite. Retry only work confirmed unpublished.
  Reconcile an unknown phase before
  releasing its files or dispatching a replacement. Compare surviving rows
  by a unique application key across versions. A rewrite preserves order
  within a task but can reorder fragments. [Compaction commit](../rust/lance-table-runtime/src/optimize/commit.rs) · [Python phase outcomes](../python/python/lance/optimize.py)
- **Column placement.** To separate embeddings from wide payloads, send
  Rust's `plan_repack_columns_with_output_bases` result to one executor.
  It runs the plan serially and publishes one data replacement. First
  use two prefixes in one store and open the table with the primary
  configuration. Then put the payloads in another store and verify that
  the default open fails until workers supply independent `base_store_params`.
  Append through an open table with `target_bases` and overlapping URI
  prefixes. Reopen with the same bindings and verify that the most specific
  match selected the destination for both the write and the read.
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
matching live row is returned once. Repeat with a row ID allowlist. Give
the planner and every worker the same mask and include a stable-row-ID
table, where the IDs differ from the physical ranges in the splits. For
scans reading Blob v2 payloads as binary, cap physical rows with `max_rows`
and measure payload bytes separately.
`max_bytes` excludes payloads stored outside the data file.
[Fragment pruning and filter registration](docs/06-distributed-current-state.md#snapshot-boundaries)

On a table with many fragments, compare workers that open the dataset
with workers that call `scan_partial_state` (Java
`LanceScanner.scanPartialState`) on the bytes from
`serialize_partial_state`. Give both sides the same read options, such
as the batch size. Record manifest bytes and object-store requests
per task. Run each side with a session that outlives the task and with a
new session per task. A shared session keeps data file metadata between
partial scans, while every task still reads its deletion files and row ID
sequences. Include a selective filter that a scalar index would serve,
since a partial scan uses no index. Check the combined rows against the
unsplit scan, and that a worker on another Lance version rejects the bytes.
[Partial table state](../rust/lance/src/dataset/scanner/partial_state.rs) · [Java worker](../java/src/main/java/org/lance/ipc/LanceScanner.java) · [Examples](../docs/src/guide/read_and_write.md#scan-splits-from-a-partial-table-state)

For a B-tree and an unindexed append, compare the ordinary split plan
with Python's `plan_splits(indexed_max_fragments=4, unindexed_max_rows=1000)`.
Use the same limits in Rust's `IndexSplitPolicy` and Java's `SplitOptions`.
Check split boundaries across bindings, including alternating coverage
and an overlay. Repeat with aggregate splits and compare the merged count
and a sample variance with the unsplit scan, using splits of unequal size.
Keep the same filter on every worker and measure the slowest task as well
as total work.
[Split options by language](docs/06-distributed-current-state.md#snapshot-boundaries) · [Aggregate splits](../rust/lance/src/dataset/scanner/aggregate_split.rs)

Sum `scalar_index_evaluations` from each scan's `ScanStatistics.all_counts`,
treating an absent key as zero. This includes searches on a warm cache.
A worker reading only slices of the unindexed append should start zero
searches. A mixed split should search the covered fragments and scan the
rest. On the plan's `ScalarIndexQuery` line, `indexed_rows` counts whole
selected fragments, so summing it across slices can count the same rows
repeatedly. [Scan counters](../python/python/lance/lance/__init__.pyi) · [Scan source](../rust/lance/src/dataset/scanner/source.rs)

For direct scalar filtering, assign disjoint fragments to Rust or Python
workers. Give each worker all contributing segment UUIDs for one single-key
B-tree, Bitmap or LabelList index. Call `evaluate_assigned_scalar_filter` on
the pinned handle. Check the snapshot and scope alongside Rust's `TwoMask`
or in Python's `to_arrow()` metadata. Accept a mask as final only when the
bounds agree and evaluation coverage equals the requested scope. A ZoneMap
or BloomFilter index returns candidates and requires a residual even with
full coverage, so recheck the full predicate on those rows. In Python, feed
`iter_row_addresses()` to `take_row_addrs` on that snapshot. After deferred
compaction, omit one contributor and verify that the runner responds to
`requires_residual` by evaluating the full predicate with scalar indices
disabled. Compare physical addresses with the unsplit scan, including nulls
and deletions. [Assigned scalar tests](../rust/lance/src/dataset/retrieval/tests.rs) · [Python worker example](../docs/src/guide/read_and_write.md#assigned-scalar-index-evaluation)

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

For Python BM25 workers, start with a fully indexed text field and an
exact, unboosted `MatchQuery`. Export `fts_global_statistics` once. Each
worker reconstructs `checked_indexed_bm25` from the trusted request and
searches its assigned segments. Compare an uncapped merge with one using
`segment_limit=k` on each segment. Check the native tie order, reject
duplicate attempts and require a result even from a segment with no hits.
Append an unindexed match, pin the new snapshot and refresh the statistics.
Verify that an uncapped full scan includes the match and assigned segment
searches omit it. [Checked BM25 candidates](../docs/src/guide/read_and_write.md#checked-indexed-bm25-candidates)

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

For Auto probing in Rust, pass each segment's `AutoProbePrefilterContext` to
`compute_auto_probe_nprobes` even for small k. Compare the initial probes
against the scanner at 1% selectivity with `k=10`, then repeat with fixed
probes. Record recall alongside partition reads. Returning ten rows alone
cannot show whether the probes found the closest ten matches.
[Probe policy](docs/03-index-on-disk-and-search.md#fixed-and-automatic-probing)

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
final k. Treat a missing worker result as a failed query.

Include a PQ candidate whose approximate distance exceeds the upper bound
but whose exact distance is in range. With fixed probes, omit that upper
bound from `search_vector_segment` and apply it in `refine_vector_candidates`.
Use the scanner when adaptive probing needs the bound for its stopping
rule or `classify_vector_scoring` returns `FallbackRequired`. Exercise
quantized refinement through the scanner even when the requested fragments
are all unindexed. [Direct vector search](../rust/lance/src/dataset/retrieval/vector.rs) · [Refinement rules](docs/03-index-on-disk-and-search.md#6-exact-and-quantized-refinement)

For XTR multivector search, compare unrefined cosine distances on
`IVF_HNSW_SQ` with the single-node scanner. Include a document with a
token distance below the lower bound but a combined distance inside the
range. Apply the bounds after combining token scores for each document.
With at most k prefiltered documents, put several matching tokens from
one document in the first probes and a second document in a later
partition. Check distinct document counts and finite scores for both.
[Multivector scoring](docs/02-vector-indices.md#multivector-search-warp)

## Acceptance and scaling

Use a multi-fragment fixture with two index segments, an uncovered append,
a deletion, an updated vector inside a covered fragment and a compaction
that remaps row addresses. Check returned row identities and distances
against single-node Lance at the same version and options. Use exact search
with the index disabled as ground truth for L2, cosine and Dot. Require
recall@k of at least 0.5 in the index tests and measure against the workload's
quality target. Include prefiltered and postfiltered requests and a tie
at the top-k boundary. Test deferred remapping on a table with physical
row IDs. On a stable-row-ID table with a default vector index, verify
that deferred remapping is rejected and run the test with eager remapping.
[Segment identity checks](docs/04-lance-versions.md)

Once these cases pass, compare 1, 2, 4 and 8 workers on the same input.
Report rows per second, p95 query latency, driver and worker peak memory,
shuffle and candidate bytes, and per-task skew. Normalize throughput to the
single-worker run and record object-store and CPU concurrency settings so an
I/O or driver bottleneck is visible. For a Rust worker, set `ComputeConfig`
before the first use of the compute pool or its defaults, and set
`StorageParams::io_parallelism` when opening the store. [Compute configuration](../rust/lance-core/src/utils/tokio.rs) · [Store options](../rust/lance-io/src/storage.rs)

To measure read backpressure, give each Rust worker one `Session` configured
with `with_read_memory_limit(bytes)` and use it to open the worker's datasets.
For projected fields of known decoded width, set `DecodedColumnWidths`
on the worker's scanner or decoded `FilteredReadExec`. The serialized plan
does not carry these estimates. Record `read_budget_wait_time` alongside
peak process memory. An index load on a cache miss reserves its estimated
size from the same limit. Count index cache residency separately. A queued
output batch can retain a read-budget reservation until its last owner
releases it. With a finite DataFusion task pool, test both single-query
IVF search and quantized batch refinement. Compare shared and independent
loads of cold partitions, resident partitions and cached rankings. Size
the worker for at least one partition even if the pool is smaller. Record
the pool limit with request counts and peak memory. A custom cache backend
can also estimate bytes still held by readers after eviction.
Use the same worker settings for the CPU baseline in the NPU experiment.
[Session read budget](../rust/lance/src/session.rs) · [Overdraft lifetime](../rust/lance-io/src/read_budget.rs) · [Cache accounting](docs/03-index-on-disk-and-search.md#8-caching) · [NPU acceleration](npu-acceleration.md)
