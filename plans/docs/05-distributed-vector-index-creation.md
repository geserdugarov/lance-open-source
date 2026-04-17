# Distributed vector index creation

Lance exposes three operations for building a named vector index across
workers. Each worker builds an uncommitted segment over specified fragments.
The caller can merge a group of compatible segments, then publish the final
list in one manifest commit. The caller supplies worker placement, task
assignment and retry handling. [Source revision](00-overview.md) · [Distributed indexing guide](../../docs/src/guide/distributed_indexing.md)

## Work units and publication

| Unit | Identity and scope |
| --- | --- |
| Fragment | A set of table rows in the source snapshot. Workers receive disjoint groups of fragment IDs. |
| IVF partition | A centroid and the vectors assigned to it within one trained model. A fragment can contribute to many partitions. |
| Physical segment | One UUID under `_indices/`. It has its own partitions and fragment coverage. A worker writes this directory before publication. |
| Logical index | The name attached to one or more compatible physical segments in the manifest. Queries fan out across those segments. |

Before dispatch, check the [column, index type and metric](02-vector-indices.md#1-the-index-type-taxonomy)
with Rust's `validate_vector_index`. Python checks the same combinations
before accelerator training.

A worker opens the intended table and version, builds over its assigned
fragments, and returns the segment metadata. That metadata includes the
UUID, keyed field IDs, source version, coverage and index details. Passing it
through to the publisher preserves the provenance Lance uses to validate the
commit. The files stay on shared storage. Rust's
`index_segment_builder(...).fragments(ids).execute()` builds a segment
through `&Dataset`. It skips the index name collision check and returns an
`IndexSegment` that publication accepts. [Segment API](../../rust/lance/src/index/api.rs) · [Worker builder](../../rust/lance/src/index/create.rs)

| Stage | Rust | Python | Java |
| --- | --- | --- | --- |
| Build | `create_index_builder(...).fragments(ids).execute_uncommitted()` | `create_index_uncommitted(..., fragment_ids=ids)` | `createIndex` with `IndexOptions.Builder.withFragmentIds` |
| Merge a group | `merge_existing_index_segments` | `merge_existing_index_segments` | `mergeExistingIndexSegments` |
| Publish | `commit_existing_index_segments` | `commit_existing_index_segments` | `commitExistingIndexSegments` |

For example, the following function builds one `IVF_FLAT` segment per group
and commits both directly. It runs the two worker calls locally. The input
dataset has at least two fragments and 16 valid float vectors in
`vector` for the training sample. [Python dataset API](../../python/python/lance/dataset.py) · [Multi-fragment examples](../../python/python/tests/test_vector_index.py)

```python
import lance
from lance.indices import IndicesBuilder


def build_index(uri):
    source = lance.dataset(uri)
    fragment_ids = list(source.fragment_ids())
    model = IndicesBuilder(source, "vector").train_ivf(
        num_partitions=2, distance_type="l2", sample_rate=8, max_iters=2
    )
    segments = []
    for group in (fragment_ids[::2], fragment_ids[1::2]):
        worker = lance.dataset(uri, version=source.version)
        segment = worker.create_index_uncommitted(
            "vector", "IVF_FLAT", name="vector_idx", fragment_ids=group,
            num_partitions=2, ivf_centroids=model.centroids,
        )
        segments.append(segment)
    return source.commit_existing_index_segments("vector_idx", "vector", segments)
```

## Model scope and physical merge

Independently trained segments can share a logical name. Each segment ranks
partitions with its own centroids and scores candidates with its own
quantizer. A physical merge produces **one** partition numbering and model
for all input rows. Codes from every input must have the same meaning under
that model. [Creation merger](../../rust/lance-index/src/vector/distributed/index_merger.rs) · [IVF-PQ model preparation](../../python/python/lance/indices/builder.py)

| Storage or sub-index | Requirements for physical merge |
| --- | --- |
| All IVF types | Same identity column (`_rowid` or `_rowaddr`) and compatible index type, metric, vector dimension, partition count and centroids. |
| PQ | Same codebook and code shape, including bit width and subvector count. L2 and cosine use IVF residuals. Dot uses raw vectors. |
| SQ | Same bit width, dimension and learned bounds. Workers that train their own bounds can differ even with shared IVF centroids. In Rust, train once with `build_sq_model` and pass the model in `SQBuildParams::model`. In Java, pass the model from `VectorTrainer.trainSqModel` to `SQBuildParams.Builder.setModel`. Python has no SQ model input. |
| RaBitQ | Same bit width and rotation model. In Python, pass the JSON string from `lance.lance.indices.build_rq_model` as `rabitq_model` to each worker. In Java, pass the shared model to `RQBuildParams.Builder.setModel`. |
| HNSW | Compatible graph parameters. The merger rebuilds a graph for each merged partition. |

The creation merger transposes row-major PQ codes and packs RQ codes into
their query layouts. Each shard records its layout, and the merger restores
row-major codes before it applies the layout once. A merged output can
therefore enter a later merge, so groups can merge as a tree. Merge disjoint
groups. Optimization reads committed segments through a separate path. [Layout restoration](../../rust/lance-index/src/vector/distributed/layout.rs)

Even **one** row-major `IVF_RQ` shard on the dataset's own base needs
packing. Pass it to `merge_existing_index_segments` and publish the returned
segment. Lance gives it a new UUID and records coverage for the merge
snapshot. On tables with stable row IDs or a fragment reuse
index, the distributed merger preserves the shard's identity column.
Otherwise the remapper packs it. Other single-input merges return the
input unchanged. [Single-shard packing](../../rust/lance/src/index/vector/ivf.rs) · [Coverage tests](../../rust/lance/src/index/provenance/tests.rs)

The creation merger groups partitions by estimated bytes and
bounds concurrent shard reads. For an oversized partition it packs RaBitQ
codes in 32-row blocks or spills PQ codes to local scratch for transposition.
Small FLAT or SQ partitions can share an auxiliary-file read on eligible S3
stores. Large multi-page partitions can be read in bounded row ranges.
The merger preserves partition and shard order. [Creation merger](../../rust/lance-index/src/vector/distributed/index_merger.rs) · [Partition writers](../../rust/lance-index/src/vector/shared/partition_writer.rs) · [Distributed optimization](../../rust/lance/src/index/optimize.rs)

## Whole-dataset IVF-PQ artifacts

Rust, Python and Java expose `PartitionArtifactBuilder` for a whole-dataset
V3 `IVF_PQ` build. An external encoder streams one entry per eligible vector
from the pinned snapshot. Skip deleted rows, null vectors and non-finite
vectors. Repeat the scanned `_rowid` for each eligible child of a multivector
row. Keep that ID with its code through the shuffle. A physical address
obtained from `get_row_addresses` can change after compaction.

| Arrow column | Value |
| --- | --- |
| `_rowid` | `UInt64` from the source scan |
| `__ivf_part_id` | `UInt32` in `[0, num_partitions)` |
| `__pq_code` | Non-null `FixedSizeList<UInt8, pq_code_width>` in row-major order. PQ4 packs the even subvector in the low nibble and the next one in the high nibble. |

Use a fresh scratch root per attempt. Python's `lance.indices.PartitionArtifactBuilder`
takes Arrow batches through `append_batch`. Java's `appendBatch` takes a
`VectorSchemaRoot`. Call `finish("metadata.json")` to publish the artifact
manifest. Pass the **root URI** to Python's `precomputed_partition_artifact_uri`
or Java's `IvfBuildParams.Builder.setPrecomputedPartitionArtifactUri`.
Use the same Lance build, snapshot, column, metric, centroids and PQ codebook
with retraining disabled. Lance reads the artifact by partition and writes
the queryable segment. Rust's `with_bucket_buffer_rows` and Python's
`bucket_buffer_rows` set how many rows the writer stages per bucket, 32,768
by default. A larger buffer leaves fewer, larger ranges for that read and
costs staging memory. The caller owns scratch cleanup after finalization
or abandonment. Closing an unfinished writer can leave bucket files behind.
[Binding examples](../../docs/src/guide/indexing.md#build-ivf_pq-from-precomputed-partition-artifacts) · [Artifact writer](../../rust/lance/src/index/vector/partition_artifact.rs) · [Build validation](../../rust/lance/src/index/vector.rs)

Python's optional `accelerator="cuvs"` drives this whole-dataset path.
For fragment-scoped workers, `IndicesBuilder.prepare_global_ivf_pq` can
train the shared model with cuVS once. Pass the returned centroids and
codebook to each ordinary `create_index_uncommitted` call. With retraining
disabled, each worker skips both training samples and reads its assigned
vectors for partition assignment and encoding. [Python model preparation](../../python/python/lance/indices/builder.py) · [Native build stages](../../rust/lance/src/index/vector/builder/pipeline.rs)

## What a successful commit means

- Lance checks for a nonempty result set, unique UUIDs, disjoint incoming
  coverage and the requested keyed field. Coexisting vector segments must
  agree on metric, dimension, sub-index type, quantizer type and whether
  they store row IDs or physical addresses. Lance checks staged and retained
  segments using bounded metadata reads where possible. If a full open is
  necessary, validation opens one segment at a time. [Compatibility checks](../../rust/lance/src/index/vector/ivf/compatibility.rs) · [Vector index versioning](../../docs/src/format/index/vector/index.md#versioning)
- Under an existing name, Lance retains disjoint segments. Replacing a
  segment covering live fragments 2 and 3 with one covering only fragment 2
  would lose coverage and is rejected. Tagged fragment-reuse history can make
  several segments jointly cover a rewritten fragment. For partial replacement
  Lance checks the coverage that readers would derive from the retained and
  incoming segments together. A listing can include destinations reached
  through fragment reuse. Republish the returned segment metadata so Lance
  can verify its source coverage against the publication snapshot. Trimming
  a mapping can remove those destinations from effective coverage. Lance
  pins decisions that depend on derived coverage to the version it checked.
  If a concurrent commit wins and the conflict rules allow a retry,
  `CommitBuilder::execute_with_decision` recomputes that decision on the
  newer snapshot within the retry budget. [Commit decisions](../../rust/lance-table-runtime/src/commit/builder.rs)
- Commit checks each segment against its build version. Retired fragments
  or changed indexed-field files can reduce effective coverage. With tagged
  fragment-reuse history, replay requires the build snapshot. Without that
  history, a missing build version can clear coverage and leave rows on the
  flat search path. Under an untagged fragment reuse index, a staged
  segment keeps the fragments a deferred compaction retired when its
  coverage record proves the finalized files complete and fresh. On a
  stable-row-ID table, segments storing `_rowid` can also follow rows moved
  by a non-deferred compaction or by an update that leaves the indexed field
  unchanged, provided the intervening versions are retained. Segments storing
  `_rowaddr` need remapping or a rebuild to cover moved rows.
  A retention tag protects the source snapshot during a long build.
  If a rebase makes previously valid coverage unverifiable, Lance returns
  a retryable conflict. Refresh the dataset and rebuild. Coverage already
  unverifiable at the commit's read version is invalid input. If cleanup
  removed a version between the read version and the latest one, the commit
  compares those two versions instead. A change to the index's segments or
  to an indexed field is then a retryable conflict. When a
  deferred rewrite wins the race, the rebase also checks whether a segment
  covers just part of a rewrite group or stores stable IDs that the fragment
  reuse index cannot translate. [Create-index conflict checks](../../rust/lance-table-runtime/src/commit/conflict_resolver/check/create_index.rs)
- Commit validates the supplied segments. The caller knows the intended
  coverage, which attempt produced each output and which model artifacts a
  job selected. Compare the effective coverage in the committed version
  with the job's target. For a supported single-vector IVF index,
  `index_scan_statistics(name, include_coverage_gaps=True)` can also find
  eligible live rows missing from every segment **within covered fragments**.
  Check `coverage.uncovered_fragment_ids` separately. The missing-row count
  can be zero with no covered fragments and is absent when Lance cannot
  verify membership. Overlay replay has a separate count.

The implementation and its tests cover duplicate UUIDs, conflicting field
provenance and partial replacement. [Index lifecycle](../../rust/lance/src/index/lifecycle.rs) · [Staged segment replay](../../rust/lance/src/index/provenance.rs) · [Commit tests](../../rust/lance/src/index/tests/lifecycle.rs)

## Merging the segments of a committed index

Rust and Python can also fan out the merge of a published vector index.
`plan_index_segment_merge(name, segments_per_task, max_segments_to_merge)`
groups its segments, newest first under the cap, into tasks of at least two.
The plan pins the read version, the source UUIDs with their locations and
coverage, and a fingerprint of the model. Each worker passes the plan and a
task ID to `execute_index_merge_task`, which reopens the pinned version,
checks the sources again and writes one merged segment. A retry writes its
own output under a new attempt ID. Python's plan and result objects pickle.
[Merge contracts](../../rust/lance/src/index/segment_merge.rs) · [Planning and commit](../../rust/lance/src/index/merge.rs) · [Guide](../../docs/src/guide/distributed_indexing.md#distributed-segment-merge)

`commit_index_merge_results` does not trust a worker's report. It compares
the reported files with the store, opens the segment, and requires its model
and its row IDs and payloads per partition to match the claimed sources.
Among several attempts of one task it keeps the lowest attempt ID. It then
copies the checked files under a UUID of its own and replaces exactly the
planned sources, so the published UUID differs from the worker's. Results
for the remaining tasks can arrive in a later call. An append that adds a
delta segment in between does not fail the round. A change to a source does,
and the caller plans again. Lance leaves losing outputs for cleanup.

Outputs can be merged again, so a second round reduces them to one segment
on a single worker. Planning rejects other index types and segments without
recorded coverage. A merge rejects sources in another object store. Under a
fragment reuse index it also rejects segments that store row addresses, and
sources whose coverage depends on tagged reuse history. Java has no binding
for these calls.

## Optimization of an existing index

Lance can also plan work against already committed segments. Rust exposes
`plan_optimize_indices` and `commit_optimize_indices`. Python and Java expose
`OptimizeIndices.plan` and `OptimizeIndices.commit`. Workers execute the
plan's build tasks, then its merge tasks over the returned results. The
serialized plan includes a plan ID and read version. Pass the original
planning options to commit because they select the coverage checks. When
a concurrent commit forces a replay, Lance walks the versions since each
output segment's build to check its coverage, reading up to eight ahead.
A remapped segment is proven by the remap's read snapshot and skips the
walk, as a fresh build does.
[Rust optimizer](../../rust/lance/src/index/optimize.rs) · [Replay checks](../../rust/lance/src/index/provenance.rs) · [Python examples](../../python/python/tests/test_optimize.py) · [Java API](../../java/src/main/java/org/lance/index/optimize/OptimizeIndices.java)

Optimization and consolidation planning use compact segment descriptors
and compare models without keeping every segment open. Append and merge
planning budget model buffers separately from concurrent header reads.
During incremental splits and joins, partition scans can overlap within
the lowest I/O parallelism of the participating stores. Scans run serially
under memory constraints or when any source needs a full partition read
to obtain row IDs. [Model comparisons](../../rust/lance/src/index/vector/ivf/descriptor.rs) · [Planning memory](../../rust/lance/src/index/vector/ivf/retention.rs) · [Incremental updates](../../rust/lance/src/index/vector/builder/ivf_update.rs)

A shallow clone can consolidate inherited and locally built vector
segments together. Lance resolves each input through its `base_id` and
writes the new segment to the clone, leaving the source files intact.
The inputs still need matching on-disk versions and must pass the
fragment-reuse checks. [Consolidation planner](../../rust/lance/src/index/optimize/consolidate.rs) · [Shallow clone tests](../../rust/lance/src/index/optimize/consolidate/tests.rs)

Under a cgroup memory limit below 2 GiB, an IVF split bounds the vector
scan and k-means sample and shares a process-wide budget for the reshuffle.
These limits apply inside the worker. The coordinator still controls how
many worker processes share the host. [Split and reshuffle](../../rust/lance/src/index/vector/builder/ivf_update.rs) · [Vector build pipeline](../../rust/lance/src/index/vector/builder/pipeline.rs)

During optimization, compatible IVF_HNSW_FLAT/PQ/SQ partitions can reuse
existing graph topology during splits, joins or merges. Retraining and
IVF_HNSW_RQ use a fresh graph. The creation merger described above also
builds a fresh graph. [Vector builder](../../rust/lance/src/index/vector/builder.rs)

| Mode | Work and coverage |
| --- | --- |
| Append | Build a delta over unindexed fragments with the last segment's model. With `num_indices_to_merge=0` and `enable_partition_rebalancing=True`, a split or join can also merge the consecutive newest segments sharing that model. Older segments with different models stay independent. [Optimization options](../../rust/lance-index/src/optimize.rs) |
| Size-ratio merge | `segment_size_ratio`, for example 1.5, keeps the oldest segments while each covers more than that many times the rows of all newer ones together, new rows included, and merges the rest. Only the newest segments sharing one model are candidates. Python's `optimize_indices` takes the same name and Java's builder `segmentSizeRatio`. It cannot be combined with `num_indices_to_merge`, `retrain`, a consolidation or an upgrade. |
| Bounded build and merge | `max_rows_per_task` and `max_rows_per_segment` group fragments and segment outputs. Indivisible inputs can exceed a grouping target. Ordinary optimization can publish partial results. |
| Bounded consolidation | `max_rows_to_consolidate` selects whole existing vector segments from a suffix. Compatible models merge directly. Differing models require re-encoding under the newest selected model. Commit requires complete surviving selected coverage. |
| Minor-version upgrade | On a table that tracks index minor versions, `OptimizeOptions::upgrade(max_rows)` rebuilds segments behind the current layout from their source rows, oldest first, within a row budget per index. Python passes `max_rows_to_upgrade` and Java `maxRowsToUpgrade`. A vector segment keeps its model. No built-in type has a newer layout in this revision. [Minor versions](04-lance-versions.md) |
| UUID-selected consolidation (Rust and Python) | Pass distinct UUIDs for one named index to Rust's `OptimizeOptions::consolidate_selected` or Python's `segments_to_consolidate`. Lance re-encodes the surviving selected rows and can retrain when models differ. `max_rows_per_segment` can split one large selected segment into several outputs. In Python, pass the selection to both `OptimizeIndices.plan` and `OptimizeIndices.commit`. |
