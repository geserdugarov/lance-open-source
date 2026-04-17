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

A worker opens the intended table and version, builds over its assigned
fragments, and returns the segment metadata. That metadata includes the
UUID, keyed field IDs, source version, coverage and index details. Passing it
through to the publisher preserves the provenance Lance uses to validate the
commit. The files stay on shared storage. [Segment API](../../rust/lance/src/index/api.rs) · [Worker builder](../../rust/lance/src/index/create.rs)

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
| All IVF types | Compatible index type, metric, vector dimension, partition count and centroids. |
| PQ | Same codebook and code shape, including bit width and subvector count. L2 and cosine use IVF residuals. Dot uses raw vectors. |
| SQ | Same bit width, dimension and learned bounds. Workers that train their own bounds can differ even with shared IVF centroids. In Rust, train once with `build_sq_model` and pass the model in `SQBuildParams::model`. In Java, pass the model from `VectorTrainer.trainSqModel` to `SQBuildParams.Builder.setModel`. Python has no SQ model input. |
| RaBitQ | Same bit width and rotation model. In Python, pass the JSON string from `lance.lance.indices.build_rq_model` as `rabitq_model` to each worker. In Java, pass the shared model to `RQBuildParams.Builder.setModel`. |
| HNSW | Compatible graph parameters. The merger rebuilds a graph for each merged partition. |

The creation merger transposes row-major PQ codes and packs RQ codes into
their query layouts. Feeding those finalized PQ/RQ outputs back into the
same merger violates its input layout. A caller that needs several output
segments can merge disjoint groups of the original worker outputs.
Optimization uses a separate path that reads committed query-layout
segments. The creation merger groups partitions by estimated bytes and
bounds concurrent shard reads. For an oversized partition it packs RaBitQ
codes in 32-row blocks or spills PQ codes to local scratch for transposition.
Small FLAT or SQ partitions can share an auxiliary-file read on eligible S3
stores. The merger preserves partition and shard order. [Creation merger](../../rust/lance-index/src/vector/distributed/index_merger.rs) · [Partition writers](../../rust/lance-index/src/vector/shared/partition_writer.rs) · [Distributed optimization](../../rust/lance/src/index/optimize.rs)

## Whole-dataset IVF-PQ artifacts

A producer that already assigned and encoded the entire snapshot can pass
`precomputed_partition_artifact_uri` to a V3 `IVF_PQ` build. Rust's
`PartitionArtifactBuilder` accepts the scanned `_rowid`, a `__ivf_part_id`
and row-major packed `__pq_code` bytes for each eligible vector. Keep that
row ID with its code through the partition shuffle. On a stable-ID table,
the physical address returned by `get_row_addresses` can change after
compaction. The producer finishes the artifact before Lance reads it and
supplies the exact centroids, PQ codebook and metric used to encode it,
with retraining disabled. Lance
reads the artifact by partition and writes the queryable segment. The scratch
format is local to the Lance version. [Artifact writer](../../rust/lance/src/index/vector/partition_artifact.rs) · [Build validation](../../rust/lance/src/index/vector.rs)

Python's optional `accelerator="cuvs"` drives this whole-dataset path.
For fragment-scoped workers, `IndicesBuilder.prepare_global_ivf_pq` can
train the shared model with cuVS once. Pass the returned centroids and
codebook to each ordinary `create_index_uncommitted` call. With retraining
disabled, each worker skips both training samples and reads its assigned
vectors for partition assignment and encoding. [Python model preparation](../../python/python/lance/indices/builder.py) · [Native build stages](../../rust/lance/src/index/vector/builder/pipeline.rs)

## What a successful commit means

- Lance checks for a nonempty result set, unique UUIDs, disjoint incoming
  coverage and the requested keyed field. Coexisting vector segments must
  agree on metric, dimension, sub-index type and quantizer type.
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
  stable-row-ID table, coverage also follows rows moved by a non-deferred
  compaction or by an update that leaves the indexed field unchanged, while
  the versions since the build are retained. A retention tag protects the
  source snapshot during a long build. A concurrent change can leave
  coverage unverifiable only after the commit rebases. Lance then returns a
  retryable conflict, and the caller refreshes the dataset and rebuilds.
  Coverage already unverifiable at the commit's read version is invalid
  input.
- Commit validates the supplied segments. The caller knows the intended
  coverage, which attempt produced each output and which model artifacts a
  job selected. Compare the effective coverage in the committed version
  with the job's target. For a supported single-vector IVF index,
  `index_scan_statistics(name, include_coverage_gaps=True)` can also find
  eligible live rows missing from every covering segment. It returns a
  count, with rows requiring overlay replay accounted for separately.

The implementation and its tests cover duplicate UUIDs, conflicting field
provenance and partial replacement. [Index lifecycle](../../rust/lance/src/index/lifecycle.rs) · [Staged segment replay](../../rust/lance/src/index/provenance.rs) · [Commit tests](../../rust/lance/src/index/tests/lifecycle.rs)

## Optimization of an existing index

Lance can also plan work against already committed segments. Rust exposes
`plan_optimize_indices` and `commit_optimize_indices`. Python and Java expose
`OptimizeIndices.plan` and `OptimizeIndices.commit`. Workers execute the
plan's build tasks, then its merge tasks over the returned results. The
serialized plan includes a plan ID and read version. Pass the original
planning options to commit because they select the coverage checks.
[Rust optimizer](../../rust/lance/src/index/optimize.rs) · [Python examples](../../python/python/tests/test_optimize.py) · [Java API](../../java/src/main/java/org/lance/index/optimize/OptimizeIndices.java)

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
| Bounded build and merge | `max_rows_per_task` and `max_rows_per_segment` group fragments and segment outputs. Indivisible inputs can exceed a grouping target. Ordinary optimization can publish partial results. |
| Bounded consolidation | `max_rows_to_consolidate` selects whole existing vector segments from a suffix. Compatible models merge directly. Differing models require re-encoding under the newest selected model. Commit requires complete surviving selected coverage. |
| Minor-version upgrade | On a table that tracks index minor versions, `OptimizeOptions::upgrade(max_rows)` rebuilds segments behind the current layout from their source rows, oldest first, within a row budget per index. Python passes `max_rows_to_upgrade` and Java `maxRowsToUpgrade`. A vector segment keeps its model. No built-in type has a newer layout in this revision. [Minor versions](04-lance-versions.md) |
| UUID-selected consolidation (Rust and Python) | Pass distinct UUIDs for one named index to Rust's `OptimizeOptions::consolidate_selected` or Python's `segments_to_consolidate`. Lance re-encodes the surviving selected rows and can retrain when models differ. `max_rows_per_segment` can split one large selected segment into several outputs. In Python, pass the selection to both `OptimizeIndices.plan` and `OptimizeIndices.commit`. |
