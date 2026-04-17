# Lance architecture for vector workloads

These notes describe `main` at commit
`26d9cf19c5ea56c221dd5ac1dc34905ff6a00d48` (2026-12-24). The workspace
version at this revision is `17.0.0-beta.4`.
Start with the manifest to trace a vector from the Arrow column that stores it
to the index segment that answers a query. [Repository architecture map](../../ARCHITECTURE.md)

## Dataset layout

A dataset with a vector index on its default storage base can have this layout.

```text
embeddings.lance/
|-- data/<file-uuid>.lance           Base columns and sparse overlay files
|-- _versions/<version-key>.manifest Schema, fragments and index metadata
|-- _indices/<segment-uuid>/
|   |-- index.idx                    IVF model and partition sub-indices
|   `-- auxiliary.idx                Row IDs or addresses and vector data or codes
|-- _deletions/                      External deletion vectors
`-- _transactions/                   External transaction records
```

A `Dataset` handle reads one manifest version. Each fragment identifies the
data files that supply its fields. A sparse overlay can supply newer values
for selected rows and fields. A deletion vector records which rows are no
longer visible. Small deletion vectors and transaction records can also live
in the manifest. A commit publishes a new manifest that can reuse existing
files. A retained older version still describes the data visible at that
version. [Table format](../../docs/src/format/table/index.md) · [Manifest](../../rust/lance-table/src/format/manifest.rs)

## How a vector reaches a query

1. **Write a column.** An Arrow `FixedSizeList<Float32, D>` holds one
   D-dimensional vector per row. The file writer encodes batches into column
   pages. The table commit records each file and its field IDs in the fragment
   metadata. [Vector storage](01-vector-storage.md)
2. **Build a segment.** Lance checks the column type, metric and index
   type before training. The IVF builder samples training vectors or loads
   a supplied model, assigns rows to centroids and shuffles them by partition.
   A whole-dataset IVF-PQ build can also consume assignments and packed
   codes produced with the same model on the same snapshot.
   Each partition has vector storage and either a flat sub-index or an HNSW
   graph. PQ, SQ and RaBitQ encode vectors in the index while the data files
   retain the source column. [Vector indices](02-vector-indices.md)
3. **Publish the index.** Each trained physical segment has a UUID and a
   fragment coverage bitmap. Several segments can share one logical index
   name. Lance publishes their metadata in a manifest commit. A
   definition-only index records the requested configuration with empty
   coverage when a whole-table build has too few trainable vectors.
   [Distributed vector index creation](05-distributed-vector-index-creation.md)
4. **Search a snapshot.** The scanner resolves compatible segments for the
   query, ranks IVF partitions within each segment and merges candidates.
   For an ordinary full-table search it also evaluates uncovered fragments
   and rows whose indexed values have newer overlays. Refinement can fetch
   source vectors by row ID. [Index files and search](03-index-on-disk-and-search.md)

## Where the implementation lives

Python and Java delegate to the Rust `lance` crate for query planning and
index coordination. Its `lance-table-runtime` dependency opens snapshots,
reads and writes fragments, and publishes commits using the manifest and
transaction types in `lance-table`. `lance-index-core`
defines shared index contracts, and `lance-index` implements the vector
algorithms. The file readers and writers use `lance-encoding` for column
pages and `lance-io` for object-store access. [Table runtime](../../rust/lance-table-runtime/README.md) · [Crate map](../../ARCHITECTURE.md)

| Question | Source |
| --- | --- |
| Which files and rows belong to a snapshot? | [Fragment metadata](../../rust/lance-table/src/format/fragment.rs), [index metadata](../../rust/lance-table/src/format/index.rs) |
| How can a worker read fragments from a pinned manifest? | [Storage bindings](../../rust/lance-table-runtime/src/base.rs), [fragment read context and scan](../../rust/lance-table-runtime/src/fragment/read_context.rs) |
| What can a writer reclaim after a failed commit? | [Commit decisions](../../rust/lance-table-runtime/src/commit/builder.rs), [uncommitted files](../../rust/lance-table-runtime/src/commit/artifacts.rs) |
| What reads or writes a specific file format? | [Exact-version readers and writers](../../rust/lance-file/src/versions/), [encoding mechanisms](../../rust/lance-encoding/src/) |
| Where do vector algorithms and CPU distance kernels run? | [Vector indices](../../rust/lance-index/src/vector/), [distance kernels](../../rust/lance-linalg/src/distance/) |
| What publishes index segments and validates their coverage? | [Index lifecycle](../../rust/lance/src/index/lifecycle.rs), [segment provenance](../../rust/lance/src/index/provenance.rs) |
| Who decides what each search must scan? | [Vector query planner](../../rust/lance/src/dataset/scanner/vector.rs), [snapshot-local overlay visibility](../../rust/lance/src/index/visibility.rs) |
| How can a worker search assigned segments directly? | [Rust retrieval kernels](../../rust/lance/src/dataset/retrieval/mod.rs), [Python BM25 candidates](../../docs/src/guide/read_and_write.md#checked-indexed-bm25-candidates), [Python B-tree evaluation](../../docs/src/guide/read_and_write.md#assigned-scalar-index-evaluation) |
| What do version numbers mean to a reader or worker? | [Versions and compatibility](04-lance-versions.md) |
| Which operations can a caller distribute? | [Distributed operations](06-distributed-current-state.md) |
