# Lance — Vector Index On-Disk Format & Query Execution

These notes describe `main` at `83db9d0c2cebf740b1fe04a322d1571a51c383f3` (2026-12-28), workspace `17.0.0-beta.5`.

**Scope.** What a committed vector index looks like on disk, how it is
referenced from the manifest, and the exact sequence of calls that happens
when a user runs `scanner.nearest(...)`.

**Audience.** Contributors debugging index loading, query latency, recall,
prefilter behavior, or index lifecycle (rebuilds, compaction, deltas).

---

## 1. The link from manifest to physical index files

A builder writes the payload to `_indices/<segment-uuid>/` before commit.
Publication adds an `IndexMetadata` entry to the manifest for each trained
physical segment. A logical index is identified by `name` and can contain
many segments with disjoint coverage.

```
  _versions/<version-key>.manifest       <- the committed manifest
  ┌─────────────────────────────────┐
  │ schema                          │
  │ fragments: [...]                │
  │ indices:                        │
  │   ┌──────────────────────────┐  │        _indices/abc-def-…/
  │   │ IndexMetadata {          │  │        ┌─────────────────────────┐
  │   │   uuid: abc-def-…        │──┼───▶    │  <part 0 storage>       │
  │   │   name: "emb_idx"        │  │        │  <part 1 storage>       │
  │   │   fields: [2]            │  │        │  ...                    │
  │   │   fragment_bitmap: 0..8  │  │        │  <IVF + quantizer meta> │
  │   │   dataset_version: 17    │  │        └─────────────────────────┘
  │   │   index_details: Any{…}  │  │
  │   │   files: [IndexFile{..}] │  │
  │   │ }                        │  │
  │   └──────────────────────────┘  │
  │ index_section: <file offset>    │
  └─────────────────────────────────┘
```

The diagram shows one physical segment. Additional entries with
`name = "emb_idx"` point to sibling UUID directories. Workers can initially
build them over disjoint fragments. After a compaction combines those
fragments, several siblings can contribute rows to the same live fragment.

`IndexMetadata` — `rust/lance-table/src/format/index.rs`:

```rust
pub struct IndexMetadata {
    pub uuid: Uuid,                               // unique forever; never re-used
    pub fields: Vec<i32>,                         // keys, or keys + carried suffix
    pub covering_fields: Vec<i32>,                // suffix or independent carried fields
    pub name: String,                             // human-readable
    pub dataset_version: u64,                     // version this index was built over
    pub fragment_bitmap: Option<RoaringBitmap>,   // fragments covered
    pub index_details: Option<Arc<prost_types::Any>>,  // type-specific proto
    pub index_version: i32,                       // format version of the index itself
    pub created_at: Option<DateTime<Utc>>,        // when the index was built (None for older indices)
    pub base_id: Option<u32>,                     // optional key into Manifest::base_paths
                                                  // (used when index files live outside the dataset root)
    pub files: Option<Vec<IndexFile>>,            // files stored by this segment + sizes
    pub clustering_id: Option<u32>,               // manifest clustering definition, if set
    pub metadata: HashMap<String, String>,        // provider-owned segment metadata
    pub local_fragment_aliases: BTreeMap<u32, u32>, // stored fragment ID → committed ID; empty if equal
    pub minor_version: u32,                       // layout minor version within index_version; 0 if unrecorded
}
```

`covering_fields` describes extra payload dependencies of a covering index;
it is empty for the vector segments discussed here. Use `keyed_fields()` and
`dependency_fields()` to interpret the metadata. A proper trailing subset of
`fields` denotes the suffix layout; an independent declaration keeps every
`fields` entry as a key and may also carry a key's value. The manifest's
`FLAG_INDEPENDENT_COVERING_FIELDS` selects the persisted layout for the whole
index section; transaction files retain the suffix representation.

On the wire, `IndexMetadata.index_feature_flags` declares extra capabilities
needed for that segment. This revision writes zero and rejects a nonzero
word during conversion to the Rust struct above. The manifest also carries
reader and writer flags when it retains such a segment. [Index feature flags](../../docs/src/format/index/index.md#index-feature-flags)

`minor_version` serves maintenance and readers ignore it. A writer records
it only on a table that opted in. [Segment minor versions](04-lance-versions.md)

`local_fragment_aliases` lets a segment built before its fragments received
their committed IDs keep its files. A reader translates each stored ID once,
before fragment-reuse translation, and a rewrite of the files clears the
map. Scalar indices that remap row IDs in batches support it. The IVF
segment merge rejects an aliased segment. [Alias flag](../../rust/lance-table/src/feature_flags.rs)

`IndexFile` includes an optional `file_metadata_size_bytes` hint. A reader can
use it to locate the footer and variable-size metadata together. Large
tail ranges can be fetched in parallel chunks. The footer supplies the
authoritative offsets. Scalar and full-text index writers record the hint
as vector builds do. Changes to an existing
segment preserve its clustering ID and arbitrary metadata, including unknown
keys. A newly built segment carries only the metadata its creator assigns.

Two key invariants:

1. **Name vs UUID.** The name identifies the logical index; each UUID identifies
   one immutable physical segment and its `_indices/<uuid>/` directory. Adding,
   merging, or rebuilding payloads creates new UUIDs. Old directories remain
   reachable from older manifests until garbage collection.

2. **Coverage is the union of effective segment coverage.** In the simple
   append-only case this is the union of `fragment_bitmap` values. Deferred
   compaction can leave historical fragment IDs in metadata; the fragment
   reuse index (FRI) translates them before the planner decides coverage.
   An ordinary full-table query flat-scans fragments outside the effective union.

A definition-only index is the exception to the trained-payload layout: it
stores the requested configuration without index files or indexed coverage.
Whole-table builds can use this when too few valid vectors exist to train.
An ordinary query searches flat until optimization trains the index,
including when quantized refinement is requested for a type that supports
it once trained. A query pinned only to a definition-only segment resolves
the metric from the manifest and returns no indexed candidates, including
for a batch of queries.
Explicitly requested fragments still qualify for the ordinary flat fallback
when it is enabled. [Vector planner](../../rust/lance/src/dataset/scanner/vector.rs)

Directory-resolution helpers:

- `Dataset::indices_dir()` → `<dataset_root>/_indices/`
- `Dataset::indice_files_dir(idx)` → the indices **base** directory for that index
  (typically `<dataset_root>/_indices/`, but redirected via `IndexMetadata::base_id`
  when the index lives outside the dataset root). Callers append `<index.uuid>/`
  themselves to reach the segment files. The dataset delegates base-path
  resolution to the table runtime. [Storage base resolution](../../rust/lance-table-runtime/src/base.rs)

---

## 2. Physical layout of an IVF_PQ (or IVF_HNSW_PQ) index

The files inside each vector segment use the Lance container (the filenames
end in `.idx`) with schema-metadata keys that tell readers how to interpret
their contents.

```
   _indices/<segment-uuid>/
   ├── index.idx
   │    ├─ IVF centroids and partition/sub-index batches
   │    ├─ HNSW graph data for HNSW variants
   │    └─ metadata such as `lance:ivf` and `lance:hnsw`
   └── auxiliary.idx
        ├─ explicit row IDs, partitioned with quantized codes/raw vectors
        ├─ per-partition quantizer metadata (`storage_metadata`)
        └─ quantizer buffers, including PQ codebooks where applicable

   Both files use the Lance container: pages, global buffers, column
   metadata, offset tables, and footer.
```

Ordinary current builders write quantizer metadata through `storage_metadata`.
The creation merger also writes the quantizer-specific keys `lance:pq`,
`lance:sq`, and `lance:rabit`, and the legacy read path expects them; these
are not universal keys emitted by every current build.

For HNSW variants, `index.idx` also carries per-partition graph batches with
the adjacency lists, layers, and entry points. The generic trait that lets IVF
and its sub-indices share this framework is
`IvfSubIndex` in `rust/lance-index/src/vector/v3/subindex.rs`.

Relevant storage modules:

| Subsystem | Path |
|---|---|
| IVF model serialization | `rust/lance-index/src/vector/ivf/storage.rs` |
| PQ storage (codebook + metadata) | `rust/lance-index/src/vector/pq/storage.rs` |
| SQ storage | `rust/lance-index/src/vector/sq/storage.rs` *(parallel)* |
| HNSW storage | `rust/lance-index/src/vector/hnsw/` |
| Shared sub-index trait | `rust/lance-index/src/vector/v3/subindex.rs` |
| Shuffler (partitions rows during build) | `rust/lance-index/src/vector/v3/shuffler.rs` |

Row-id mapping. Index codes are laid out contiguously **per partition** in
the order they were shuffled; each partition carries its own row-id column
so that results can be mapped back to global dataset row IDs. The column is
`_rowid` below `index_version` 4. From version 4 it is `_rowaddr` and holds
physical row addresses, which search translates back to row IDs. A fresh
build writes version 4 only on a table with stable row IDs that sets the
experimental `lance.vector_index.row_addr_domain` config key, and the
segments of one index must share a domain. [Identity column](../../rust/lance-index/src/vector/storage.rs) · [Domain selection](../../rust/lance/src/index/vector.rs)

For `IVF_PQ`, `IVF_RQ`, `IVF_SQ` and `IVF_FLAT`, the builder can flush the
auxiliary column pages together at each nonempty partition boundary. By
default it does this when the partition count times the number of storage
columns is at most 65,536. HNSW variants are excluded. On an eligible 2.1+
file, a partition's row range can use one range request when one projected
column holds it in a single page and the others in contiguous pages. A wide
vector column can flush several pages for one partition. The span must fit
the reader's chunk size, 8 MiB by default and 16 MiB at most, and contain
at most 64 KiB of gaps. Other reads use the normal scheduler.
The optimization changes page placement within the same file format.
[Partition writer](../../rust/lance/src/index/vector/builder.rs) · [Single-range reader](../../rust/lance-file/src/reader/single_get.rs)

The index's algorithm/layout version is separate from the Lance container
version. `dataset_format_version` in `rust/lance/src/dataset/index.rs` selects
an exact container format from the dataset's persisted storage policy (with
an explicit V2.0 choice for legacy datasets). A physical merge inherits the
first input auxiliary file's exact format; upgrading the library does not rewrite
existing index files or force every index file to 2.2.

---

## 3. The query execution pipeline

User calls (Python):

```python
results = ds.scanner(
    nearest={
        "column": "embedding",
        "q": q,
        "k": 10,
        "nprobes": 20,
        "refine_factor": 10,
    },
    filter="category = 'cats'",
    prefilter=True,
    limit=10,
).to_table()
```

Single-query, same-column Rust pipeline (execution nodes are in `io/exec/knn.rs` and `io/exec/knn/flat.rs`):

```text
Scanner::nearest(col, q, k) -> Query
`-- Scanner::vector_search: resolve index and effective segment coverage
    |
    |-- No usable index: FLAT PATH by default
    |   `-- Scan -> KNNVectorDistance -> exact top-k (fast_search returns no rows)
    |
    `-- Usable index: ANN PATH
        |-- ANNIvfPartitionExec: rank each segment's IVF partitions
        |-- ANNIvfSubIndexExec: search selected partitions (flat or HNSW)
        |-- Merge segment candidates by distance
        |-- Optional exact refinement, when refine_factor is set:
        |   `-- take(candidate row IDs) -> raw vectors -> exact top-k
        `-- knn_combined, unless fast_search omits fallback:
            |-- ANN branch results (already refined if requested)
            |-- Flat KNN over uncovered fragments and stale overlay rows
            `-- Union -> final top-k, using the scoring rules in section 6

Both paths -> postfilter when prefilter=false -> projected RecordBatch stream
              (prefilter=true applies the predicate before search)
```

The ANN branch fans out across every compatible physical segment, merges
their candidates, optionally refines them, and then merges the flat path for
uncovered fragments and stale rows. By default that merge scores candidates
on their source vectors. For a single query with explicit exact refinement,
both inputs already carry exact distances and Lance merges those scores.
Coverage and ownership masks determine which rows each branch searches.
Python's `ordered_results=False` permits unordered delivery while preserving
the top-k membership and each row's score. [Scanner options](../../python/python/lance/dataset.py)

For large `k`, flat partition search and quantized reranking size their
initial heaps by the available input rows. Shared IVF scoring can grow its
heap as candidates arrive. [Flat partition search](../../rust/lance-index/src/vector/flat/index.rs) · [IVF scoring](../../rust/lance/src/index/vector/ivf/v2/partition_search.rs) · [Quantized reranking](../../rust/lance/src/io/exec/knn.rs)

When an ordinary nearest query requests an index and the column has none,
the planner warns if it estimates the flat scan will cover more than 1 GiB
of vectors. It computes the estimate from the selected fragments' manifest
row counts, vector dimension and element width before filtering.
[Vector planner](../../rust/lance/src/dataset/scanner/vector.rs)

Rust cursor pagination (`Scanner::paginate`, run through
`try_into_stream_with_metadata`) does not build this plan for a nearest
query. A single query with L2, cosine or Dot over IVF_FLAT/PQ/SQ/RQ segments
or an unindexed column uses the `VectorFrontier` executor, which walks the
partitions of all segments in centroid-distance order and resumes from a
token bound to the snapshot and the query. It rejects HNSW segments, batch
queries, `fast_search`, quantized or cross-column refinement, and a
postfilter. [Vector pagination](../../rust/lance/src/dataset/scanner/pagination_vector.rs)

---

## 4. The ANN path in detail

For L2 `IVF_PQ`, each probed partition uses the query residual relative to
its own centroid. The sketch uses PQ8. PQ4 uses 16-entry tables and packed
codes.

```
  q = query vector (f32, D-dim)
  IvfModel.centroids : [k × D] f32

  1. Compute squared L2(q, c_i) for centroids i in [0, k)
  2. Sort ascending → pick the `nprobes` nearest centroid IDs
  3. For each selected partition p:
       a. Load PQ codes from the segment (cached if hot):
             codes_p : [len_p × M] uint8
       b. Form query residual r = q - centroid[p] and build its lookup tables:
             tbl : [M × 256] f32
             tbl[m][c] = squared L2(r[sub_m], codebook[m][c])
       c. For each code row v in codes_p:
             approx_dist = Σ_m tbl[m][ v[m] ]
          (tight SIMD loop in dist_table)
       d. Maintain a bounded top-k heap across all probed partitions.
  4. Output the segment's top-k (row_id, approx_dist); merge segment outputs.
```

For `IVF_HNSW_PQ` step 3(c) is replaced by an HNSW graph walk where each
distance computation inside the graph uses the same PQ lookup table.
For `IVF_HNSW_RQ`, `rq_graph_scoring` selects full-code scoring at each
visited node (the default) or a sign-bit walk followed by a full-code rerank.
The ANN execution protobuf carries the choice to a worker. [Query definition](../../protos/ann.proto)

### Fixed and automatic probing

The sketch above uses explicit `nprobes`. When explicit effort or probe bounds
do not override it, it sets both `Query.minimum_nprobes` and `maximum_nprobes`
to the same value. Without those controls,
the scanner starts with a minimum of 1 and no explicit maximum; centroid
distances select an initial budget, and late search can probe more partitions
when filtering leaves too few results.

Auto uses calibrated L2, cosine and Dot profiles through `k = 100000`,
then extrapolates. For `k <= 10000`, a prefilter that admits a fraction
`p` of a segment can raise the initial budget to the one for
`min(k / p, 100000)`. For example, at 1% selectivity, `k = 10` uses the
profile for 1,000 neighbors. The first reads can overlap filter evaluation.
Extra probes follow when the count is available, before late search.
This adjustment requires a countable segment mask and skips a filter
known to allow at most `k` rows globally. A multivector segment has one
entry per vector, so its row count comes from the manifest's physical rows
for the covered fragments. Without those counts the budget stays as it is.
Larger requests use a separate estimate that also accounts for selectivity. An explicit maximum caps the
budget. Hamming uses the legacy heuristic and fixed probes bypass Auto.
[Adaptive probing](../../rust/lance/src/io/exec/knn/adaptive_probe.rs)

A Rust coordinator can call `compute_auto_probe_nprobes` on ranked
centroid distances without opening an index. Supply an
`AutoProbePrefilterContext` for each filtered segment even at small
`k`. It distinguishes the segment's indexed row count, the global mask
and the rows allowed within that segment. [Retrieval APIs](../../rust/lance/src/dataset/retrieval/mod.rs)

`LANCE_AUTO_PROBE_MARGIN`, `LANCE_AUTO_MIN_INITIAL_NPROBES`, and
`LANCE_AUTO_MAX_INITIAL_NPROBES` override the calibration and bypass the
small-`k` adjustment. The initial cap still permits late search.

`search_effort` is a finite value in `[0, 1]`: 0 starts at the caller minimum
(at least one available partition), 0.5 preserves Auto, and 1 starts at all
available partitions subject to `maximum_nprobes`. Below 0.5, metric- and
`k`-dependent calibration anchors at 0.1 and 0.25 target 80% and 90% mean
**routing** recall, with interpolation between anchors. Above Auto, the budget
grows geometrically toward all available partitions. These empirical targets
exclude quantization/filtering losses and are not end-to-end ANN guarantees;
the calibration artifacts live in `benchmarks/auto-ivf-effort/`.
The caller minimum takes precedence
over the profile cap; the caller maximum and available partitions bound the
result. Later expansion for too few candidates is unchanged.

Python accepts it in the `nearest` dictionary or `ScannerBuilder.nearest`;
Rust exposes `Scanner::search_effort`. Explicit effort overrides `nprobes`,
including an explicit 0.5. Omitting effort preserves an explicit `nprobes`.
It does not change `ef`, `approx_mode`, or refinement.

The probe count and the number of partitions searched concurrently are separate
controls. An explicit `target_partitions` caps IVF search concurrency. A
Lance-created session with the target unset can use a `LANCE_CPU_THREADS`
value above the detected core count to overlap partition reads. An external
DataFusion session uses its configured target. [IVF search execution](../../rust/lance/src/io/exec/knn.rs)

For eligible flat IVF_FLAT/PQ/SQ searches, a Rust session can enable the
WaRP request planner with `Session::with_ivf_request_planner`. It groups
byte ranges for uncached partitions into object-store reads and holds those
partitions in memory before scoring. The default loads partitions separately.
Both paths score the selected probes. [Session configuration](../../rust/lance/src/session.rs) · [Partition reads](../../rust/lance/src/index/vector/ivf/v2/request_planning.rs)

With a finite or unknown DataFusion task pool limit, single-query IVF
search and batches with quantized refinement reserve partition memory
before loading and hold it through scoring. Resident partitions cost
zero. If the pool refuses a reservation, the search waits for its running
partitions to finish. An idle search can always start one partition, even
if it exceeds the limit. Unknown sizes force serial preparation. Under
these limits single-query search uses the built-in preparation path,
bypassing the WaRP request planner. A custom RaBitQ scan strategy runs only
when its `RabitScan::prepares_admitted_probes` returns `true`. It then
takes probes from `RabitScanContext::admit_probes`, which admits them in
order with the same reservations.
[Partition admission](../../rust/lance/src/index/vector/ivf/search_memory.rs) · [Scan strategy](../../rust/lance/src/index/vector/ivf/v2/rabit_scan.rs)

A session read memory limit also covers index data loaded at query time.
A load reserves its estimated size unless the entry is already in RAM. The
query keeps the reservation while it uses data the cache does not hold in
RAM, unless the task pool already charges that partition. [Read memory limit](../../rust/lance/src/session.rs)

### Batch queries

For fixed-size vector columns, Python accepts a 2-D query array in `q` and
returns up to `k` rows per query, tagged with an Int32 `query_index` column.
A scanner `limit` or `offset` applies to the combined output.
Eligible queries use `ANNIvfBatchExec`: rank partitions for each query,
group queries that need the same partition, load/search that partition once
for the group, and merge candidates separately for each query.

The shared path requires flat sub-indices (IVF_FLAT/PQ/SQ/RQ), positive
`minimum_nprobes`, no external row-address mask, and no newer overlay rows
to reconcile. Fixed probes support exact `refine_factor`.
With `quantized_refine_factor`, IVF_RQ and IVF_SQ batches can share partition
loads and exact-refinement reads in bounded chunks. This needs fixed
probes, default query parallelism, full coverage, and no explicit fragment
or segment selection. Both shared and independent quantized searches check
for cached results before reserving partition memory. The loader pins
resident entries so eviction cannot trigger an uncharged reload.
Independent queries can each reserve memory for the same cold partition.
A separate 32 MiB target limits concurrent
partition storage and scoring scratch. [Batch quantized refinement](../../rust/lance/src/io/exec/knn/batch_quantized.rs)

Adaptive probes share scans for IVF_FLAT/PQ/SQ with exact refinement omitted
or set to one, except that refined adaptive PQ and SQ queries with an upper
distance bound run individually. Adaptive RQ, exact overfetch above one
with adaptive probes, and explicitly parallel adaptive probing fall back
to per-query execution.
The batch executor applies the same initial
budget and sequential late-search cutoff; across segments it consumes results
round-robin rather than completion order. Selecting
segments without a fragment restriction means searching just those segments,
and `fast_search` permits indexed-only search. Otherwise a batch scans the
fragments its segments do not cover once for all queries and merges exact
distances per query. This holds for the flat and HNSW sub-indices, with
exact refinement and with an explicit fragment or segment selection. The
indexed side of such a batch shares partition scans only with `nprobes`
fixed at one and no `quantized_refine_factor`, for IVF_FLAT and, unless
query parallelism exceeds one, IVF_PQ and IVF_SQ. Otherwise each query runs
its own ANN plan with its probe order and stopping rule. An IVF_FLAT Hamming
batch whose minimum probes cover every partition shares scans regardless of
these probe conditions, unless it has a postfilter. A fully covered
batch of an unsupported shape uses the per-query path, preserving HNSW and
overlay fallback behavior. Shared
scans apply segment ownership before top-k and can score chunks in parallel
across queries. For resident native IVF_RQ, the direct batch path scores
query chunks against shared partition data. [Direct RaBitQ search](../../rust/lance/src/index/vector/ivf/v2/rabit_direct.rs)

Multivector columns use a separate WARP/XTR plan. WARP is selected when
all chosen segments support token scoring through flat IVF sub-indices.
It probes 32 partitions per token by default and has no late expansion.
The build metric determines probe order. Centroid similarities supply the
missing-token scores. HNSW and legacy IVF-PQ use XTR. Its token searches
run without range bounds so a strong token match can contribute to a
document whose combined distance falls inside the requested range.
[WARP and XTR scoring](02-vector-indices.md#multivector-search-warp)

---

## 5. Unindexed fragments (the "delta") at query time

The canonical case: you built an index, then appended more data.

```
  Committed manifest (v=N)
  ┌──────────────────────────────┐
  │ fragments:                   │
  │   [0, 1, 2, 3, 4, 5, 6, 7]   │
  │ indices:                     │
  │   { uuid=X,                  │
  │     fragment_bitmap = {0..5} │   ← index covers frags 0–5
  │   }                          │
  └──────────────────────────────┘

  At query time:
      covered_fragments   = {0, 1, 2, 3, 4, 5}   → ANN via every segment
      uncovered_fragments = {6, 7}               → flat scan these
      final top-k         = union(ANN candidates + raw vectors, flat) → exact rescore → top-k
                            (stored-code scoring and exact inputs: section 6)
```

Code: `rust/lance/src/dataset/scanner/vector.rs`, with `load_indices` declared
in `index/api.rs` and implemented in `index/lifecycle.rs`, unindexed-fragment
helpers in `index/loading.rs`, and FRI translation in
`index/frag_reuse_reader.rs` (all under `rust/lance/src/`).
`index/provenance.rs` validates staged segments during lifecycle operations
and verifies B-tree build history for ordered scans on stable-row-ID tables;
it is not the vector query's coverage path.

- `Dataset::unindexed_fragments(index_name)` returns the complement of the
  same-name segment coverage union.
- `Scanner::vector_search` branches on whether the merge is needed.
- The ANN plan queries all compatible segments. With the default refinement
  settings, `knn_combined` fetches missing candidate vectors, unions them
  with flat fallback results, and recomputes `_distance` before top-k.

Overlay files introduce a second stale-row case. The format contract requires
rows updated by an overlay newer than a segment's `dataset_version` (and
covering the indexed field) to be excluded from that segment and re-evaluated
with their current values. The current planner does this at row granularity:
it blocks stale addresses from vector ANN and re-scores only those rows through
a targeted `take` plus flat-KNN path. The check is field-aware and version-gated,
so unrelated overlays and overlays already incorporated by the index do not
force fallback work. `IndexVisibility` in `index/visibility.rs` builds this
snapshot-local selection and shares its conversion from physical addresses to
the result row domain between exclusion and replay. A native search over
segments that store row addresses excludes the stale addresses directly.
Segments that store row IDs and exported plans receive row IDs.

Segment files may also retain stale rows after an in-place column rewrite has
removed their fragments from the segment bitmap. Lance applies each segment's
ownership mask inside partition search, **before** top-k selection, so stale
entries cannot consume candidate slots. Stable row IDs are resolved through
the current fragment row-ID sequences. Physical segment merge and optimization
also filter source rows before copying them into a new segment.

A merge that kept the oldest source's `dataset_version` would mask rows that
a newer source indexed after an overlay. When an overlay on the indexed field
is newer than the oldest source, the merge re-encodes the current vectors of
its whole coverage with the source model and records the merge snapshot.
Other merges copy the source payloads. [Overlay refresh](../../rust/lance/src/index/vector/merge.rs)

After deferred compaction, use the remapping plan to interpret historical
coverage and row addresses. Lance traces fully covered FRI transitions and
retains merged coverage only while indexed field data still matches. On tagged
history, two segments can reach the same live fragment. For each committed
entry, the reader checks that its address starts in the segment's stored
coverage or a descendant, or passes through that coverage during translation.
A sibling's direct coverage takes precedence. The translation cache key
includes segment ownership. [FRI reader](../../rust/lance/src/index/frag_reuse_reader.rs)

A `fast_search=true` flag skips `knn_combined`, including both uncovered-fragment
and stale-overlay-row fallback. Stale rows are still masked out of ANN, so they
are omitted unless another task explicitly searches them. A fragment-only
fallback in an external adapter does not cover this row-level case.

---

## 6. Exact and quantized refinement

Approximate distances from PQ/SQ/RQ are noisy. `refine_factor` recomputes
distances for ANN candidates. With no delta or overlay fallback:

```
  Without refine:                       With refine (factor = 10):
  ─────────────────                     ──────────────────────────
   ANN → top-k    → return              ANN → top (k·10) candidates
                                        take() → raw vectors from data/
                                        SIMD exact distance
                                        → top-k → return
```

When an ordinary ANN query has fallback rows and both refinement factors are
unset, `knn_combined` fetches missing vectors and computes exact distances
for the union. With a positive `refine_factor` (including 1), Lance already
fetches up to `k * refine_factor` ANN vectors and scores them exactly. For a
single query it then merges those scores with the flat branch's exact scores.
With exact refinement, a candidate whose approximate distance exceeds
the upper bound can still qualify. Adaptive probing counts only hits below
that bound when deciding whether to keep searching, but retains candidates
for exact scoring. Refinement checks the full range on the exact metric
scale. RQ scores are estimates and can be negative. For L2 and cosine, the
approximate scan of an RQ index therefore ignores a lower bound of zero or
less, and an unrefined search can return a negative `_distance`. [Vector planner](../../rust/lance/src/dataset/scanner/vector.rs) · [Probe stopping rule](../../rust/lance/src/io/exec/knn.rs)

Rust `Scanner::quantized_refine`, Python `quantized_refine_factor`, and Java
`setQuantizedRefineFactor` select scoring from stored index codes.

| Index | How the quantized stage scores candidates |
| --- | --- |
| IVF_RQ (flat) | Overfetch with the sign bit, then rerank using the most accurate stored code. A distance range uses accurate RQ scoring before truncation. |
| IVF_SQ (8 bits) | Scan directly at full SQ8 precision. |
| IVF_HNSW_SQ (8 bits) | Expand the graph candidate pool and reuse its SQ8 distances. An explicit `ef` must cover `k * quantized_refine_factor * refine_factor` (an omitted factor counts as 1). |

If the search covers only unindexed fragments, Lance validates the chosen
index and metric and runs a flat scan. For example, a query limited to an
append after an IVF_SQ build can keep its quantized refinement setting.
An unsupported index, a missing index or a metric mismatch still fails.
[Search tests](../../rust/lance/src/dataset/tests/dataset_scanner_knn.rs)

When a worker receives an `ANNIvfSubIndexExecProto`, a positive
`quantized_refine_factor` enables the quantized stage. An absent field selects
standard sub-index search, and the decoder rejects zero. Encoding a node with
a standalone `overlay_block` or `external_mask` fails. To transport such a
restriction, the plan must express it through the prefilter child. [ANN wire schema](../../protos/ann.proto) · [Encoder and decoder](../../rust/lance/src/io/exec/ann_proto.rs)

For eligible native IVF_RQ searches, Lance prepares the query once per
segment and runs sign-bit discovery and full-code scoring on the same loaded,
FRI-remapped partition. The executor consumes partition results in probe
order and merges each into a bounded top-k heap. [IVF scoring](../../rust/lance/src/index/vector/ivf/v2.rs) · [KNN execution](../../rust/lance/src/io/exec/knn.rs)

With only quantized refinement, the mixed ANN/flat merge retains the
indexed scores. The flat and HNSW variants of RQ, PQ and SQ score cosine
as squared L2 on unit vectors. For single-vector cosine queries on these
indices, the scanner translates public range bounds into squared-L2 units
and converts indexed scores back to cosine distance (`1 - cos`). Flat fallback
rows already use those units, so one range and ordering apply to both
branches. A zero query vector has no cosine distance and returns no rows,
from an index, a flat scan, a page or `search_vector_segment`. In a batch
the other queries keep their rows.
Adding `refine_factor` fetches source vectors for a final exact stage.
Uncovered fragments, stale overlay rows, and projections of the original
vector still require source reads. [Vector search guide](../../docs/src/guide/vector_search.md)

**Cross-column refinement:** Python accepts `refine_column`, `refine_q`, and
`refine_metric` together in `nearest`; Rust exposes
`Scanner::with_refine_column`. Supply an explicit positive `refine_factor`;
both columns must contain single Float32 fixed-size vectors. The planner obtains
`k * refine_factor` coarse candidates, including the normal indexed/delta/overlay
merge, then fetches the other column and scores in its vector space. Final
`_distance` and `distance_range` use the refinement metric. `use_index=False`
still performs coarse top-M selection first. Batch queries execute per query;
refinement queries must match their count and the refinement column's dimension.
Query filters are unsupported; scalar prefilter/postfilter semantics remain.

---

## 7. Prefilter vs postfilter

Example query: `WHERE category = 'cats'` combined with vector search.

- **Postfilter** (default, `scanner.prefilter = false`): run ANN first,
  filter the resulting `RecordBatch`. Can lose recall badly if the filter
  is selective and most top-k neighbours get filtered out. Good for
  non-selective filters.
- **Prefilter** (`scanner.prefilter = true`): evaluate the scalar filter
  first (using scalar indices where applicable), combine index matches with
  residual evaluation over uncovered/stale rows in the ANN fragment scope,
  then push the resulting mask into the ANN path so only those IDs are
  considered during partition scanning. More accurate but costs a filter
  pass up front.

On HNSW composites, setting `approx_mode=Fast` uses the ACORN-1 traversal for
this prefiltered graph search. It can reduce filter-aware graph-search latency
at a possible recall cost; `Normal` remains the default.

If a ready prefilter selects no rows globally or within a segment's ownership,
the IVF search can skip partition reads and scoring. Reads the request planner
already issued while the filter was pending still count toward the work done.
When the prefilter enumerates at most `k` rows, late search can include
eligible rows the initial probes missed. Fragment coverage must show that
the searched segments own those rows. After a rewrite several segments can
cover one fragment, and the search then probes within its budget instead.
Late search returns the rows unscored, so it
first applies the build's own test and drops rows the index has no entry
for, such as a null vector, a non-finite element or, under cosine, a zero
vector. A flat search omits the same rows.
[Late search](../../rust/lance/src/io/exec/knn.rs)

For IVF_RQ under default automatic probing, an exact prefilter that leaves
at most 4,096 rows in at most four fragments can bypass the partitions.
The raw vectors must fit in 4 MiB. On stable-row-ID tables the estimate
assumes a separate fragment per surviving row, limiting this path to four
rows. When the cost model favors fetching the vectors over cold partition
reads, the executor returns exact distances on the index's scale. [Direct take](../../rust/lance/src/io/exec/knn/direct_take.rs)

Deletion masks are cached by dataset version and combined
with segment ownership; they must not be reused as if they were timeless
properties of an immutable index UUID.

The filter is represented as `Scanner::filter: LanceFilter`. Push-down wiring
happens in the plan builder (`vector_search` + KNN execution nodes), which lowers
`LanceFilter` into an `ExprFilterPlan` before execution.

External callers can also supply a row allow/block mask via
Rust `Scanner::with_row_id_prefilter`, Python's serialized
`row_addr_allowlist` / `row_addr_blocklist` arguments or Java's
`ScanOptions.Builder.rowIdAllowlist` / `rowIdBlocklist`. Python's
`scanner`, `to_batches`, `to_table` and `to_pandas` take lists encoded by
`lance.serialize_row_addrs`, and Java encodes them with
`LanceScanner.serializeRowIds`. An ID in both lists is blocked. This mask
combines with scalar predicates and deletion/segment masks before candidate selection;
despite the Python argument names, it uses the dataset's `_rowid` domain:
physical row addresses without stable row IDs, and stable row IDs when that feature is
enabled. Construct the mask from the same dataset snapshot being queried.
If a later stage needs physical addresses, Python's `get_row_addresses`
resolves stable IDs through that snapshot. On tables using physical IDs it
returns an independent `UInt64` array with the same addresses. [Python dataset API](../../python/python/lance/dataset.py)

Rust retains `with_row_addr_prefilter` as a deprecated alias with those same
`_rowid` semantics. The separate `with_physical_row_addr_prefilter` and
`with_fragment_slices` APIs select physical `_rowaddr` values for scans;
their physical selection path rejects ANN, FTS and MinHash search. Python
takes `lance.FragmentSlice` values in the `fragment_slices` scan argument,
and Java in `ScanOptions.Builder.fragmentSlices`. Java also takes a
serialized address set in `ScanOptions.Builder.physicalRowAddresses`. [Fragment slices](../../docs/src/guide/read_and_write.md#read-fragment-slices)

Internally, scalar index masks carry a `MaskDomain`. A filter combining
stable-ID and address-domain results resolves the IDs to physical addresses.
Filtered scans consume those addresses directly. On stable-row-ID tables,
a current-format prefilter scan projects the identity the consumer needs.
Vector search follows the segment domain, full-text search requests
`_rowaddr` and MinHash requests `_rowid`. An address-based prefilter can
combine scalar hits with an uncovered-fragment scan without translating
stable IDs. Workers decoding these plans must understand the projected
identity column. [Mask domains](../../rust/lance-select/src/result.rs) · [Identity projection](../../rust/lance/src/dataset/scanner/vector.rs) · [Prefilter construction](../../rust/lance/src/io/exec/utils.rs)

---

## 8. Caching

Opening a segment loads its readers and shared metadata. Queries then load and
cache only the IVF partitions selected by `nprobes`; later queries can reuse
those partition entries. Native RaBitQ can also load small resident columns at
open and fetch sign/extended-code planes independently. On a high-latency
store it leaves that load to the partition reads when the auxiliary file
interleaves the small columns with the code pages.

```
   GlobalIndexCache                           rust/lance/src/session/
   ┌───────────────────────┐                  index_caches.rs
   │                       │
   │   DSIndexCache(dsURI) │
   │   ┌─────────────────┐ │
   │   │                 │ │
   │   │ Segment cache    │ │
   │   │  keyed by       │ │
   │   │  (idx UUID,     │ │
   │   │   maybe FRI)    │ │
   │   │                 │ │
   │   │ entries:        │ │
   │   │  • IvfModel     │ │
   │   │  • Quantizer    │ │
   │   │  • partition key │ │
   │   │    → graph/codes │ │
   │   └─────────────────┘ │
   └───────────────────────┘
```

Properties:

- The session's `GlobalIndexCache` is namespaced by dataset URI, then segment
  UUID and optional fragment-reuse-index UUID, preventing cross-dataset or
  cross-segment collisions. Native RaBitQ raw payloads use a physical cache
  identity independent of FRI; translated row views remain tied to the current
  remapping plan, so compaction can reuse codes without reusing stale addresses.
- Portable IVF state also survives a change of remapper. Its key identifies
  the dataset, index UUID, object-store prefix and physical index path.
  Opening the segment binds that state to the current store and remapper.
  For PQ it retains the prepared quantizer in memory, so repeated opens can
  reuse its codebook tables. Concurrent cold query opens of one physical
  index in a session share a single state load.
- Repeated queries can also reuse an opened IVF handle for the same snapshot
  and segment. The cache ties its lifetime to the IVF state and any admitted
  resident-column entry. Evicting either releases the cache's hold on the
  handle. [Vector index loading](../../rust/lance/src/index/loading.rs)
- `IVFIndex::load_partition` lazily inserts the requested partition's
  sub-index and storage into the segment cache. A PQ entry holds only row
  IDs, codes and the sub-index; the open index supplies the codebook.
- `Dataset::prewarm_index(name)` opens every query-visible segment of the
  named IVF index and loads its partitions. When they fit in the cache, a
  subsequent query can avoid index I/O across multiple delta segments.
- Prewarming groups adjacent partitions into parallel read windows with
  a default encoded-byte target of 64 MiB, configurable through
  `LANCE_IVF_PREWARM_WINDOW_SIZE_BYTES`. This is an I/O target, not a decoded
  memory limit; cache capacity still determines which partitions remain warm.
- `Dataset::prewarm_index_segments(name, segment_ids)` (or Python's
  `prewarm_index(..., index_segments=...)` and Java's `Dataset.prewarmIndex`
  with `PrewarmOptions.Builder.indexSegments`) can warm only selected physical
  segments of a logical index. On an open current IVF index, Rust's
  `VectorIndex::prewarm_partitions` warms specific partition IDs in the
  cache used by queries.
- For current-format IVF on QuickCache, Rust's
  `Dataset::prewarm_index_with_cache_budget(name)` accounts for decoded
  entries. It opens segments concurrently within the store's I/O limit,
  then prewarms them in manifest order. At a verified branch head it uses free
  space first, then can reclaim retired segments of the same logical index.
  The raw manifest protects the segments it still references. A historical
  snapshot or one whose generation cannot be verified can use only free
  capacity. If an entry cannot fit, the call returns an error and previously
  admitted entries can serve a retry.
  [Budgeted IVF prewarm](../../rust/lance/src/index/prewarm.rs)
- Per-query `ScanStatistics.index_cache_hits` and `index_cache_misses` expose
  cache reuse without inferring it from total I/O. A path that performs no
  instrumented index-cache lookup reports zero for both counters.
- A Rust worker can attach an `IoStatsRecorder` to a request-local clone
  of a shared reader. `LocalMetricsCollector::record_into` copies the
  current counters into a sink and leaves them available to the caller.
  [Reader I/O attribution](../../rust/lance-io/src/scheduler.rs) · [Index metrics](../../rust/lance-index-core/src/metrics.rs)
- For scalar prefilters, `ScanStatistics.all_counts["scalar_index_evaluations"]`
  counts searches started, including cache hits. A warm search can increment
  it while `indices_loaded` stays zero. The key is absent when no scalar
  search runs. For example, a worker whose slices touch only an unindexed
  append evaluates the full predicate without searching the older fragments'
  index. Shared plan nodes contribute once to the execution summary.
  [Scan counters](../../python/python/lance/lance/__init__.pyi) · [Slice coverage tests](../../rust/lance/src/dataset/scanner/split.rs) · [Execution summary](../../rust/lance-datafusion-exec/src/exec.rs)
- A warm BTree open reuses the page cache keys prepared on its cached
  state. On remote storage with default I/O settings, the index cache can
  also keep the opened page-file readers, weighted by their retained size.
  [BTree cache state](../../rust/lance-index/src/scalar/btree/cache_state.rs)
- ANN stage timings include index opening, partition loading/preparation,
  prefilter/CPU-queue waits, search, query preparation, distance/top-k, and
  result materialization (`IndexTiming` in `rust/lance-index-core/src/metrics.rs`).
  They accumulate wall time across nested/concurrent stages and must not be
  summed as query latency. Segment ownership masks are cached separately
  from partition payloads.
- Entries remain subject to the configured cache backend and capacity.

Query-visible index listings have their own memory-only cache keyed by store,
snapshot version, and manifest ETag. It caches inferred details and effective
coverage separately from raw manifest metadata. Without an ETag, both the raw
and derived listings bypass the shared caches, so reopening a recreated
table at the same URI and version cannot return the old listing. A cold open
can also retain a verified index section from the manifest tail on the
snapshot handle. On a named branch, Lance checks the branch identity after
reading the index section or taking it from a cache, so a recreated branch
cannot supply its replacement listing. A handle opened from a supplied
manifest keeps its row visibility and index listing caches to itself and
its clones, because the sender may have read an earlier generation at that
path. Incomplete inference can retry. [Runtime manifest listing](../../rust/lance-table-runtime/src/commit/index.rs) · [Query listing](../../rust/lance/src/index/lifecycle.rs)
Eligible unfiltered, fully covered quantized-refinement queries also cache
partition rankings within the snapshot. Those keys include query/options,
physical segment identity, and manifest generation (transaction identity or
ETag), so table recreation and version changes cannot reuse old rankings.
Filtered, externally masked, or explicitly scoped queries bypass that result
cache. These caches are distinct from reusable immutable RQ code payloads.

Cleanup invalidates the session's matching manifest, transaction, whole-table
row mask and row-ID index entries for expired versions. Cleanup leaves
index listings in the cache because a rebase can still need them.
[Cleanup and session caches](../../rust/lance/src/dataset/cleanup/cache_reclamation.rs)

Rust and Python sessions expose `set_index_cache_capacity` and
`set_metadata_cache_capacity` for runtime resizing when supported by the
backend. A reader can keep an evicted value alive. A custom Rust backend
can take a `CacheOperationContext::holder_probe` before insertion and use
`is_held()` after eviction to estimate how much data readers retain. This
tracks the returned allocation and misses buffers retained separately.
[Cache backend](../../rust/lance-core/src/cache/backend.rs)

The Rust session can install a `RabitScanFactory` for native RaBitQ through
`Session::with_rabit_scan_factory`. Strategies choose scheduling and partition
or plane cache granularity; the shared context retains query preparation,
filtering, and scoring semantics. Controlled partition streams preserve probe
order, candidate budgets, and stop/cancellation behavior. These are runtime
policies, not persisted index-format fields. Native residency and scan
diagnostics are exposed separately from ordinary query cache hit/miss counters.

For distributed inspection, `DatasetIndexExt::index_segment_statistics` returns
per-UUID payloads in request order. `index_statistics_from_segments` aggregates
exactly one payload per current segment from the same dataset version, without
reopening those segments. Coverage comes from manifest metadata; stale or
incomplete result sets are rejected. The implementation lives in
`rust/lance/src/index/statistics.rs`. Lance streams IVF centroids from
Arrow buffers into the JSON output. The final string can still be large
because it includes both the `indices` and `segments` arrays. [IVF statistics](../../rust/lance/src/index/vector/ivf/statistics.rs)

For planning, Rust's
`index_scan_statistics_many` collects statistics for several logical indices
on one snapshot. Requesting `with_hnsw_stats(true)` also reads graph metadata
for individual partitions. [Scan statistics](../../rust/lance/src/index/scan_statistics.rs)

For a per-partition I/O estimate, enable both `with_segment_stats(true)`
and `with_partition_bytes(true)` in Rust, or pass `include_segment_stats=True`
and `include_partition_bytes=True` to Python's `index_scan_statistics`.
`ivf.partition_bytes` sums distinct encoded page-buffer ranges in `index.idx`
and `auxiliary.idx`, excluding file-wide metadata and alignment gaps. Counts
follow `partition_entry_counts` order, with zero for an empty partition on a
supported layout. The field is absent (`None`) when the layout cannot
attribute every payload range to one partition, for example when a page
spans two partitions. [Partition byte accounting](../../rust/lance/src/index/vector/ivf/v2/partition_bytes.rs)

To check membership inside covered fragments, use `with_coverage_gaps(true)`
in Rust or `include_coverage_gaps=True` in Python. This scans the covered
vector column and each segment's `_rowid` or `_rowaddr` column. For
supported single-vector IVF indices, `coverage.missing_live_rows` counts
eligible live rows absent from all covering segments. Rows needing overlay
replay are counted separately.
A missing value means membership could not be verified. [Coverage calculation](../../rust/lance/src/index/scan_statistics/coverage_gaps.rs)

---

## 9. Concurrent index rebuilds & compaction

```
  Manifest(v=17)                    Manifest(v=18)
  ┌──────────────────────┐          ┌──────────────────────┐
  │ indices:             │          │ indices:             │
  │   { uuid=OLD, … }    │          │   { uuid=NEW, … }    │
  └──────────────────────┘          └──────────────────────┘

  _indices/OLD/...                  _indices/OLD/...       ← still exists
                                    _indices/NEW/...       ← published in v18

  Readers on v=17 → keep using OLD.
  Readers on v=18 → use NEW.
  GC eventually reclaims OLD once no referencing version remains.
```

- Commits are atomic on the manifest pointer — a new version does not
  invalidate readers on the old one.
- Every rewritten physical payload gets a **new UUID**. A full rebuild can
  replace the logical index's segment set, while append optimization can add
  a same-name delta segment and retain existing coverage. Queries fan out over
  whichever set the manifest records.
- `OptimizeOptions::append()` is segment-set-native: it builds only the
  unindexed fragments with the complete model of the deterministic last
  manifest segment and preserves older, query-compatible segments even when
  their models differ. An explicit merge validates only its selected suffix;
  explicit retrain is the operation that source-rebuilds all current coverage
  and unifies the model.
- Vector segments can be copied into one merged store only when they share
  compatible IVF and quantizer models. The creation merger checks IVF/PQ/RQ
  mismatches and SQ dimension, bit width, and learned bounds. Independently
  trained SQ segments generally stay separate. Rust and Java workers can
  build from one shared SQ model. Optimization also compares complete
  quantizer metadata, including SQ bounds. [Model scope and physical merge](05-distributed-vector-index-creation.md#model-scope-and-physical-merge)
- Default optimization can adjust IVF partitions using the persisted
  `target_partition_size` (or the index-type default). Lance splits oversized
  partitions into multiple pieces toward that target, or joins undersized
  partitions when no split is performed. A pass that changes centroids
  consolidates the participating segments and re-encodes affected rows.
  Explicit merge counts preserve partitions by default. With a positive
  count, `with_partition_rebalancing()` adjusts the selected suffix during
  the merge. With a zero count (append), Lance considers the new rows and
  the newest consecutive segments sharing one model. It merges and rebalances
  that suffix only when a partition crosses a size threshold. Otherwise it
  appends a delta segment. Rebalancing requires an unbounded task and is
  incompatible with `max_rows_per_task` and `max_rows_per_segment`.
  [Optimization options](../../rust/lance-index/src/optimize.rs)
- `segment_size_ratio` chooses the merge count of each index by size. The
  oldest segments stay while each covers more than that many times the rows
  of all newer ones together, new rows included, and the rest merge. The
  segment count then stays logarithmic in the table size. Only the newest
  vector segments sharing one model are candidates.
- Compaction combines fragments covered by different segments of one vector
  index only when those segments can merge, and merges them together with
  the fragments. IVF_FLAT, IVF_SQ and IVF_PQ segments qualify when they
  share the IVF centroids and quantizer model, for PQ including the
  codebook. IVF_RQ and the HNSW types keep their boundaries. [Merge groups](../../rust/lance/src/index/vector/ivf/compaction_model.rs)
- A compaction **rewrite** can move rows. The fragment reuse index (FRI)
  tracks the new addresses when remapping is deferred. On a table with
  stable row IDs, deferral requires each user index to store row addresses
  and apply the mapping. A vector segment in the default row-ID domain
  blocks deferral and cannot be built beside an FRI.
  For IVF_HNSW partitions, load and prewarm realign graph positions if FRI
  drops deleted rows. Lance repairs the graph if the entry point cannot reach
  every survivor. A **column repack** preserves row positions and existing
  index coverage. A Rust caller can use one to place an embedding and a wide
  payload on different registered storage bases. A query that projects only
  fields in the embedding file can skip the payload file, then hydrate its
  final candidates by row ID. [IVF partition loader](../../rust/lance/src/index/vector/ivf/v2.rs) · [Stable-row-ID check](../../rust/lance/src/index/frag_reuse_with_stable_row_ids.rs) · [Repack projection tests](../../rust/lance/tests/repack_output_bases.rs)
- Rust exposes `plan_optimize_indices`, task execution, merge execution, and
  `commit_optimize_indices` in `rust/lance/src/index/optimize.rs`. Bounded
  builds retain one reference model; retraining may train that model during
  planning. This optimizer uses a different vector merge path from
  `merge_existing_index_segments`, which reads each input in its recorded
  code layout and so accepts merged outputs too. Rust and Python can fan
  that merge out over a published index with `plan_index_segment_merge`.
  [Segment merge](05-distributed-vector-index-creation.md#merging-the-segments-of-a-committed-index) · [Optimization of an existing index](05-distributed-vector-index-creation.md#optimization-of-an-existing-index)
- Python exposes the same stages through `lance.optimize.OptimizeIndices`,
  and Java through `org.lance.index.optimize.OptimizeIndices`. All three expose
  bounded consolidation (`max_rows_to_consolidate`, Rust
  `OptimizeOptions::consolidate`) for a suffix of existing vector
  segments: shared models merge directly, while differing models re-encode
  under the newest selected model without retraining. This mode requires
  complete selected coverage at commit and leaves unindexed fragments alone.
  Pass the planning options to commit in every binding. Rust's
  `consolidate_selected` and Python's `segments_to_consolidate` select
  arbitrary UUIDs of one named index. This mode re-encodes surviving rows,
  trains on those rows when models differ and can split one selected segment
  across multiple outputs using `max_rows_per_segment`. [Python optimizer](../../python/python/lance/_dataset/optimize.py)

---

## 10. Source map

| Concern | Path |
|---|---|
| Scanner state / builder (`nearest`) | `rust/lance/src/dataset/scanner.rs`, `rust/lance/src/dataset/scanner/builder.rs` |
| Vector-search planner | `rust/lance/src/dataset/scanner/vector.rs` (`vector_search`) |
| Vector cursor pagination | `rust/lance/src/dataset/scanner/pagination_vector.rs` |
| Effective index listing | `rust/lance/src/index/api.rs` (`load_indices` declaration), `rust/lance/src/index/lifecycle.rs` (implementation) |
| Raw manifest listing / vector index opening | `rust/lance-table-runtime/src/commit/index.rs`, `rust/lance/src/index/loading.rs` (`open_vector_index`) |
| Segment freshness / lifecycle | `rust/lance/src/index/provenance.rs`, `rust/lance/src/index/lifecycle.rs` |
| Snapshot-local overlay exclusion / replay | `rust/lance/src/index/visibility.rs` |
| Segment statistics / cache diagnostics | `rust/lance/src/index/statistics.rs`, `rust/lance/src/index/prewarm.rs` |
| Index caching | `rust/lance/src/session/index_caches.rs` |
| ANN stage metrics | `rust/lance-index-core/src/metrics.rs` |
| FRI coverage / row translation | `rust/lance/src/index/frag_reuse_reader.rs` |
| Distributed optimization | `rust/lance/src/index/optimize.rs` |
| KNN exec nodes | `rust/lance/src/io/exec/knn.rs` |
| WARP multivector execution | `rust/lance/src/io/exec/knn/warp.rs` |
| Automatic IVF probe policy | `rust/lance/src/io/exec/knn/adaptive_probe.rs` |
| Prefiltered direct exact take | `rust/lance/src/io/exec/knn/direct_take.rs` |
| Vector identity domain (row ID or address) | `rust/lance/src/index/vector.rs`, `rust/lance-index/src/vector/storage.rs` |
| Shared batch partition search / prewarm | `rust/lance/src/index/vector/ivf/v2.rs` |
| Native RaBitQ runtime scan policies | `rust/lance/src/index/vector/ivf/v2/rabit_scan.rs` |
| Exact index-file format policy | `rust/lance/src/dataset/index.rs`, `rust/lance/src/dataset/versions/mod.rs` |
| Dataset directories | `rust/lance/src/dataset.rs` (`INDICES_DIR`, `indice_files_dir`) |
| `IndexMetadata` | `rust/lance-table/src/format/index.rs` |
| `Manifest` | `rust/lance-table/src/format/manifest.rs` |
| IVF on-disk meta keys | `rust/lance-index/src/vector/ivf/storage.rs` |
| PQ on-disk meta | `rust/lance-index/src/vector/pq/storage.rs` |
| Shuffler (build time) | `rust/lance-index/src/vector/v3/shuffler.rs` |
| Sub-index trait | `rust/lance-index/src/vector/v3/subindex.rs` |
| Unindexed-fragment helpers | `rust/lance/src/index/loading.rs` + scanner callsites |
