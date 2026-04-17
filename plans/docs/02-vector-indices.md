# Lance — Vector Indices: Algorithms & Composition

These notes describe `main` at `bd5b1801a8b85f1309849f96a50126dfdd86710a` (2026-12-25), workspace `17.0.0-beta.5`.

**Scope.** The algorithmic content of Lance's vector index family. For how
the resulting index is laid out on disk and how a query executes against it,
see [index files and search](03-index-on-disk-and-search.md).

**Audience.** Contributors adding new index types, tuning defaults,
implementing new distance kernels, or diagnosing recall / latency issues.

---

## 1. The index-type taxonomy

Authoritative enum: `IndexType` in `rust/lance-index-core/src/lib.rs`
(`lance-index` re-exports the shared index contracts).

```
                        VECTOR INDEX TYPES
                        ──────────────────

              ┌───────────────────────────────────┐
              │         All are IVF-based         │
              │    (persisted dataset indices)    │
              └──────────────┬────────────────────┘
                             │
      ┌──────────────────────┼────────────────────────────────┐
      │                      │                                │
   IVF_FLAT              IVF_<Q>                       IVF_HNSW_<Q>
   (exact within        (quantized within            (graph within
    partition)           partition, flat)              partition,
                                                       quantized)

   IVF_FLAT         IVF_SQ   IVF_PQ   IVF_RQ      IVF_HNSW_FLAT
                                                   IVF_HNSW_SQ
                                                   IVF_HNSW_PQ
                                                   IVF_HNSW_RQ
```

Full list with numeric codes and strings:

| Code | `IndexType` variant | String | Composition |
|---:|---|---|---|
| 101 | `IvfFlat` | `"IVF_FLAT"` | IVF + brute-force within partition |
| 102 | `IvfSq` | `"IVF_SQ"` | IVF + scalar quantization (default 8-bit) |
| 103 | `IvfPq` | `"IVF_PQ"` | IVF + product quantization |
| 104 | `IvfHnswSq` | `"IVF_HNSW_SQ"` | IVF + HNSW graph + SQ |
| 105 | `IvfHnswPq` | `"IVF_HNSW_PQ"` | IVF + HNSW graph + PQ |
| 106 | `IvfHnswFlat` | `"IVF_HNSW_FLAT"` | IVF + HNSW graph + exact distances |
| 107 | `IvfRq` | `"IVF_RQ"` | IVF + RaBitQ (default 5 bits per dimension) |
| 108 | `IvfHnswRq` | `"IVF_HNSW_RQ"` | IVF + HNSW graph + RaBitQ (default 5 bits per dimension) |

Mental model: every index has an **outer IVF** (a top-level k-means
partitioning) and then **two orthogonal choices inside each partition**:

```
    IVF  ×  { Flat | HNSW }  ×  { Flat | SQ | PQ | RaBitQ }
    ───      ───────────────     ─────────────────────────
    outer     sub-index            quantizer
    partitioning
```

The eight variants above expose all of these combinations as persisted
dataset indices; MemWAL's in-memory HNSW is a separate implementation. Flat
storage gives exact distances for visited candidates, but HNSW traversal and
IVF partition selection remain approximate.

Rust's `validate_vector_index(index_type, distance_type, data_type)`
checks the schema before training or saving a definition-only index.
Python calls it before accelerator training. The table covers single
vectors.

| Element type | Index types | Metrics |
| --- | --- | --- |
| Float16, Float32, Float64 | All eight | L2, cosine, Dot |
| Int8 | IVF_PQ, IVF_HNSW_PQ | L2 |
| Int8 | IVF_RQ, IVF_HNSW_RQ | L2, Dot |
| UInt8 | IVF_FLAT, IVF_HNSW_FLAT | Hamming |

Multivectors require Float16, Float32 or Float64 elements and cosine.
Dimension and training sample requirements apply separately.
For an Int8 nearest-neighbor query, ANN execution widens the key to
Float32 to match the model. Flat scans of appended rows and exact
refinement use the original Int8 key. [Build validation](../../rust/lance/src/index/vector/utils.rs) · [Query conversion](../../rust/lance/src/io/exec/knn.rs) · [Python tests](../../python/python/tests/test_vector_index.py)

---

## 2. IVF — the outer partitioning

```
   High-dim space (schematic 2-D view)

     ┌─────────────────────────────────────────────────┐
     │   ·  ·   · C0·               · · · C1 ·· ·      │
     │    · ·  ·   ·  ·               · ·  ·   ·       │
     │  · ·     ·                   · · · ·· ·  ·      │
     │         · ·                   ·  · ·            │
     │                                                 │
     │       · · ·  · C2 · ·      ·  C3  ·  ·          │
     │       ·  ·  ·    · ·        ·  ·  ·  ·  ·       │
     │        ·  ·    · ·           ·    · ·           │
     │                                                 │
     │   ·  ·   · · C4 ·    ·    · · C5 · ·  ·         │
     │       ·                     · ·  ·  · ·         │
     └─────────────────────────────────────────────────┘

   Centroids C0 … C(k-1) are computed by k-means on a training sample.
   Every vector is assigned to the partition of its NEAREST centroid.
```

**Struct:** `IvfModel` — `rust/lance-index/src/vector/ivf/storage.rs`

```
pub struct IvfModel {
    pub centroids: Option<FixedSizeListArray>,  // shape: (k × D), element type depends on training
    pub offsets:   Vec<usize>,                   // row offset of partition p in storage
    pub lengths:   Vec<u32>,                     // number of vectors in partition p
    pub loss:      Option<f64>,                  // k-means training loss
}
```

**Build parameters** — `IvfBuildParams` in `rust/lance-index/src/vector/ivf/builder.rs`:

| Field | Default | Meaning |
|---|---:|---|
| `num_partitions` | `None` *(deprecated)* | Explicit `k`. If unset, derived from `target_partition_size`. |
| `target_partition_size` | `None` *(per-variant default)* | Target vectors per partition. IVF_FLAT/RQ use 4096, IVF_SQ/PQ use 8192, and IVF_HNSW_* uses `1 << 20`. |
| `max_iters` | 50 | k-means iterations |
| `centroids` / `retrain` | `None` / `false` | Bring your own IVF centroids; opt into retraining from them. |
| `sample_rate` | 256 | Rows sampled **per centroid** for training (so total sample ≈ `256 × k`) |
| `streaming_sample_rate` | `None` | Per-chunk sample rate. Eligible fresh CPU IVF-PQ builds can select it automatically when the training sample exceeds the memory budget. |
| `streaming_coreset_rate` | `None` | Optional coreset rate independent of chunk size; otherwise uses the streaming sample rate. |
| `streaming_refine_passes` | 0 | Extra streaming Lloyd passes over the sampled vectors. |
| `kmeans_algorithm` | `Lloyd` | Selects the clustering algorithm for sampled hierarchical IVF training. |

Distance type is **not** an `IvfBuildParams` field; it is plumbed through the
higher-level index-creation API (the `DistanceType` carried by the create-index
request and by the chosen quantizer).

**k-means core** — `rust/lance-index/src/vector/kmeans.rs` (with linalg kernels
from `rust/lance-linalg/`). The float core accepts `L2` and `Dot` and rejects
`Cosine`; callers normalize cosine vectors and train with `L2`. Binary
`UInt8` vectors use Hamming-specific clustering;
the presence of a numeric distance kernel does not imply every index supports
that type/metric combination.

For large flat Float32 centroid tables, the CPU can score a tile of rows
against a tile of centroids using matrix multiplication for L2 or Dot.
Dot assignment supports the cluster-size penalty used in balanced Lloyd
training. Both paths use direct distance calculations when rounding or
overflow could change the winner. Lloyd accumulates centroid sums in
Float64. For large sum tables it can group row indices by centroid owner,
so each worker visits its assigned rows in input order without rescanning
the whole sample. [Assignment kernels](../../rust/lance-index/src/vector/kmeans/emeans/assign.rs) · [Centroid updates](../../rust/lance-index/src/vector/kmeans.rs)

For more than 256 centroids, `KMeansParams::hierarchical_k > 1` enables
hierarchical training (default branching factor 16). Child centroid
quotas are proportional to the training rows assigned to each branch, with
the requested final centroid count preserved. Optional global Lloyd refinement
uses `refine_iters` (default 0), and `seed` can make initialization reproducible.
These are k-means-core controls, not additional `IvfBuildParams` fields;
training still runs inside the worker/coordinator process.

Python's `kmeans_algorithm="emeans"` selects e-means for L2 or cosine.
IVF uses it at the nodes of a sampled hierarchy with more than 256 partitions.
Smaller IVF models, streaming training, and retraining from centroids use
Lloyd. PQ can train a fresh codebook with e-means when the sample has at
least 16 rows per code. [IVF parameters](../../rust/lance-index/src/vector/ivf/builder.rs) · [PQ training](../../rust/lance-index/src/vector/pq/builder.rs)

Streaming training compresses chunks into a weighted coreset for large
partition counts. It supports Hamming coreset training and Float64 centroids;
the f16 path widens training chunks to f32 and converts final centroids back
to f16, while f64 trains natively as f64. The automatic partition-count helper
clamps `N / target_partition_size` to `1..=4096`. A caller-supplied zero target
size is rejected. When an explicit partition count is supplied, its implied
target size is persisted so later optimization retains that sizing intent.

Rust's `train_ivf_model_from_sample` in
`rust/lance/src/index/vector/ivf.rs` trains from a caller-supplied
`FixedSizeListArray` without reading a dataset. Supply a representative,
randomly ordered sample, a positive `num_partitions`, and enough valid rows
after null/non-finite filtering. Cosine normalization matches dataset training.
Supplied centroids are retraining seeds (`retrain=true`); streaming sample
training is not supported by this entry point.

For dataset-based IVF training on fixed-size-list columns,
`LANCE_IVF_TRAINING_SAMPLE_BLOCK_ROWS=N` lets the sampler read random aligned
runs of adjacent rows. The default of 1 samples individual rows. Larger runs
can reduce object-store requests, but a table ordered by vector similarity
can yield a less representative sample. Training a new PQ codebook takes
an independent sample. With a supplied codebook, the V3 quantizer validates
its shape and value type without reading training rows. [Training sampler](../../rust/lance/src/index/vector/utils.rs) · [Quantizer training](../../rust/lance/src/index/vector/builder/pipeline.rs)

**Why these target partition sizes?** The partition size governs the
recall/latency trade-off at query time:
- Smaller partitions → cheaper per-partition scan but more partitions to
  probe (`nprobes`) for the same recall.
- Larger partitions → pays off when there is a graph inside (HNSW) that
  amortises partition size (hence 1 M rows for IVF_HNSW_*).

---

## 3. PQ — Product Quantization

Independently quantizes M non-overlapping sub-vectors against per-sub-vector
codebooks. Lance supports 4- and 8-bit codes, so storage is
`M × num_bits / 8` bytes per vector. Rust's `PQBuildParams::default()`
sets M=16 and 8 bits, yielding 16 bytes. Python's string-based IVF-PQ
build API requires the caller to supply `num_sub_vectors`. [Rust parameters](../../rust/lance-index/src/vector/pq/builder.rs) · [Python build API](../../python/python/lance/dataset.py)

```
   Original vector (D = 96, for diagram brevity)

   │← 12 ─→│← 12 ─→│← 12 ─→│ ... 8 sub-vectors of 12 dims each (M=8)
   ┌───────┬───────┬───────┬───┬───────┐
   │  s0   │  s1   │  s2   │ … │  s7   │
   └───────┴───────┴───────┴───┴───────┘

   For EACH sub-vector position m in {0..M}, train a small k-means
   with 256 centroids (= 2^nbits, with nbits=8 default):

     Codebook m:   c_m_0, c_m_1, …, c_m_255      (each is a 12-dim vector)

   Then quantize each sub-vector to the ID of its nearest centroid:

   ┌────┬────┬────┬───┬────┐
   │ q0 │ q1 │ q2 │ … │ q7 │    each q in [0,255]  →  1 byte
   └────┴────┴────┴───┴────┘

   Storage per vector = M × num_bits / 8 bytes (here 8).
   Codebook memory    = M × 2^num_bits × (D/M) × 4 bytes (float32)
                       = for D=768, M=16  →  16 × 256 × 48 × 4 B ≈ 768 KiB
```

**Struct:** `ProductQuantizer` — `rust/lance-index/src/vector/pq.rs`

```
pub struct ProductQuantizer {
    pub num_sub_vectors: usize,               // M
    pub num_bits:        u32,                 // typically 8
    pub dimension:       usize,               // D — vector dimensionality
    pub codebook:        FixedSizeListArray,  // M × 2^num_bits codewords of width D/M
    pub distance_type:   DistanceType,
    // Shared prepared targets; cached partitions reuse these allocations.
    // L2 supports f32/f16 PQ4/PQ8; Cosine is converted to L2.
    l2_targets:          Option<Arc<Vec<L2Prepared>>>,
    dot_targets:         Option<Arc<Vec<DotPrepared>>>, // f32 PQ8 Dot
}
```

**Build params** — `PQBuildParams`:

| Field | Default | Meaning |
|---|---:|---|
| `num_sub_vectors` | 16 | `M` — must divide `D` |
| `num_bits` | 8 | Must be 4 or 8. Four-bit PQ packs two sub-vector codes per byte, so `M` must be even. |
| `max_iters` | 50 | per-sub-vector k-means iterations |
| `sample_rate` | 256 | training rows per codebook centroid |

IVF-PQ trains and encodes L2 and cosine vectors as residuals of their IVF
centroids. For Dot it uses the raw vectors. Every build path chooses
codewords by L2 distance in that training space, including a supplied
codebook on the legacy path and `IndicesBuilder.transform_vectors`.
Optimization encodes appended rows the same way when it reopens a segment's
quantizer, including for Dot. PQ training and index creation reject Hamming.
Search uses the metric recorded in the segment. [Shared-model preparation](../../python/src/indices.rs) · [Torch build](../../python/python/lance/vector.py)

**Distance at query time.** PQ uses asymmetric distance. The query stays
full-precision and the scorer builds a table with M rows and
`2^num_bits` entries per row. In the L2 example below, `q` is the query
residual for the probed IVF partition. Scoring a PQ8 code takes M lookups
and a sum. [PQ distance tables](../../rust/lance-index/src/vector/pq/distance.rs)

Pre-trained-model plumbing must preserve `num_bits`; treating every imported
PQ model as PQ8 changes both its layout and distance-table semantics.

Prepared L2/Dot paths reuse centroid tables and caller-owned distance buffers.
Imported codebook element types must match the vector column; mismatches are
rejected before training or encoding. The persisted codebook and PQ4/PQ8
layout contracts are unchanged; four-bit bulk scoring also preserves the
packed-code semantics.

```
  Query q                Codebook m (256 centroids)
  ┌────────┐             ┌─────┐┌─────┐ … ┌─────┐
  │ q[mth] │──── dist ──▶│  0  ││  1  │   │ 255 │
  └────────┘             └─────┘└─────┘   └─────┘
                            │    │           │
                            ▼    ▼           ▼
                         ┌────────────────────────┐
                         │  dist_table[m][0..256] │   <-- M such tables
                         └────────────────────────┘

  Score stored vector v (its codes = q0, q1, …, q(M-1)):

     score(q, v) = Σ_m  dist_table[m][ v.codes[m] ]
```

---

## 4. SQ — Scalar Quantization

Scalar `uint8` quantization. Lance currently trains one range across every
sampled value and stores one byte per dimension; there is no per-dimension
range or cross-dimensional codebook.

```
  Compute one global min/max over all dimensions in the training sample.
  Then map every scalar value:

       uint8(x) = clamp( (x - min) / (max - min) * 255, 0, 255 )

  Storage = D bytes per vector (vs 4 D for f32).
```

**Struct:** `ScalarQuantizer` — `rust/lance-index/src/vector/sq.rs`

```
pub struct ScalarQuantizer {
    metadata: ScalarQuantizationMetadata,    // module-private field
}

// rust/lance-index/src/vector/sq/storage.rs
pub struct ScalarQuantizationMetadata {
    pub dim:      usize,
    pub num_bits: u16,         // metadata/build field; 8 default
    pub bounds:   Range<f64>,  // one global range from the training sample
}
```

**Build params** — `SQBuildParams`:

| Field | Default |
|---|---:|
| `num_bits` | 8 |
| `sample_rate` | 256 |
| `model` | `None` |

The build API carries `num_bits`. The transform calls `scale_to_u8` and
stores one byte per dimension. For a 768-dimensional vector, that is
768 bytes for SQ and 16 bytes for PQ with 16 eight-bit subvector codes.
Python's `create_index` applies `sample_rate` to IVF and SQ training alike;
`sq_sample_rate` overrides the SQ rate for `IVF_SQ` and `IVF_HNSW_SQ`. [Python build API](../../python/python/lance/dataset.py)

A supplied `SqModel` replaces SQ training and its sample. Rust's
`build_sq_model` trains one with the IVF builder's preprocessing, and a
worker passes it in `SQBuildParams::model`. Java uses
`VectorTrainer.trainSqModel`, `SQModel.toBytes`/`fromBytes` and
`SQBuildParams.Builder.setModel`. The model records its input space. Cosine
bounds come from normalized vectors. L2 and Dot share bounds over the raw
vectors. A build rejects a model whose dimension, bit width or input space
differs. Python has no SQ model input. [SQ model](../../rust/lance-index/src/vector/sq/builder.rs) · [Model training](../../rust/lance/src/index/vector/sq.rs) · [Java model](../../java/src/main/java/org/lance/index/vector/SQModel.java)

---

## 5. HNSW — Hierarchical Navigable Small World

A graph-based ANN algorithm. Inside a partition, HNSW builds a multi-layer
proximity graph; search is a greedy descent from an entry point.

```
  Conceptual HNSW tower (3 layers shown; max_level default = 7)

   Layer 2 (sparse)
        ●───────────────●───────────────●
        │               │               │
        │               │               │
   Layer 1
        ●──●─────●──●─────●──●────●──●─●
        │  │     │  │     │  │    │  │ │
        │  │     │  │     │  │    │  │ │
   Layer 0 (all nodes, densest)
     ●─●─●─●─●─●─●─●─●─●─●─●─●─●─●─●─●─●─●
     └───────────────────────────────────┘
            each node has ~M neighbours on its layer

   Search (top-down):
     start at ENTRY_POINT (topmost layer)
     on each layer: greedy walk toward the query, keep nearest
     drop down a layer, repeat
     on layer 0: run full beam search with width `ef_search`
```

**Struct:** `HNSW` — `rust/lance-index/src/vector/hnsw/builder.rs`

**Build parameters** — `HnswBuildParams`:

| Field | Default | Meaning |
|---|---:|---|
| `m` | 20 | Out-degree per node per layer |
| `ef_construction` | 150 | Build-time beam width |
| `max_level` | 7 | Number of levels; indices are `0..max_level` (0–6 by default) |
| `prefetch_distance` | `Some(2)` | CPU prefetch lookahead while walking neighbours |

`ef` (often called `ef_search`) controls the query beam width. Its default
grows with the candidate count, with a floor that depends on the loaded
graph and scoring mode. Exact overfetch and SQ8 quantized refinement can
increase the candidate count. An explicit `ef` must accommodate it.
[HNSW search parameters](../../rust/lance-index/src/vector/hnsw/builder.rs)

For a **prefiltered** HNSW query, `ApproxMode::Fast` selects Lance's ACORN-1
traversal. It searches the mask-passing subgraph and uses bounded bridge
expansion to reach otherwise disconnected passing regions. `Normal` remains
the default HNSW traversal; `approx_mode` also controls separate RQ trade-offs,
so benchmark recall and latency for the complete index configuration.

**Integration.** HNSW delegates distances to the storage associated with its
**quantizer** (Flat, PQ, SQ, RaBitQ); Flat storage retains raw vectors. The current
composite uses the generic IVF reader with HNSW as its sub-index:

```
    IVFIndex<S, Q>   where S = HNSW
                    and Q ∈ { FlatQuantizer, ProductQuantizer, ScalarQuantizer,
                              RabitQuantizer }
     |-- IVF model and per-partition sub-index metadata
     |-- HNSW graph topology (layers, neighbour lists)
     `-- IvfQuantizationStorage<Q> for distance computation
```

Path: `rust/lance/src/index/vector/ivf/v2.rs`. `HNSWIndex<Q>` in
`rust/lance-index/src/vector/hnsw/index.rs` is the frozen legacy v0.2 loader,
not the current composite.

---

## 6. RaBitQ — rotated bit quantization (`IVF_RQ`, `IVF_HNSW_RQ`)

Projects vectors through a randomized rotation. The first bit records the
binary sign code; Extended RaBitQ adds up to eight more bits per rotated
dimension. The public build range is therefore 1 through 9 bits.

```
   x  (D-dim f32)
       │
       ▼   R: D×D rotation matrix (or fast FHT-KAC)
     R·x
       │
       ▼   1-bit binary code + optional extended code bits
   packed code   (about D × num_bits / 8 bytes, before metadata)

  Distance approximation:
     Hamming-like on binary codes, or table-based multi-bit lookup.
     Final re-rank against full vectors (refine) is recommended.
```

**Struct:** `RabitQuantizer` — `rust/lance-index/src/vector/bq/builder.rs`

**Build params** — `RQBuildParams`:

| Field | Default | Meaning |
|---|---:|---|
| `num_bits` | 5 | Any value in `1..=9`; 1 is binary and larger values enable the extended code. |
| `rotation_type` | `Fast` | `Fast` (FHT-KAC, O(D log D)) or `Matrix` (dense, O(D²)) |

The five-bit default applies across Rust, Python, and Java. Request
`num_bits=1` explicitly for binary RaBitQ; existing segments retain the bit width
stored in their model metadata.

At the five-bit default, a 768-dimensional packed code is about 480 B before
metadata and alignment (one sign bit plus four extended bits per dimension).
That is 6.4× smaller than a 3,072 B raw f32 vector, but substantially larger
than a PQ code with 16 eight-bit subvectors. RaBitQ occupies a different recall/computation
point; its extended-code distance paths include ARM NEON SIMD.

RaBitQ's binary code is an internal representation, not a request to build a
RaBitQ index with the Hamming metric. Lance rejects Hamming for both RQ variants
before training and rejects unsupported dimensions that are not multiples of eight.
Dot scoring preserves query scale; rotation, quantization, and factor
computation share bounded scratch on the optimized encoding path.
The fast Hadamard transform has AVX-512, AVX2 and NEON implementations.
[RaBitQ rotations](../../rust/lance-index/src/vector/bq/rotation.rs)

Native RaBitQ exposes sign/extended-code plane reads and row-addressable
candidate gathers. `quantized_refine_factor` can discover candidates with
one-bit scores and rerank them with the stored multi-bit representation,
without fetching raw vectors for indexed candidates. Exact refinement is a
separate optional stage. Session-scoped scan policies and FRI-aware translated
views preserve filtering and row identity; see `03-index-on-disk-and-search.md`.

`IVF_HNSW_RQ` scores every visited graph node with the full stored RQ code
by default (`rq_graph_scoring="multi_bit"`). With `"one_bit_rerank"` it walks
using sign bits, then rescores the `ef` finalists with the full code. Rust
and Python expose this query option. Java uses the default. Both modes use
the same on-disk graph and support optional exact refinement. The creation
merger rebuilds the graph. The separate `quantized_refine_factor` option
supports flat IVF_RQ and the flat and HNSW variants of SQ8. [Graph scoring modes](../../rust/lance-index/src/vector.rs) · [Refinement by index type](03-index-on-disk-and-search.md#6-exact-and-quantized-refinement)

Java can broadcast reusable FAST rotations through `RQModel.build`,
`toBytes`/`fromBytes`, and `RQBuildParams.Builder.setModel`. The model must
match the bit width and dimension, and physical merge also requires shared IVF
centroids. The transfer bytes are specific to the SDK version.

---

## 7. How the composites fit together

Fresh V3 builds and incremental optimization use `build_ivf_index<S, Q>`.
The sub-index type `S` and quantizer type `Q` determine how each partition is
written and searched. The public `IvfIndexBuilder<S, Q>` delegates to this
pipeline. [Shared IVF pipeline](../../rust/lance/src/index/vector/builder/pipeline.rs)

```
           IvfIndexBuilder<S, Q>
                 │
                 │   S = sub-index type         Q = quantizer
                 │       ┌──────────┐              ┌──────────────┐
                 │       │  FLAT    │              │  Flat        │
                 │       │  HNSW    │              │  PQ          │
                 │       └──────────┘              │  SQ          │
                 │                                 │  RaBitQ      │
                 │                                 └──────────────┘
                 │
                 │  The eight exposed variants pick specific (S, Q):
                 │
                 │    IVF_FLAT       (Flat, Flat)
                 │    IVF_SQ         (Flat, SQ)
                 │    IVF_PQ         (Flat, PQ)
                 │    IVF_RQ         (Flat, RaBitQ)
                 │    IVF_HNSW_FLAT  (HNSW, Flat)
                 │    IVF_HNSW_SQ    (HNSW, SQ)
                 │    IVF_HNSW_PQ    (HNSW, PQ)
                 │    IVF_HNSW_RQ    (HNSW, RaBitQ)
                 ▼
                                   IVF Partitions
                                        │
               ┌────────────────────────┼───────────────────────┐
               ▼                        ▼                       ▼
          partition 0               partition 1           partition k-1
          ┌───────────────┐         ┌───────────────┐     ┌───────────────┐
          │ Sub-index S   │         │ Sub-index S   │     │ Sub-index S   │
          │ (Flat/HNSW)   │         │ (Flat/HNSW)   │ ... │ (Flat/HNSW)   │
          │ over codes Q  │         │ over codes Q  │     │ over codes Q  │
          └───────────────┘         └───────────────┘     └───────────────┘
```

## 8. Distance metrics and SIMD

**`DistanceType`** enum — `rust/lance-linalg/src/distance.rs`:

| Variant | Arrow types with kernels | Typical use |
|---|---|---|
| `L2` | f16, bf16, f32, f64, i8, u8 | default for text/image embeddings |
| `Cosine` | f16, bf16, f32, f64, i8, u8 | on non-normalized vectors |
| `Dot` | f16, bf16, f32, f64, i8, u8 | when vectors are unit-normalized |
| `Hamming` | u8 | binary source vectors; not an IVF_RQ build metric |

Flat search and exact refinement treat a null component in a valid
Float16, Float32, Float64, Int8 or UInt8 vector as zero. For example,
`[1, null]` has squared L2 distance zero from `[1, 0]`, regardless of
the bytes under the null bitmap. A null vector has no distance. Training
samples exclude vectors with null components. A cosine build normalizes
before it filters non-finite vectors and counts a null component as zero,
so it indexes the vector with zero in that slot. A vector with no other
nonzero component normalizes to NaN and is left out. [Arrow distance dispatch](../../rust/lance-linalg/src/distance/arrow.rs) · [Training sampler](../../rust/lance/src/index/vector/utils.rs) · [Normalization](../../rust/lance-linalg/src/kernels.rs)

Kernels live per metric in `rust/lance-linalg/src/distance/{l2, cosine, dot,
hamming}.rs`, with the Rust bf16 and Int8 kernels in `distance/{bf16,
int8}.rs`, and per element type in `rust/lance-linalg/src/simd/`. On
`x86_64`, runtime dispatch selects supported AVX/AVX2/FMA/AVX-512 tiers and
scalar fallbacks within the compiled binary's baseline. Published Python wheels
retain a Haswell baseline (`python/.cargo/config.toml`; `CONTRIBUTING.md`), so
pre-Haswell CPUs require a source build targeting a compatible baseline.
Runtime dispatch does not make those wheels portable to older CPUs. Other
paths include `aarch64` NEON and `loongarch64`.

Flat, PQ and SQ storage use the shared CPU `Dispatch` mechanism to select
their pairwise scorers. [CPU dispatch](../../rust/lance-core/src/utils/cpu/dispatch.rs) · [PQ pairwise kernels](../../rust/lance-index/src/vector/pq/pairwise.rs)

Lance selects f32/f64 L2/Dot and Hamming kernels once and fills batches through
`l2_distance_batch_into`, `dot_distance_batch_into`, and
`hamming_distance_batch_into`, avoiding per-distance dispatch and intermediate
allocations. The f16/bf16 kernels, compiled C objects alongside Rust F16C,
AVX2 and NEON implementations, are also selected once from the detected host
features. [Half-precision dispatch](../../rust/lance-linalg/src/distance.rs)

On little-endian `aarch64`, NEON batch kernels handle four rows at a time
for Float32 squared L2 and Dot, and for Float32 cosine at dimensions 8
and 16. Float16 cosine also has a NEON batch path.
For a transposed Float32 target matrix, the prepared L2 kernel keeps up to
64 target sums in registers across dimensions. It multiplies and adds
separately to match the portable kernel's rounding.
[L2 kernels](../../rust/lance-linalg/src/distance/l2.rs) · [Dot kernels](../../rust/lance-linalg/src/distance/dot.rs) · [Cosine kernels](../../rust/lance-linalg/src/distance/cosine.rs)

For `IVF_HNSW_FLAT` builds on AVX-512F hosts, the Float32 pairwise L2
kernel uses four accumulators for vectors with at least 64 coordinates.
Queries keep the standard search kernel. [Build-time L2](../../rust/lance-linalg/src/distance/l2.rs)

For exact multivector cosine scoring, the CPU reuses each document token's
norm across query tokens. Its tiled kernels preserve the results of the
host's pairwise cosine kernel, including tie ordering. Each query token
takes its minimum over defined distances. A zero document token can be
skipped, so a document with other matching tokens can still rank. An
all-zero document has no defined cosine score. [Exact multivector cosine](../../rust/lance-linalg/src/distance/cosine_multivec.rs)

Python's `IndicesBuilder.train_ivf` can train centroids with Torch on CUDA
or MPS over a whole dataset. When assigning rows with preset centroids,
Torch's `KMeans.transform` moves the centroids to the input tensor's device
if needed. [Torch assignment](../../python/python/lance/torch/kmeans.py)

For cuVS, `prepare_global_ivf_pq` trains the
centroids and PQ codebook together. The optional `pylance-cuvs` backend can
also encode rows for a whole-dataset V3 `IVF_PQ` build through
`dataset.create_index(..., accelerator="cuvs")`. Its `cuvs_batch_size`
defaults to 131,072 rows per encoding batch. Training and encoding use the
same branch URI and numeric snapshot. Lance checks the initiating
handle, finalizes the temporary partition artifact with the returned model,
and removes the scratch directory. The resulting segment can be searched on
CPU. [Training entry points](../../python/python/lance/indices/builder.py) · [cuVS adapter](../../python/python/lance/cuvs.py) · [Native finalization](../../python/python/lance/dataset.py)

---

## 9. The build pipeline in detail

Happens when the user calls `dataset.create_index(column="embedding",
index_type="IVF_HNSW_PQ", num_partitions=…, num_sub_vectors=…, …)`.

```
 Phase    What runs                                        Where
 ─────    ────────────────────────────────────             ──────────────────────────────
 (a)      Sample IVF training rows if training centroids    lance/src/index/vector/ivf.rs
 (b)      Train centroids or load the supplied model        lance/src/index/vector/ivf.rs
 (c)      Train/load quantizer (PQ / SQ / RQ)
             • sample the selected source fragments for training
             • skip this scan when a PQ codebook is supplied
             • use IVF residuals for L2/Cosine PQ training
             • per-sub-vector k-means (for PQ)              lance-index/src/vector/pq/builder.rs
 (d)      Assign rows to centroids and encode their codes   IVF/quantizer transforms
 (e)      Shuffle encoded rows by partition                lance-index/src/vector/v3/shuffler.rs
 (f)      Read each partition's shuffled codes
 (g)      Build sub-index per partition
             • Flat: just store codes contiguously
             • HNSW: insert codes layer by layer with
               ef_construction beam search                  lance-index/src/vector/hnsw/builder.rs
 (h)      Write a physical segment under _indices/<uuid>/    lance-file / lance-index storage
 (i)      Commit new Manifest w/ IndexMetadata +
             fragment_bitmap of covered fragments           lance-table::format::manifest
```

The new manifest lists the segment. An ordinary full-table query flat-scans
fragments appended after the build. [Unindexed fragments at query time](03-index-on-disk-and-search.md#5-unindexed-fragments-the-delta-at-query-time)

By default a segment's auxiliary file identifies each vector by row ID in
`_rowid`. On a dataset with stable row IDs, the test-only setting
`lance.vector_index.row_addr_domain=true` lets fresh V3 builds store physical
addresses in `_rowaddr` and stamp index version 4 for every subtype. Builds
using precomputed partitions, shuffle buffers or a partition artifact still
store row IDs. Optimization preserves the domain of the segments it extends.
Search translates address-based hits back to row IDs. [Identity domain](../../rust/lance/src/index/vector.rs)

The shared pipeline resolves the final centroids and any rows to reassign
before quantization. During a split or join, the partition writer can reuse
unaffected codes and graph structure. It excludes reassigned rows from all
old partitions before incorporating their new codes. The default two-file
shuffle writes its data and offsets files through the dataset session's spill
store, so that store's quota applies to them. For a whole-dataset
V3 `IVF_PQ` build, a partition artifact can supply already shuffled,
row-major codes at stage (f). [IVF build stages](../../rust/lance/src/index/vector/builder/pipeline.rs) · [Shuffler](../../rust/lance-index/src/vector/v3/shuffler.rs) · [Partition artifacts](../../rust/lance/src/index/vector/partition_artifact.rs)

For a fresh CPU IVF-PQ build training Lloyd centroids on a supported
fixed-size-list column, Lance can switch to streaming when the estimated
sample exceeds one eighth of the effective memory limit. PQ training sizes
its own sample using the working element width, including any widening.
Under a cgroup limit below 2 GiB it trains one subvector at a time and
reduces shuffle and partition-build concurrency. Fresh HNSW builds also
limit concurrent partition graphs because each graph uses parallelism
internally. [IVF sampling](../../rust/lance/src/index/vector/ivf.rs) · [PQ training](../../rust/lance-index/src/vector/pq/builder.rs) · [Partition build limits](../../rust/lance/src/index/vector/builder.rs)

Python builds with a `progress_callback` wait for each stage-start callback
to return before continuing. An exception there stops the build before
publication. If a callback error first arrives in the final drain, Python
logs it and returns the completed operation's result. [Progress dispatcher](../../python/src/dataset.rs) · [Final drain](../../python/src/executor.rs)

Whole-table creation counts trainable vectors. Rows containing only nulls
or empty multivector lists contribute none. Learning IVF centroids or SQ
bounds requires at least one vector. Training a PQ codebook requires
`2^num_bits` vectors. Below the applicable minimum, Lance can persist a
**definition-only index** with empty coverage. Queries use flat search and
optimization can train the index once enough vectors arrive. A build that
would discard supplied IVF centroids returns an error. Fragment-subset
workers must satisfy their own training requirements. [Index creation](../../rust/lance/src/index/create.rs) · [Training minimum](../../rust/lance/src/index/vector.rs)

A standalone vector segment can be trained over an explicit fragment subset.
Independently trained subset segments generally have different IVF centroids
or quantizer state and should remain separate physical segments. Distributed
segments intended for a later merge must reuse the same precomputed model
state. The creation merger validates IVF/PQ/RQ compatibility and compares SQ
dimension, bit width, and learned bounds. Independently trained SQ segments
generally fail that equality check and should remain separate. Rust and Java
workers can share one SQ model instead. The optimizer also compares complete
quantizer metadata. See
[`05-distributed-vector-index-creation.md`](05-distributed-vector-index-creation.md)
for the full distributed protocol and compatibility matrix.

### Experimental PCA primitives

Rust provides experimental `PcaModel` / `PcaParams` in
`rust/lance-index/src/vector/pca.rs`, a `PcaTransformer` for build batches,
and `PreTransformIndex` in `vector/pretransform.rs` for query projection.
The decorator transforms queries once at outer entry points and rejects
distance-range queries. Model serialization is experimental.

These are Rust building blocks, not another `IndexType` or a dataset-level
PCA creation option in Python/Java at this baseline. Do not assume ordinary
`create_index` automatically trains, persists, or reloads PCA for an IVF index.

### Multivector search: WARP

For late-interaction columns containing multiple vectors per row, WARP searches
supported IVF_FLAT/PQ/SQ/RQ segments, scores all tokens in the selected
partitions, and imputes missing token similarities from centroids. It is a
query algorithm over existing index types, not another persisted `IndexType`.
HNSW and legacy IVF-PQ segments use the XTR path instead. WARP defaults to 32
partitions per query token without late expansion. It ranks cosine probes by
squared L2 distance from the normalized token to each centroid, matching
build-time assignment. Centroids can have different norms. WARP uses
centroid similarities to impute missing token scores. A nonzero default
imputation rank uses unprobed partitions. An explicit `warp_imputation_rank`
uses the full partition population. [WARP execution](../../rust/lance/src/io/exec/knn/warp.rs)

To select the top documents, WARP groups row IDs into buckets and accumulates
each document's scores in query-token order. Sparse inputs that exceed the
bucket or descriptor budget use a sorted merge with the same scores and tie
ordering. [WARP reduction](../../rust/lance-index/src/vector/warp.rs)

XTR searches once per query token. For cosine queries on `IVF_HNSW_PQ`
and `IVF_HNSW_SQ`, the scanner halves squared L2 distances on normalized
vectors before combining token scores. The probe stopping rule and the
per-token candidate limit count distinct documents. When a prefilter
allows at most `k` rows, the executor fetches and scores eligible rows
missed by the probes for each query token. Several hits from one document
therefore cannot crowd out another matching document.
[Filtered HNSW tests](../../rust/lance/src/index/vector/ivf/v2/tests/multivector_filter_tests.rs)

`MultivectorScoringExec` reads each token's candidates closest first, so
the plan rescales distances below the sort that feeds it. It keeps the best
match per document for each query token and fills missing matches with that
token's worst returned similarity, or zero for an empty result. Range bounds apply to document scores, with
an inclusive lower bound and an exclusive upper bound. With exact refinement,
both XTR and WARP leave the upper bound to the exact scoring stage.
[Token search](../../rust/lance/src/dataset/scanner/vector.rs) · [Document scoring](../../rust/lance/src/io/exec/knn.rs)

When the Rust builder chooses a partition count for a multivector column,
it estimates the total number of child vectors. Sampling and shuffle reads
use byte budgets, and the shuffle can transform an oversized row in slices.
For a sliced or nullable column, Lance flattens only vectors belonging to
visible, non-null parent rows. A partition split removes reshuffled rows
from their old partitions, including their tokens in otherwise unaffected
partitions. This keeps a token from being searched twice after optimization.

---

## 10. Source map

| Concern | Path |
|---|---|
| Top-level `IndexType` enum | `rust/lance-index-core/src/lib.rs` |
| IVF build entry point and shared pipeline | `rust/lance/src/index/vector/builder.rs`, `rust/lance/src/index/vector/builder/pipeline.rs` |
| External IVF-PQ partition input | `rust/lance/src/index/vector/partition_artifact.rs`, [Python and Java writers](05-distributed-vector-index-creation.md#whole-dataset-ivf-pq-artifacts), `python/python/lance/cuvs.py` |
| Logical vector index | `rust/lance/src/index/vector.rs` |
| IVF model | `rust/lance-index/src/vector/ivf/storage.rs` |
| IVF build params | `rust/lance-index/src/vector/ivf/builder.rs` |
| PQ | `rust/lance-index/src/vector/pq.rs` (+ `pq/builder.rs`, `pq/distance.rs`, `pq/storage.rs`) |
| SQ | `rust/lance-index/src/vector/sq.rs` (+ `sq/builder.rs`, `sq/storage.rs`) |
| HNSW builder | `rust/lance-index/src/vector/hnsw/builder.rs` |
| Current IVF/HNSW composite | `rust/lance/src/index/vector/ivf/v2.rs` |
| RaBitQ / BQ | `rust/lance-index/src/vector/bq/builder.rs` (+ `bq/rotation.rs`) |
| k-means | `rust/lance-index/src/vector/kmeans.rs` |
| Dataset/sample IVF training | `rust/lance/src/index/vector/ivf.rs` |
| Experimental PCA / query decorator | `rust/lance-index/src/vector/pca.rs`, `rust/lance-index/src/vector/pretransform.rs` |
| WARP multivector search | `rust/lance-index/src/vector/warp.rs`, `rust/lance/src/io/exec/knn/warp.rs` |
| Distributed optimization stages | `rust/lance/src/index/optimize.rs` |
| Shuffler | `rust/lance-index/src/vector/v3/shuffler.rs` |
| `IvfSubIndex` trait | `rust/lance-index/src/vector/v3/subindex.rs` |
| Distance enum + kernels | `rust/lance-linalg/src/distance.rs` (+ `distance/*.rs`) |
| SIMD | `rust/lance-linalg/src/simd.rs` (+ `simd/*.rs`) |

For probe selection, exact refinement, and scoring from stored RQ or SQ codes, see
[index files and search](03-index-on-disk-and-search.md).
