# Lance — Vector Storage Deep Dive

These notes describe `main` at `3e2348aefc0ffe3fec355a2fdf4e339055f3741e` (2026-12-23), workspace `17.0.0-beta.4`.

**Scope.** How embedding vectors become bytes on disk — from Arrow schema
through to the pages of a `.lance` file. For the files built from those vectors,
see [index files and search](03-index-on-disk-and-search.md).

**Audience.** Contributors who touch write paths, encoders, or schema handling.

---

## 1. The Arrow type of a vector column

Lance represents an embedding as `FixedSizeList<T>` where `T` is a numeric
primitive. There is no bespoke Lance-level "vector type" — Lance leans on
Arrow.

```
             FixedSizeList<T>
             ┌────────────────────────────┐
             │ list_size: i32  (= D)      │   dimension of the embedding
             │ child: Field {             │
             │   name: "item",            │   <-- conventional child name
             │   data_type: T,            │   <-- usually Float32
             │   nullable: bool           │
             │ }                          │
             └────────────────────────────┘
```

**Supported `T` for vector columns** (as exercised by encoders and distance
kernels):

| Element type | Bytes / value | Notes |
|---|---|---|
| `Float32` (`f32`) | 4 | Used by the L2, cosine and dot distance kernels. |
| `Float16` (`f16`) | 2 | Stored as half precision. Distance dispatch selects among the kernels compiled for the build and supported by the host. |
| `BFloat16` (`bf16`) | 2 | Lance represents this as an Arrow extension over two-byte fixed-size binary. [Arrow extension](../../rust/lance-arrow/src/bfloat16.rs) |
| `Int8` (`i8`) | 1 | Flat search supports L2, cosine and Dot. PQ indices accept L2 and RaBitQ indices accept L2 or Dot, with or without HNSW. |
| `UInt8` (`u8`) | 1 | Hamming, L2, cosine and Dot kernels exist. Binary index builds require Hamming with IVF_FLAT or IVF_HNSW_FLAT. |
| `Float64` (`f64`) | 8 | Rare for embeddings; has SQ/distance kernels (commit `c913ff8f`). |

The column retains the element type supplied at write time. PQ, SQ and
RaBitQ store their codes in a separate index and leave the source vectors
available for exact scoring. [Index build requirements](02-vector-indices.md#1-the-index-type-taxonomy)

Python's `lance.vector.vec_to_table` can infer the width from a NumPy matrix
with shape `(0, D)`. A worker whose filter selects no rows can still return
an empty table with the same `FixedSizeList<Float32, D>` vector type. Any
other empty input raises `ValueError` unless the caller passes `ndim`.
[Vector conversion](../../python/python/lance/vector.py)

**Primitive-type validation.** `FixedSizeList<primitive>` is detected as
"primitive" (and therefore takes the fast encoder path) by
`PrimitiveFieldEncoding::is_primitive_type` in
`rust/lance-encoding/src/encoder/structural.rs`. The exact-format strategy in
`rust/lance-file/src/versions/v2_2/mod.rs` composes this mechanism. For complex
children of type `Struct`, Lance uses
`FixedSizeListStructuralEncoder` in
`rust/lance-encoding/src/encodings/logical/fixed_size_list.rs`.

For a sliced vector array, Python's `lance.arrow.cast` preserves the visible
row range and the parent null mask when converting element types. A null
list can mask null child slots even when the schema declares the child
non-nullable. The structural writer preserves that mask for primitive and
struct children, including sliced primitive vectors. Visible children still
follow the declared nullability. [Cast implementation](../../python/python/lance/arrow.py) · [Writer tests](../../rust/lance-file/src/writer_tests.rs)

For `FixedSizeList<Struct>`, a cast of one child can leave its siblings in
another file. Lance matches the list widths and merges the projected fields
at each item position. The two files can hold different placeholders for a
deleted row, so the reader aligns those slots before combining the children.
[Child casts](../../rust/lance/src/dataset/schema_evolution.rs) · [Deleted slots](../../rust/lance-table/src/utils/stream.rs) · [Arrow merge](../../rust/lance-arrow/src/lib.rs)

---

## 2. On-disk layout of a single `.lance` data file (v2.x)

The Lance v2 file format writes data pages and out-of-line buffers first, then
global buffers, per-column metadata, two offset tables, and a 40-byte footer.

```
  offset 0 ─▶ ┌────────────────────────────────────────────────────┐
              │                                                    │
              │                   DATA PAGES                       │
              │  ┌──────────────────────────────────────────────┐  │
              │  │ page 0 (col A)                               │  │
              │  │  ├─ rep/def levels (null metadata)           │  │
              │  │  └─ encoded values (Value/BSS/codec as selected) │  │
              │  ├──────────────────────────────────────────────┤  │
              │  │ page 1 (col B)                               │  │
              │  │  ...                                         │  │
              │  ├──────────────────────────────────────────────┤  │
              │  │ page N (col A, chunk 2)                      │  │
              │  └──────────────────────────────────────────────┘  │
              │  Each page is 64-byte aligned (PAGE_BUFFER_ALIGNMENT│
              │  in lance-file/src/writer.rs).                     │
              │                                                    │
              ├────────────────────────────────────────────────────┤
              │              GLOBAL BUFFERS                        │
              │   shared artifacts (schema, statistics, or index   │
              │   metadata/codebooks in index files)               │
              │                                                    │
              ├────────────────────────────────────────────────────┤
              │            COLUMN METADATA (protobuf)              │
              │   page locations, encodings, and buffer refs       │
              │                                                    │
              ├────────────────────────────────────────────────────┤
              │  CMO TABLE   (column-metadata offsets)             │
              │  GBO TABLE   (global-buffer offsets)               │
              ├────────────────────────────────────────────────────┤
              │  FOOTER (fixed size, 40 bytes)                     │
              │  [meta_start | CMO | GBO | counts | ver | "LANC"] │
              └────────────────────────────────────────────────────┘
```

- **Footer magic** is `LANC` (`MAGIC` in `rust/lance-file/src/format.rs`). The
  preceding fields are three `u64` offsets, two `u32` counts, and two `u16`
  version numbers.
- **Version discrimination** (`rust/lance-file/src/version.rs`):

  | Footer `(major, minor)` | Exact persisted identity |
  |---|---|
  | `(0, 0..=2)` | `ConcreteFileVersion::V1` |
  | `(0, 3)` or `(2, 0)` | `ConcreteFileVersion::V2_0` |
  | `(2, 1)` | `ConcreteFileVersion::V2_1` |
  | `(2, 2)` | `ConcreteFileVersion::V2_2` *(current default)* |
  | `(2, 3)` | `ConcreteFileVersion::V2_3` *(opt-in)* |

  `ConcreteFileVersion` represents only an exact identity read from a manifest,
  `DataFile`, or footer; it deliberately has no ordering and cannot represent
  selector aliases. Each wire location has its own codec. In particular, V2.0
  standard footers encode `(0, 3)`, embedded/mini-Lance footers encode `(2, 0)`,
  and new `DataFile` metadata encodes `(2, 0)`; readers retain both historical
  numeric forms. Manifest strings accept only canonical exact values such as
  `"2.0"`. The public `LanceFileVersion` selector
  (also in `rust/lance-file/src/version.rs`) additionally accepts `legacy`, `0.3`,
  `stable`, and `next`. `Stable` resolves to `V2_2`; `Next` resolves to `V2_3`.
  New datasets use `Stable`. The format specification
  (`docs/src/format/file/versioning.md`) lists 2.3 without an unstable label,
  so its Planar page encoding is a compatibility contract. The library
  nonetheless reports `V2_3` as unstable through
  `ConcreteFileVersion::is_unstable`, and its 2.3 writer logs a warning to
  that effect. Exact persisted metadata always uses canonical values rather
  than selector aliases.

  Upgrading the library does not change an existing dataset's write format.
  Compaction can request an exact V2 output version with
  `data_storage_version`; that rewrites selected files without changing the
  manifest's default write version.

- **Global buffer placement.** A 2.1 or later writer can stream a large
  64-byte-aligned global buffer into the page region in chunks. It can also
  place small global buffers after the file descriptor, inside the metadata
  tail. `RawSectionReader` can open such a file with one tail read and hand
  the column metadata it fetched to a file reader for columns in the same
  file. [Raw section reader](../../rust/lance-file/src/raw_section.rs)

- Stable `V2_1` and `V2_2` use **dense structural encoding**. `V2_3` composes
  separate structure and value planes through the shared encoder machinery
  (see below). `V2_0` uses its older, non-structural strategy
  under `rust/lance-file/src/versions/v2_0/`. Its writer rejects
  `FixedSizeList<Struct>` because the 2.0 reader cannot project the struct
  children. The frozen legacy-v1 reader and
  wire codecs live separately under `rust/lance-file/src/versions/v1/`.
  New datasets default to 2.2. Explicit legacy creation still reaches the v1
  writer and emits a deprecation warning; it is a frozen compatibility path,
  not a target for new features.

---

## 3. How a `FixedSizeList<Float32, D>` actually encodes

The encoder chosen at write time depends on the child type. For a primitive
child like `Float32`, Lance uses `PrimitiveStructuralEncoder` — *not* the
list-oriented encoder — because the whole `[f32; D]` sequence is just a flat
run of `f32` values with a known stride.

```
Input column:  [[x00, x01, …, x0(D-1)], [x10, x11, …, x1(D-1)], …]     (N rows × D dims)

Flatten (stride=D):
               [ x00  x01  …  x0(D-1)  x10  x11  …  x1(D-1)  … ]       (N·D f32 values)

Current stable format (`Stable` = `V2_2`):

     PrimitiveStructuralEncoder → dense structural pages
       (miniblock or full-zip layout, according to data and encoding metadata)

     FixedSizeList value payloads remain raw in stable 2.1/2.2:
       • miniblocks use ValueEncoder without a value codec
       • full-zip pages store values directly
       • BSS and general-purpose compression do not apply to these blocks

     Not selected for ordinary high-entropy f32 vectors on this stable path:
       • bitpacking  (integer-only; InlineBitpacking)
       • FSST        (variable-length strings)
       • dictionary  (repeated vectors can benefit on the 2.3 Planar path)
```

Byte-Stream-Split (BSS) and general-purpose compression on this stable path
apply to scalar `DataBlock::FixedWidth` blocks, not `FixedSizeList` blocks.
Configuring a codec does not compress the vector payload. Structural metadata
still represents list shape and nulls. See `try_byte_stream_split_miniblock`,
`finalize_miniblock_compressor`, `try_raw_fixed_size_list_miniblock`, and
`try_raw_per_value` in `rust/lance-encoding/src/compression.rs`.

Relevant code:

- Logical encoder: `rust/lance-encoding/src/encodings/logical/primitive/structural_encoder.rs`
  (re-exported by `primitive.rs`); field scheduling/decoding: `primitive/field.rs`.
- BSS physical codec: `rust/lance-encoding/src/encodings/physical/byte_stream_split.rs`
- Exact-format strategy / dispatch: `rust/lance-file/src/versions/v2_2/mod.rs`
  (`FieldStrategy`); shared field builders:
  `rust/lance-encoding/src/encoder/structural.rs` (`PrimitiveFieldEncoding`).
- Compression selection: `rust/lance-file/src/versions/v2_2/compression.rs`;
  shared compressors: `rust/lance-encoding/src/compression.rs`.

**Nulls.** Even though most embedding columns are non-nullable, Lance still
emits **repetition and definition levels** (Dremel-style) when the schema
permits nulls. For non-nullable vector columns the rep/def preamble is
trivial and contributes negligible space.

For sparse lists with nested fixed-size lists, each dimension multiplies
the number of levels a row can contribute. The 2.2 and 2.3 mini-block
writers split large runs of null or empty lists between top-level rows,
keeping each row's items together. [Page splitting](../../rust/lance-encoding/src/repdef.rs) · [Nested list tests](../../rust/lance-file/src/writer_tests.rs)

**All-null inner values.** The format guide records a reader compatibility
exception for full-zip pages where every inner value is null. Readers that
predate the encoder fix cannot decode the corrected layout for those pages.
[File compatibility caveats](../../docs/src/format/file/versioning.md#compatibility-caveats)

**2.3 Planar pages.** Each primitive page uses
`PlanarLayout` from `protos/encodings_v2_3.proto`. Structure and values are
selected independently:

```text
PlanarLayout
+-- structure: dense levels | sparse structural layers
`-- values: chunked | zipped | indexed | constant | none
```

Dense levels and sparse layers describe nesting/nulls. Chunked values use
independently compressed mini-blocks; zipped values support wide items. The
indexed form is for sparse binary/string leaves, not numeric vector columns.
Generic block codecs, including Range, MonotonicDelta, and composed dictionary/RLE
encodings, belong to the 2.3 schema. See
`docs/src/format/file/encoding.md` for the slot/count rules.

For packed structs, the 2.3 writer can store a constant child once per
page. Equal-length string or binary children can use implicit offsets
when this makes the entire packed row fixed-width. [2.3 compression policy](../../rust/lance-file/src/versions/v2_3/compression.rs)

The Planar writer can dictionary-encode repeated byte-aligned fixed-size
vectors as whole items, preserving dimensions, child validity, and exact
floating-point bits. Admission accounts for indices and dictionary storage;
sparse wide pages compare against the materialized payload rather than hidden
null-row bytes. Vector dictionary admission uses cardinality and size-ratio
guards. This lossless data-file compression is separate from index
quantization and is specific to the 2.3 writer.

For variable-width dictionaries such as repeated text alongside embeddings,
`lance-encoding:dict-max-size` defaults to 8 MiB. Fixed-size vector
dictionaries are exempt from that limit. Setting
`lance-encoding:dict-values-compression` to `fsst` lets 2.3 chunked pages
compress variable-width dictionary items as one block when the writer
selects dictionary encoding. [FSST block format](../../docs/src/format/file/encoding.md#fsst)

In 2.3 each fixed-size-list mini-block contains whole list values. A chunk of
`N` vectors of dimension `D` has `N × D` leaf items, with any child validity
bitmaps stored separately. For integer vectors such as token IDs the writer
compares flat storage with bitpacked mini-blocks and row-aligned bitpacking
in zipped pages. Repeated leaves can use RLE, floating-point leaves can use
adaptive lossless floating-point compression (ALP), and configured general
compression can wrap byte-stream-split values. The writer accounts for
framing costs when choosing a codec. `AlpMode::Auto` also uses an entropy
gate. Eligible integer tensors support axis-delta compression. General
compression can run on several CPU workers and writes the same bytes: from
1 MiB for a page of scalar fixed-width values, and from 8 MiB for
fixed-size-list mini-blocks and axis-delta rows. [2.3 fixed-size-list layout](../../docs/src/format/file/encoding.md#fixed-size-list-values) · [2.3 compression policy](../../rust/lance-file/src/versions/v2_3/compression.rs) · [Fan-out thresholds](../../rust/lance-encoding/src/encodings/physical/block.rs)

With no compression configured, the 2.3 writer can choose byte stream split
with LZ4 for `Float32` and `Float64` vectors on its own. This applies to
rows of at most 32 KiB in a page holding at least 64 KiB of values, unless
`lance-encoding:bss` is `off`. The writer first compresses up to 32 KiB of
sample chunks and goes on only when they shrink by at least 20%. It tries
this codec when RLE and ALP produce no candidate, and keeps it when the
page costs at most 85% of flat storage. Low-precision or structured values
qualify, and full-precision values stay flat. [Default float split](../../rust/lance-encoding/src/encodings/physical/fixed_size_list/miniblock.rs)

The 2.3 writer can also apply shifted bitpacking to fixed-size-list leaves
of 16-, 32- or 64-bit width. When every valid value in a page has zero low
bits, it packs the window of used bits and the reader restores the exact
bit pattern. The writer considers this with no compression configured and
ALP not forced on, when the window drops at least one eighth of each word.
An embedding widened from half precision to `Float32` keeps 16 or 19 of 32
bits. A window of at most three quarters of the word skips the default
float split trial. Zipped pages keep a constant row stride. With `lz4` or
`zstd` configured, `Float16` and `bfloat16` vectors can use a 16-bit byte
stream split. [Shifted bitpacking](../../docs/src/format/file/encoding.md#shifted-bitpacking) · [Window selection](../../rust/lance-encoding/src/encodings/physical/shifted_bitpacking.rs)

For dense repeated data, 2.3 can also compress the mini-block repetition
index. It records where rows end or continue across chunk boundaries, so a
reader can locate a selected row without decoding the preceding vectors.
The writer can group small chunk metadata and repetition-index buffers near
the end of the file so that the reader can fetch them together. When more
batches follow a flush at a partition boundary, it writes those buffers
inline, so each partition of a colocated index file stays contiguous. It also
clusters small FullZip repetition indices. A partial read can prefetch
neighboring indices for later takes. Reads using a session memory budget
load them on demand.
[Dense chunk levels and repetition index](../../docs/src/format/file/encoding.md#dense-chunk-levels-and-repetition-index)

**Opt-in pcodec** is implemented for 2.3 mini-blocks of integer,
floating-point, temporal and `Decimal128`/`Decimal256` values, including
fixed-size vectors of them. Set field metadata
`lance-encoding:compression` to `pcodec`; `lance-encoding:compression-level`
accepts 0–12. The `pcodec` Cargo feature is enabled by default in
`lance-encoding`; builds without it return `NotSupported`. Unsupported element
types are rejected, and fixed-size-list pages with null inner items fall back
to uncompressed values. Dictionary/structural auxiliary buffers keep their
own codec selection. The implementation is in
`rust/lance-encoding/src/encodings/physical/pcodec.rs` and is composed by
`rust/lance-file/src/versions/v2_3/compression.rs`; it does not extend stable
2.1/2.2 vector encoding.

For an existing field, metadata updates must preserve the exact values of
`packed`, `lance-encoding:packed` and `lance-encoding:blob`, and the Arrow
extension name when either schema identifies a Blob v2 field. A staged
writer may still publish files encoded under the original schema.
The packed keys take effect on struct fields only. A list, fixed-size list
or map carrying one keeps a column per child, for writers and readers alike.
[Field metadata validation](../../rust/lance-table/src/transaction/validate.rs) · [Packed field check](../../rust/lance-core/src/datatypes/field.rs)

**Size estimate.** Before any compression:

```
  raw_bytes_per_vector = D × sizeof(T)
  raw_dataset_bytes    = N × D × sizeof(T)
```

A 768-dimensional Float32 vector has a 3,072-byte value payload. The same
dimension stored as Float16 takes 1,536 bytes, before structural metadata.

---

## 4. Where a vector column sits in the fragment/file hierarchy

```
 Dataset
  └─ Fragment fragId=7
      ├─ DataFile  path="a1b2….lance"   fields=[0, 1, 2]          ◀── e.g. id, text, vector
      │   ├─ column 0  (id: int64)     pages …
      │   ├─ column 1  (text: string)  pages …
      │   └─ column 2  (vector: FSL<f32,768>)  pages …            ◀── vectors live INLINE
      ├─ Overlay DataFile + coverage bitmap (optional sparse updates)
      └─ DeletionVector    (absent unless rows have been deleted)
```

Notes:

- In v2, **all columns of a fragment are typically stored in a single `.lance`
  file** (one `DataFile`). Multi-file fragments are supported (for wide schemas
  or late-added columns), but a freshly-written dataset usually has one.
- **Late column addition** (a common ML pattern: add an `embedding` column to
  an existing dataset) does produce *additional* `DataFile`s per fragment.
  Each new column group is another `(uuid).lance` file referenced by the same
  `Fragment`.
- A `compact_files` run with `max_data_files_per_fragment` set can repack
  eligible base files in one fragment. Repacking an embedding with other
  columns preserves row offsets, deletions, overlays and existing index coverage.
  The planner schedules repacks for fragments left over after row rewrites. [Compaction planning](../../rust/lance-table-runtime/src/optimize/planning.rs)
- Sparse updates may append a `DataOverlayFile`, whose coverage bitmap maps
  physical row offsets to rank-ordered values. V2 files support unequal
  column lengths so different overlay fields can cover different row sets.
- Vectors live in ordinary fixed-width numeric data pages, whether supplied by
  a base file or an overlay. The blob encoding is for variable-length binary
  such as images and audio, not fixed-size numeric lists.

`DataFile` struct — `rust/lance-table/src/format/fragment.rs`:

```
pub struct DataFile {
    pub path: String,                         // "<uuid>.lance" (resolved under data/)
    pub fields: Arc<[i32]>,                   // global field IDs this file holds (Arc-shared across fragments)
    pub column_indices: Arc<[i32]>,           // mapping field_id → column idx in file
    pub file_major_version: u32,              // canonical exact-version major
    pub file_minor_version: u32,              // canonical exact-version minor
    pub file_size_bytes: CachedFileSize,      // cached file size in bytes, if known
    pub file_metadata_size_bytes: Option<NonZero<u64>>, // advisory metadata suffix size
    pub base_id: Option<u32>,                 // set when the file lives outside the dataset root
}
```

`DataFile::file_version()` validates this numeric pair and returns a
`ConcreteFileVersion`; callers should not infer capabilities from numeric
ordering.

The metadata-size hint spans global buffer 0 (the file descriptor) through
EOF, allowing an appropriately sized tail read. The footer remains
authoritative; an absent hint retains the footer-directed open path.

`Fragment` (same file) holds base `Vec<DataFile>`, overlay
`Vec<DataOverlayFile>`, and an optional deletion vector.

---

## 5. Walking the write path for a vector column

This Python writer accepts Arrow batches with an `id` and a 768-dimensional
`embedding` column.

```python
import lance
import pyarrow as pa


def write_embeddings(batches, uri):
    schema = pa.schema([
        pa.field("id", pa.int64()),
        pa.field("embedding", pa.list_(pa.float32(), 768)),
    ])
    return lance.write_dataset(batches, uri, schema=schema)
```

Call chain (Rust side):

```
  python/src/dataset/write.rs (PyO3 write adapter)
        │
        ▼
  rust/lance/src/dataset.rs
        │   Dataset::write → InsertBuilder::execute_stream
        ▼
  rust/lance-table-runtime/src/write/insert.rs
        │   prepare the stream and transaction
        ▼
  rust/lance-table-runtime/src/write/fragments.rs + write/file.rs
        │   write_fragments → open_writer → create_current_file_writer
        ▼
  rust/lance-file/src/versions/mod.rs
        │   create_writer → FileWriter with the exact Writer variant
        ▼
  rust/lance-file/src/versions/v2_2/writer.rs
        │   Writer::write_batch → ensure_initialized
        │   → shared structural writer / BatchEncoder
        ▼
  rust/lance-file/src/versions/v2_2/mod.rs
        │   FieldStrategy::create_field_encoder
        │   → PrimitiveFieldEncoding::try_create
        │     (lance-encoding/src/encoder/structural.rs)
        │   FixedSizeList<primitive> → PrimitiveStructuralEncoder
        ▼
  rust/lance-encoding/src/encodings/logical/primitive.rs
        │   re-exports primitive/structural_encoder.rs
        │   Structural page pipeline:
        │     1. collect flattened values
        │     2. select page layout and value compression
        │     3. emit EncodedPage (buffers + PageEncoding protobuf)
        ▼
  rust/lance-file/src/writer/structural.rs + exact Writer
        │   write each page buffer
        │   append global buffers, column metadata, CMO/GBO tables
        │   write 40-byte footer
        ▼
  rust/lance-io/src/object_store.rs
        │   ObjectWriter / object-store abstraction (S3/GCS/Azure/local)
        ▼
  bytes on disk
```

Once the files close, a regular write builds a `Transaction` and publishes
it through the commit builder. For distributed writes, Rust's
`InsertBuilder::write_uncommitted_fragments_stream` returns `WrittenFragments`
so the publisher can choose outputs from several workers before assembling
the transaction. Use `execute_uncommitted_stream` when the worker should
build the transaction itself. [Rust insert API](../../rust/lance/src/dataset/write/insert.rs) · [Runtime insert builder](../../rust/lance-table-runtime/src/write/insert.rs)

With `WriteParams::overlap_data_manifest_write`, an append to an existing
table uploads a single-PUT data file in the background while the commit
catches up and prepares the manifest, and publishes only after the upload
succeeds. Python's `n_jobs` of two or more, for an in-memory `pyarrow.Table`
with `mode="overwrite"`, writes contiguous row ranges concurrently and
commits them as one version. [Write parameters](../../rust/lance-table-runtime/src/write/params.rs) · [Python writer](../../python/python/lance/dataset.py)

For a staged data file part, Rust's
`Dataset::write_data_file_part_with_file_writer_options` accepts the encoder
cache budget (`FileWriterOptions::data_cache_bytes`) at write time. The part
retains its encoded pages until concatenation, so a job staging several parts
must account for each of them. [Part writer](../../rust/lance-table-runtime/src/write/parts.rs)

---

## 6. Reading a vector column back

In Rust, `Dataset::scan()` creates a scanner. Its projection selects the
embedding field, and `try_into_stream()` returns batches of matching rows.
[Dataset API](../../rust/lance/src/dataset.rs)

Reader dispatch (simplified):

```
  rust/lance/src/dataset/scanner/source.rs
        │   plans FilteredReadExec for current-format scans
        ▼
  rust/lance/src/io/exec/filtered_read.rs
        │   filtered row stream and per-fragment reads
        ▼
  rust/lance-table-runtime/src/fragment/
        │   open the projected files and read selected rows
        ▼
  rust/lance-file/src/reader.rs
        │   FileReader / ProjectedFileReader hold a DecodeEngine
        │   → exact-version ReadProjection prepares column metadata
        │   → DecodeEngine::read_range
        ▼
  rust/lance-encoding/src/decoder.rs
        │   schedule_and_decode
        │   → StructuralPrimitiveFieldScheduler
        │   → StructuralPrimitiveFieldDecoder
        │     (encodings/logical/primitive/field.rs, for FSL<primitive>)
        │   → decode the selected value/BSS/compression pipeline
        ▼
  Arrow FixedSizeListArray → emitted in the RecordBatch stream
```

`LanceScanExec` in `io/exec/scan.rs` serves V1 and selected special paths;
it is not the ordinary current-format scan node.

For sparse physical selections, including overlay replay and imported
selections, the reader intersects the requested offsets with live rows in
windows of up to 65,536 physical rows. It can read just the relevant parts
of spilled row-ID and row-version sequences. In Python,
`fragment.deletion_vector()` exposes deleted offsets within the fragment,
including inline deletions, or returns `None` if there is no deletion vector.
[Read windows](../../rust/lance/src/io/exec/filtered_read/physical_windows.rs) · [Row lineage](../../rust/lance-table-runtime/src/fragment/reader/lineage.rs) · [Python fragment API](../../python/python/lance/fragment.py)

A worker with a pinned manifest and `TableStorage` can construct
`FragmentReadContext::from_manifest` and call `lance_table_runtime::scan_fragments`
directly. The runtime applies deletions and overlays and can project system
columns. With a manifest, `_rowoffset` counts rows in table order even for
a subset of fragments. A standalone context built with
`FragmentReadContext::new` counts across the supplied fragments in order.
[Fragment scan](../../rust/lance-table-runtime/src/fragment/read_context.rs)

1. **Takes and scans.** Rust's `Dataset::take` accepts logical row positions.
   `Dataset::take_rows` accepts row IDs. Both can project just the vector
   column and read the selected ranges in the relevant fragments. In Python,
   pass a scan's `_rowid` column directly to `take_row_ids` on the same
   snapshot. The binding reads integer Arrow arrays and chunked arrays from
   their buffers, preserving the requested order and duplicate IDs.
   `take_row_addrs` accepts a `_rowaddr` column the same way, through Rust's
   `Dataset::take_by_addresses_builder`. If a caller needs one result per
   input position, `missing_row_policy="error"` raises `ValueError` on a
   deleted or unknown ID. The Rust equivalent is
   `TakeBuilder::with_missing_row_policy(MissingRowPolicy::Error)`.
   [Take API](../../rust/lance/src/dataset.rs) · [Python row-ID conversion](../../python/src/rowids.rs)
2. **I/O scheduler.** The standard scheduler coalesces adjacent byte ranges
   before dispatch. Dropping a request cancels its queued reads. Dispatched
   reads can finish in the background and retain reservations until their
   buffers are released. The `memory://` and `shared-memory://` stores use
   the lite scheduler by default. [Read scheduling](../../rust/lance-io/src/scheduler.rs)
3. **Read memory.** Rust's `Session::with_read_memory_limit(bytes)`, or
   `read_memory_limit` on Python's `lance.Session`, lets scans on datasets
   opened with that session share a budget for page reads and decoded
   batches. When page metadata cannot size a projected field, the
   reader prefers a measured width for that file, then a caller's
   `DecodedColumnWidths` estimate. It estimates base and overlay reads
   separately and learns from decoded batches. Repeated row IDs can
   expand the output beyond the unique values decoded, so it gathers wide
   columns in chunks. A scan can acquire an overdraft to make progress,
   and a buffered output can retain that reservation after decoding ends.
   Index caches have their own capacities. A query-time index load still
   reserves its estimated size from this budget on a cache miss.
   [Budgeted scan](../../rust/lance/src/io/exec/filtered_read/budgeted.rs) · [Row-stream gather](../../rust/lance/src/io/exec/filtered_read/row_stream.rs)

Data-file metadata and learned column widths are cached by physical store
prefix and relative object path. This keeps files with the same relative
path on different stores separate. A reader with an unknown store bypasses
the shared metadata cache. [File metadata cache](../../rust/lance-table-runtime/src/fragment/file_reader.rs)

Fragment projection opens only files containing requested fields. For Blob
and packed-struct fields, the reader can use the selected columns' page
metadata to resolve the layout and decode the projection. Older struct files
whose schema leaves the physical packing ambiguous need the full metadata.
Projections on the same reader can reuse structural field schedulers and
the page pool. When overlays cover every selected row of a top-level vector
column, the read leaves that column out of the base-file projection and
fills it from the overlay files. [Structural file reader](../../rust/lance-file/src/reader/structural.rs) · [Fragment reader](../../rust/lance-table-runtime/src/fragment/reader.rs)

When a projection needs only the structure of a list, the reader uses range
reads even for small files. A file size recorded in the manifest lets it
fetch the footer directly. With an unknown size, it first looks up the
object length. [Fragment file reader](../../rust/lance-table-runtime/src/fragment/file_reader.rs) · [Object store](../../rust/lance-io/src/object_store.rs)

For 2.3 fixed-size-list mini-blocks without child validity buffers, a partial
row selection can be translated to leaf ranges when the codec supports range
decoding. An oversized 2.2 or 2.3 mini-block page of a
`List<FixedSizeList<primitive, D>>` column, such as a multivector column,
can load in shards, so an early-stopping or memory-budgeted read need
not fetch the whole page. [File reader](../../rust/lance-file/src/reader.rs) · [Fixed-size-list layout](../../docs/src/format/file/encoding.md#fixed-size-list-values)

A batch spanning several pages is concatenated from the per-page arrays. A
host can register a process-wide allocator through
`lance_encoding::output_pool::set_decode_output_allocator` to supply that
buffer for null-free `FixedSizeList<Float32>` batches of at least 1 MiB;
other batches use Arrow `concat`. [Decode output pool](../../rust/lance-encoding/src/output_pool.rs)

A fixed-size list of ordinary structs contributes `rows × dimension` child
values plus parent validity. For an enclosing `List` or `LargeList`, the
decoder can estimate decoded bytes from loaded MiniBlock, FullZip and
Planar pages. It also accounts for offsets, validity and placeholder
arrays when projecting only list lengths or nonempty flags.
Supported fixed-size-list children include fixed-width primitives
and ordinary, nonempty structs with fixed-width, `Utf8` or `Binary` fields,
including the large string and binary variants. A touched chunk can
contribute its full item count even for a partial selection or empty lists.
The decoder scales child counts by the vector dimension and includes Arrow bitmap
allocation padding. [Fixed-size-list decoder](../../rust/lance-encoding/src/encodings/logical/fixed_size_list.rs) · [Nested list estimation tests](../../rust/lance-encoding/src/encodings/logical/struct.rs)

Sparse Planar `List` and `LargeList` pages map the selected parent rows
through the loaded structure to estimate string, binary and fixed-width
values, including primitive fixed-size lists and fixed-size lists of
ordinary structs with fixed-width fields. Estimates for lists of packed
structs include variable-width values, inherited validity and Arrow buffer
padding. For dictionary-encoded elements that expand into
primitive fixed-size lists, the estimate includes the loaded dictionary,
temporary indices and restored child buffers. When the Arrow
result retains a dictionary, it counts restored keys and shared dictionary
buffers, including for nested lists, `Map` values and ordinary struct
ancestors. All-null 2.2 and 2.3 pages have dictionary estimates too. These
estimates require no additional reads or decompression. [Sparse Planar decoder](../../rust/lance-encoding/src/encodings/logical/primitive/sparse/planar.rs) · [Primitive field decoder](../../rust/lance-encoding/src/encodings/logical/primitive/field.rs)

When merging dictionaries would overflow the declared key type, the writer
starts a new file. A late read that gathers payloads across files can also
split the output into smaller batches to preserve the key type and row
order. [Late reads](../../rust/lance/src/io/exec/filtered_read/row_stream.rs)

---

## 7. Quick reference — files to know

| Concern | Path |
|---|---|
| Writer entry | `rust/lance-file/src/writer.rs` |
| Reader entry | `rust/lance-file/src/reader.rs` |
| Exact reader/writer composition | `rust/lance-file/src/versions/mod.rs` (+ `versions/v2_2/`) |
| Shared structural writer / reader | `rust/lance-file/src/writer/structural.rs`, `rust/lance-file/src/reader/structural.rs` |
| Field encoder mechanisms | `rust/lance-encoding/src/encoder/structural.rs` |
| Primitive encoder / field decoder (vectors) | `rust/lance-encoding/src/encodings/logical/primitive/structural_encoder.rs`, `rust/lance-encoding/src/encodings/logical/primitive/field.rs` |
| 2.3 Planar composition / metadata | `rust/lance-file/src/versions/v2_3/`, `protos/encodings_v2_3.proto` |
| Planar dictionary selection | `rust/lance-encoding/src/encodings/logical/primitive/dict.rs`, `rust/lance-encoding/src/encodings/logical/primitive/sparse/planar.rs` |
| ALP / tensor axis-delta | `rust/lance-encoding/src/encodings/physical/alp.rs`, `rust/lance-encoding/src/encodings/physical/axis_delta.rs` |
| Opt-in 2.3 numeric/vector pcodec | `rust/lance-encoding/src/encodings/physical/pcodec.rs`, `rust/lance-file/src/versions/v2_3/compression.rs` |
| FixedSizeList encoder (Struct children) | `rust/lance-encoding/src/encodings/logical/fixed_size_list.rs` |
| BSS codec | `rust/lance-encoding/src/encodings/physical/byte_stream_split.rs` |
| Bitpacking codec (integer scalars and 2.3 integer vector leaves) | `rust/lance-encoding/src/encodings/physical/bitpacking.rs` |
| Shifted bitpacking (2.3 fixed-size-list leaves) | `rust/lance-encoding/src/encodings/physical/shifted_bitpacking.rs`, `rust/lance-encoding/src/encodings/physical/fixed_size_list/shifted.rs` |
| Compression policy / mechanisms | `rust/lance-file/src/versions/v2_2/compression.rs`, `rust/lance-encoding/src/compression.rs` |
| Public file-version selectors | `rust/lance-file/src/version.rs` |
| Exact persisted file identities | `rust/lance-file/src/version.rs` |
| Footer and magic layout | `rust/lance-file/src/format.rs` |
| DataFile / Fragment structs | `rust/lance-table/src/format/fragment.rs` |
| Manifest struct | `rust/lance-table/src/format/manifest.rs` |
| Write orchestration | `rust/lance-table-runtime/src/write/insert.rs` |
| Dictionary file rollover | `rust/lance-table-runtime/src/write/dictionary_budget.rs` |
| Fragment builder | `rust/lance-table-runtime/src/fragment/write.rs` |

---

For how the index builder consumes those stored vectors, see
[vector indices](02-vector-indices.md).
