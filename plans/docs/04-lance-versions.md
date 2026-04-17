# Versions and compatibility

Several version numbers appear in a distributed build. A worker using the
`16.0.0-beta.15` library can open **dataset version 42**,
read a **2.2 data file** and return index metadata with `dataset_version=42`.
The next manifest can publish that segment while retaining its build version.

| Identity | Where to find it | What it describes |
| --- | --- | --- |
| Library release | [Workspace version](../../Cargo.toml) | The Rust and binding APIs available to the process. The guides describe a development revision. |
| Dataset snapshot | [Manifest](../../rust/lance-table/src/format/manifest.rs) | The schema, fragments, deletions and index segments visible at a version of a particular table and branch. |
| Data file version | [File-version selectors and codecs](../../rust/lance-file/src/version.rs) | The exact encoding a reader uses for a file. The manifest also records the write format for the dataset. |
| Table feature flags | [Table format versioning](../../docs/src/format/table/versioning.md) | Features a client must understand to read or write this manifest, including stable row IDs and fragment reuse. |
| Index version and build version | [Index metadata](../../rust/lance-table/src/format/index.rs) | `index_version` identifies the index layout. `dataset_version` records the source snapshot of the segment. Its UUID identifies the physical payload. |

A table recreated at the same URI can reuse a dataset version. A serialized
filtered read can carry its planning manifest in the table identifier. Both
filtered-read decoders check a supplied dataset's URI, version and branch
scope and, when present, the embedded manifest. A reopened handle can match
even after it has learned a file's size or enumerated the storage bases in
a different order. An identifier carrying only URI and version can check
only those values. For a named branch opened from its table root, the
identifier also carries `table_root_uri` and `branch`. Without them a
worker scopes the read to the physical URI. A snapshot staged by an
experimental Rust transaction reports version `u64::MAX` and cannot
produce a table identifier. [Table identifier](../../rust/lance/src/io/exec/table_identifier.rs) · [Filtered-read decoders](../../rust/lance/src/io/exec/filtered_read_proto.rs)

Rust cursor pagination binds a token to `Dataset::snapshot_identity()`.
The digest covers the URI, manifest path, version, transaction filename
and commit timestamp. A recreated table at the same URI and version gets a
different identity. Manifests lacking a usable transaction identity or
timestamp cannot supply a cursor. [Snapshot identity](../../rust/lance/src/dataset/snapshot_identity.rs)

At this revision `stable` resolves to file format 2.2 and `next` resolves to
unstable 2.3. The writer resolves a selector before persisting it. Upgrading
the library preserves the recorded write format of existing datasets. A
compaction with an explicit output file version can rewrite selected files
while the dataset keeps its default write version. [File format versioning](../../docs/src/format/file/versioning.md) · [Compaction options](../../rust/lance-table-runtime/src/optimize/planning.rs)

Stable file formats have a compatibility contract. The file format guide
records a specific reader caveat for full-zip fixed-size lists whose inner
values are all null. Experimental 2.3 encodings can change between builds.
Table feature flags apply independently of the data file version. A worker
that can decode a 2.2 file still needs to understand the manifest features
that determine which rows are visible. [File compatibility caveats](../../docs/src/format/file/versioning.md#compatibility-caveats) · [Reader and writer flags](../../docs/src/format/table/versioning.md)

Segment feature requirements have their own wire field. A retained segment
with a nonzero `index_feature_flags` word requires bit 24
(`FLAG_INDEX_FEATURE_FLAGS`) in both manifest flag words. The requirement
follows the retained segments and clears when the last such segment is
dropped. All segment bits are reserved in this revision, and the library
refuses a manifest carrying bit 24. [Index feature flags](../../docs/src/format/index/index.md#index-feature-flags)

The format also defines an optional segment `minor_version` for maintenance.
It tracks compatible writer layout changes within each index version.
Readers ignore it. Recording it requires the table's opt-in writer flag
`FLAG_INDEX_MINOR_VERSIONS` (bit 25). Rust and Python set it with
`start_tracking_index_minor_versions`, Java with
`startTrackingIndexMinorVersions`. The flag is never cleared, so writers
that predate it can no longer commit to the table. Other tables persist no
minor version. On a tracking table, `OptimizeOptions::upgrade(max_rows)`
rebuilds segments behind their type's latest layout from their source rows,
oldest first, within a row budget per index. Python and Java name the
budget `max_rows_to_upgrade` and `maxRowsToUpgrade`. A rebuilt vector
segment keeps its model, and no segment changes its index version. Every
built-in type is at minor version 0 in this revision, so no segment is
behind. [Minor version contract](../../docs/src/format/index/index.md#minor-version) · [Writer support](../../rust/lance-table/src/feature_flags.rs) · [Upgrade option](../../rust/lance-index/src/optimize.rs)

A 2.1 or 2.2 table can mix older files that store a struct's children
separately with newer files that pack the same struct. Readers use each data
file's field-to-column mapping when projecting a child, even if the table
schema marks the struct as packed throughout. [Fragment reader](../../rust/lance-table-runtime/src/fragment/file_reader.rs) · [v11 compatibility fixture](../../test_data/v11.0.0/packed_struct_metadata/)

For example, a new table can opt into non-reusable field IDs with
`enable_non_reusable_field_ids=True` in Python. Its first manifest records
the field-ID high-water mark and sets a writer feature flag. For a staged
creation in Rust, the publisher selects this policy on the commit builder
with `use_non_reusable_field_ids(true)`. [Writer feature flags](../../rust/lance-table/src/feature_flags.rs) · [Commit builder](../../rust/lance-table-runtime/src/commit/builder.rs)
