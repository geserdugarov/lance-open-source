# Versions and compatibility

Several version numbers appear in a distributed build. A worker using the
`17.0.0-beta.5` library can open **dataset version 42**,
read a **2.2 data file** and return index metadata with `dataset_version=42`.
The next manifest can publish that segment while retaining its build version.

| Identity | Where to find it | What it describes |
| --- | --- | --- |
| Library release | [Workspace version](../../Cargo.toml) | The Rust and binding APIs available to the process. The guides describe a development revision. |
| Dataset snapshot | [Manifest](../../rust/lance-table/src/format/manifest.rs) | The schema, fragments, deletions and index segments visible at a version of a particular table and branch. |
| Data file version | [File-version selectors and codecs](../../rust/lance-file/src/version.rs) | The exact encoding a reader uses for a file. The manifest also records the write format for the dataset. |
| Table feature flags | [Table format versioning](../../docs/src/format/table/versioning.md) | Features a client must understand to read or write this manifest, including stable row IDs and fragment reuse. |
| Index version and build version | [Index metadata](../../rust/lance-table/src/format/index.rs) | `index_version` identifies the index layout. `dataset_version` records the source snapshot of the segment. Its UUID identifies the physical payload. |

In Python, `dataset.manifest_info()` reads the opened snapshot's writer
version, reader and writer flags, `max_fragment_id`, `next_row_id` and
index section offset from memory. The writer version can be absent on older
tables. `uses_fragment_tree` reports reader flag bit 12, even though the
runtime does not retain the tree itself. Use `dataset.fragment_ids()` for
the current fragment IDs and `dataset.uuid` for the optional table UUID.
[Python dataset API](../../python/python/lance/dataset.py) · [Manifest fields](../../python/src/dataset/manifest_info.rs)

A serialized filtered read identifies a named branch by its physical URI,
such as `<root>/tree/dev`. The table identifier carries the dataset URI and
version, storage options, an optional manifest ETag and an optional copy of
the planning manifest. A snapshot staged by an experimental Rust transaction
reports version `u64::MAX` and cannot produce a table identifier.
[Wire schema](../../protos/table_identifier.proto) · [Table identifier](../../rust/lance/src/io/exec/table_identifier.rs)

Both filtered-read decoders check a supplied handle's URI and version.
A table recreated at the same URI can reuse a version, so embed the
planning manifest to detect a different snapshot. The comparison tolerates
file sizes learned after opening the table and differences in the order of
storage bases. [Filtered-read decoders](../../rust/lance/src/io/exec/filtered_read_proto.rs)

Cursor pagination binds a token to the immutable identity returned by
Rust's `Dataset::snapshot_identity()` and Python's `dataset.snapshot_identity`.
The digest covers the URI, manifest path, version, transaction filename
and commit timestamp. A recreated table at the same URI and version gets a
different identity. Manifests lacking a usable transaction identity or
timestamp cannot supply a cursor. They also cannot serve Python's checked
BM25 and assigned scalar index requests, which require the coordinator's
`expected_snapshot_identity`. [Snapshot identity](../../rust/lance/src/dataset/snapshot_identity.rs) · [Worker APIs](06-distributed-current-state.md#snapshot-boundaries)

To walk retained history during recovery, call Python's
`dataset.versions_before(before_version, limit=page_size)`. Start at
`dataset.version + 1` to include the pinned version and pass the last
version of each descending page as the next exclusive boundary. New
commits cannot shift the next page. Cleanup can still remove history.
Rust exposes `versions_before` and Java exposes `listVersionsBefore`.
`dataset.branches.get(name)` returns a named branch's metadata, including
its parent version. The default branch has no such record. Rust's and
Python's `transaction_history` and Java's `transactionHistory` page a
branch's retained transactions newest first. Each page gives the operation
names, the requested transaction properties and the inclusive version gaps
below its bound. Use it for audit. A replay needs continuous history.
[History API](../../python/python/lance/dataset.py) · [Branch metadata](../../python/python/lance/_dataset/refs.py)

On a stable-row-ID table, `dataset.delta(compared_against=42).change_counts()`
counts inserted, updated and deleted rows without reading user columns.
Both nonzero endpoints must have stable row IDs. The counts describe the
net result, so a row inserted and then updated in the interval counts once
as an insertion. A window given by dates can pass `expected_begin_version`
and `expected_end_version`, and the read fails if cleanup has moved either
boundary since the job saved them. Rust's `get_updated_rows_with_changed_columns` keeps the
updated rows whose selected top-level scalar columns differ between the two
endpoints, so a pipeline can re-embed only rows whose source text changed.
[Version deltas](../../python/python/lance/_dataset/delta.py) · [Changed columns](../../rust/lance/src/dataset/delta/changed_columns.rs)

A table created with `enable_table_uuid` also records a persistent
`table_uuid` in every manifest under the writer flag `FLAG_TABLE_UUID`
(bit 26), and `Dataset::uuid()` returns it. Branches keep it and each clone
generates its own. Neither the snapshot digest nor the table identifier's
own fields carry it. A `ReadSnapshot` pairs it with the branch identity
and version, so a commit from another process can refuse a recreated table
or branch. [Publication](06-distributed-current-state.md#snapshot-boundaries) · [Table UUID](../../docs/src/format/table/index.md#table-uuid)

At this revision `stable` resolves to file format 2.2 and `next` resolves to
2.3. The writer resolves a selector before persisting it. Upgrading
the library preserves the recorded write format of existing datasets. A
compaction with an explicit output file version can rewrite selected files
while the dataset keeps its default write version. [File format versioning](../../docs/src/format/file/versioning.md) · [Compaction options](../../rust/lance-table-runtime/src/optimize/planning.rs)

Stable file formats have a compatibility contract. The file format guide
records a specific reader caveat for full-zip fixed-size lists whose inner
values are all null. The 2.3 specification is stable. In this build,
`ConcreteFileVersion::is_unstable` returns true for 2.3 and the
user guide warns that a later revision may not read its files.
Table feature flags apply independently of the data file version. A worker
that can decode a 2.2 file still needs to understand the manifest features
that determine which rows are visible. [File compatibility caveats](../../docs/src/format/file/versioning.md#compatibility-caveats) · [Choosing a data file version](../../docs/src/guide/read_and_write.md#choosing-a-data-file-version) · [Reader and writer flags](../../docs/src/format/table/versioning.md)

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

Before deferring index remapping on a stable-row-ID table, inspect
`dataset.stats.index_stats(name)["segment_formats"]`. Each segment must
report `results_are_row_addrs=True`, and its index type must apply the
fragment reuse index. JSON, FM and MinHash LSH indices block deferral even
with that flag set. Default vector builds store stable IDs on these tables,
so compact with eager remapping, provided the fragment reuse index has no
pending remaps.
When a stable-row-ID table gains a fragment reuse index, both manifest flag
words require `FLAG_FRAG_REUSE_WITH_STABLE_ROW_IDS` (bit 9). Trimming the
mapping leaves the index entry and the flag in place. Check every worker's
reader and writer support before that first deferred compaction.
[Segment formats](../../docs/src/guide/indexing.md#inspect-indexes-and-index-coverage) · [Index types that apply it](../../docs/src/guide/performance.md#tables-with-stable-row-ids) · [Fragment reuse](../../docs/src/format/index/system/frag_reuse.md#stable-row-ids)

A 2.1 or 2.2 table can mix older files that store a struct's children
separately with newer files that pack the same struct. Readers use each data
file's field-to-column mapping when projecting a child, even if the table
schema marks the struct as packed throughout. [Fragment reader](../../rust/lance-table-runtime/src/fragment/file_reader.rs) · [v11 compatibility fixture](../../test_data/v11.0.0/packed_struct_metadata/)

For example, a new table can opt into non-reusable field IDs with
`enable_non_reusable_field_ids=True` in Python. Its first manifest records
the field-ID high-water mark and sets a writer feature flag. For a staged
creation in Rust, the publisher selects this policy on the commit builder
with `use_non_reusable_field_ids(true)`. [Writer feature flags](../../rust/lance-table/src/feature_flags.rs) · [Commit builder](../../rust/lance-table-runtime/src/commit/builder.rs)
