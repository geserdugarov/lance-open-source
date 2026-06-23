---
name: develop
description: Project conventions and recurring gotchas for implementer agents working on Lance (a Rust workspace with Python/Java bindings), plus Rust-specific LLM gotchas. Use before committing any change under rust/, python/, java/, protos/, or docs/.
---

# Developer skill — Lance

Lance is a Rust workspace (`rust/lance*`) with Python (PyO3/maturin) and Java (JNI) bindings. The Rust core is the source of truth; the bindings are thin wrappers. Before you start, read the root `AGENTS.md` plus the directory guide for whatever you touch (`rust/AGENTS.md`, `python/AGENTS.md`, `java/AGENTS.md`, `protos/AGENTS.md`, `docs/src/format/AGENTS.md`).

Use `ARCHITECTURE.md` to locate the capability owner and its tests. The
DataFusion-free `lance-table-runtime` owns snapshot opens, fragment reads and
writes, commits, conflict resolution, and compaction. Query planning lives in
`lance/src/dataset/scanner/` and dataset index lifecycle in `lance/src/index/`.
Binding implementations live in capability modules. Snapshot-local index
visibility is in `index/visibility.rs`; RTree implementation and registration
belong to the optional `lance-geo` crate. Cleanup policy is split between
`dataset/cleanup/expiry.rs` (version retention) and
`dataset/cleanup/file_verdict.rs` (file retention). Keep facade entry points
thin; put behavior and private-state tests beside the module that owns them.

For physical reads, `TableStorage` resolves the stores and
`FragmentReadContext` supplies snapshot metadata to `scan_fragments`.
Registered bases on the same storage authority reuse the primary store by
default. Resolve explicit `base_store_params` by exact URI or longest matching
prefix. Cross-store reads never inherit primary credentials, and remote
datasets cannot read local bases.
When preserving a managed Blob on another base, let `find_primary_base_id`
identify the root. A differently spelled URI must match the storage
authority, store prefix, path and effective options as well as pass the
backend check.

Use `InsertBuilder::write_uncommitted_fragments` for physical output and
`execute_uncommitted` for a transaction. `lance-table` owns `StagedChanges`
and `StepOutcome`. Attach owned files to the commit with `CommitArtifacts`.
Reclaim them only before publication or after confirmed non-publication.
For decisions that depend on the exact manifest, use
`CommitBuilder::execute_with_decision` with `CommitDecision::PinnedToReadVersion`
so the decision runs again after a retryable version race.
For commits to an existing table, run checks that can refuse an attempt
before writing its external transaction file. Initial creation has a separate
path that tries to reclaim the file if manifest preparation fails.

## Commits and PR titles

- Conventional Commits: `<type>(<optional scope>): <subject>`. Type is one of `feat`, `fix`, `docs`, `perf`, `ci`, `test`, `build`, `style`, `chore`.
- Lance Format Bot runs the `PR Title Check` against the title and body using commitlint rules.
- Imperative mood, short and specific. Match the style in `git log --oneline -20`.
- Keep PRs focused — no drive-by refactors, reformatting, or cosmetic churn outside the change's blast radius.

When filing an issue from the CLI or API, use the matching title prefix and
explicit label: `bug:` + `bug`, `feature:` + `feature`, or `perf:` +
`performance`. These paths bypass the issue forms, so the label is not added
automatically.

## Pre-merge checklist

Run the lint/test gates for **every** language surface you touched, even when they are slow. Follow the environment rules in each directory guide — don't substitute a different toolchain because a command looks missing, unavailable, or slow.

Rust (`rust/`):

- `cargo fmt --all`
- `cargo clippy --all --tests --benches -- -D warnings`
- `cargo check --workspace --tests --benches`
- `cargo test --workspace` (use `cargo test -p <package> <test_name>` while iterating)

Python 3.11+ (`python/`): run `make install` once per fresh worktree to create and
sync the environment. After setup, run Python repository commands through
`uv run`—never bare `python`/`pytest`/`maturin`—and run `make build` after Rust
changes.

- `uv run make lint`
- `uv run make format`
- `uv run make test`
- `uv run make doctest`

Java (`java/`): use `./mvnw`, not `mvn`.

- `./mvnw spotless:apply && cargo fmt --manifest-path ./lance-jni/Cargo.toml --all`
- `cargo clippy --tests --manifest-path ./lance-jni/Cargo.toml`
- `./mvnw test`

If a required gate genuinely cannot run, state the blocker explicitly in the PR summary instead of skipping it silently. A "missing module/command" error from a bare `python`/`pytest`/`maturin` invocation is an environment-usage mistake, not a real failure — fix the `uv run` usage and rerun before reporting anything as broken.

For Arrow, DataFusion, or `half` upgrades, also run
`cargo test -p lance --test arrow_ordering`. This target has `test = false`
and is excluded from the default test run. Read the upstream ordering and
row-encoding release notes and follow `rust/AGENTS.md`: CI checks the base
branch's fixtures as well as the changed fixtures. Diagnose a difference and
its effect on persisted index pages/statistics before changing expectations;
the `arrow-ordering-reviewed` label records a reviewed contract change.

When changing workspace dependencies, refresh all three lockfiles: root,
`python/Cargo.lock`, and `java/lance-jni/Cargo.lock`. Follow the corresponding
directory environment rules for the excluded manifests' `cargo check` commands.
The offline `cargo-lock-sync` hook checks all three.
When changing dependencies in `python/pyproject.toml`, refresh `python/uv.lock`
and run `uv lock --check` from `python/`, as Python CI does.

Keep substantial new logic in focused submodules. The Rust module-size CI
check (`ci/check_module_size.py`) warns when a growing file exceeds 3,000
lines and fails above 400,000 bytes unless it is already excepted. Split the
affected logic instead of adding another exception.

A `breaking-change` PR must add an Unreleased entry to
`docs/src/guide/migration.md`. The `Migration guide` CI check fails without
one unless a maintainer adds `no-migration-needed`.

## Cross-language bindings

The recurring failure mode here is logic drifting out of the Rust core into the bindings. Keep the discipline:

- Centralize validation and logic in the Rust core; Python and Java stay thin wrappers.
- Keep parameter names identical across Rust, Python, and Java — rename in all three or none.
- Java fragment IDs use the full unsigned 32-bit range. Preserve the bit pattern when passing `candidateFragmentIds` or `planSplits` results back into scan options or widening a JNI `jint`. A `long` that holds an unsigned 64-bit value keeps its bits the same way: read it with the bit-preserving JNI helper, not the checked conversion.
- In Python's `take_row_ids`, read primitive integer Arrow arrays from their buffers. Extension scalars define their own `__index__` semantics. Preserve the position across chunk boundaries and the Python exception classes for null and negative IDs.
- Never break a public API signature. Deprecate with `#[deprecated]` / `@deprecated` and add a new method instead of mutating the old one.
- A Python call that commits maps its errors with `io_or_commit_conflict_error` in `python/src/error.rs`, so a conflict raises `lance.commit.CommitConflictError` with `retryable` instead of a plain `OSError`.
- Extend existing methods with named/optional arguments rather than adding parallel methods that take policy/config objects. Python should read Pythonic (`cleanup_old_versions(..., retain_versions=N)`); Java should encapsulate optional params in `XxxOptions`/builders and expose JavaBean `getXxx()` accessors.
- Replace mutually exclusive boolean flags with a single enum/mode parameter, and reject conflicting or out-of-range options at the API boundary with a descriptive error — never silently clamp or adjust.
- A Python index build waits for its stage-start callback to return before continuing. Preserve that ordering so a callback exception can stop publication. Lifecycle sends must yield when the progress queue fills because the same thread polls the build and drains the queue. Callback errors delivered in the final drain are logged after the operation has finished.

## Error handling (Rust core)

- No `.unwrap()` / `.expect()` / `panic!()` / `assert!()` in library code for fallible paths — use `?` with the right `Error` variant. Reserve `.unwrap()` for tests.
- Match the `Error` variant to the root cause: `invalid_input` for caller data, `corrupt_file` for format/integrity, `not_found` for missing resources, `io` for I/O.
- Return `Error::NotSupported` instead of `todo!()` / `unimplemented!()`; test with `Result::Err` assertions, not `#[should_panic]`.
- Include full context in messages — variable names, values, sizes, types, indices.
- Use `checked_add` / `checked_mul` for counters and IDs; return an error on overflow.

## Tests

We do not merge code without tests. For every bugfix and feature:

- Use `rstest` (Rust) or `@pytest.mark.parametrize` (Python) for cases that differ only in inputs; name Rust cases `#[case::<name>(...)]`. Extend the existing `test_{module}.py` or the bottom-of-file `#[cfg(test)] mod tests` instead of adding overlapping new files.
- Replace `print()` / `println!` in tests with `assert`.
- Cover multi-fragment scenarios for dataset operations, and NULL edge cases for index tests (null items, all-null/empty collections, null columns).
- Vector index tests must assert recall (`>= 0.5`), not just that creation succeeded.
- Keep each local unit-test case under one second on typical developer hardware. Split independent matrices and shrink fixtures without weakening assertions or recall thresholds.
- For backwards compatibility, read checked-in datasets from `test_data/` via `copy_test_data_to_tmp`, with a `datagen.py` that asserts the Lance version used.
- The automatic cross-version matrix and `python/python/tests/compat` cover stable releases only. Use stable `min_version` values; keep current-branch features and pre-release boundaries in ordinary unit or integration tests.
- In Rust tests prefer the ergonomic helpers: `record_batch!()`, `gen_batch()` (`.col()`, `.into_reader_rows()`), `.try_into_batch()`, plain `"memory://"` URIs, and `batch["col"]` access. Assert on both the error variant and the message content.
- Before finalizing tests, do a redundancy pass:
  - List each added/modified test and the distinct behavior it protects.
  - Merge tests that differ only by input shape, null density, or branch case into `rstest` cases or a small named loop, unless separate setup materially improves clarity.
  - Prefer one focused helper/unit test that covers sibling branches over multiple tests with repeated setup.
  - Keep end-to-end tests only when they exercise an integration boundary that helper tests cannot cover.
  - Ensure assertions observe the behavior being fixed. For memory, prefetch, streaming, or buffering bugs, add a direct producer/helper assertion when output-length checks could pass after post-processing/truncation.
  - Remove incidental unsafe/manual byte assertions when existing tests already cover byte correctness.

## Comments

Write every comment against the current state of the code, as if it had always been this way:

- Prefer stating why the code below exists — the invariant it protects, the non-local consumer it serves, the failure it prevents — over describing what it does. If a comment paraphrases an already-readable line (`// cap the copy at what we still need` above `.min(remaining_rows)`) or the assert below it, delete it or replace it with the reason.
- Exception: a plain-language summary of genuinely dense code (bit arithmetic, unsafe byte-offset math, a multi-step iterator chain) is fine even though it "restates" the code. The test is whether the comment is faster to understand than the code below it, not whether it repeats it.
- No diff-relative wording: "previously", "the old X", "instead of a `HashSet`", "no longer", "now sized to". Those sentences address the reviewer and go stale the moment the PR merges — put the before/after story in the commit message or PR description instead.
- Same rule for test doc comments: describe the behavior the test pins down, not the bug or implementation it replaced.

## Documentation drift

When you move or rename a public symbol, constant, or behavior, update the docs in the same PR:

- the relevant `AGENTS.md` (root, `rust/`, `python/`, `java/`, `protos/`, `docs/src/format/`). These are the maintained directory guides; do not recreate the removed `CLAUDE.md` aliases.
- the doc comments on the affected public API; keep examples compiling — write Rust doctests as a compiled `# async fn` rather than marking them `ignore`.
- the format/spec docs under `docs/src/format/` and the `.proto` comments under `protos/` whenever the on-disk format or messages change.

For format work, determine the format's stability before designing compatibility
behavior. A stable format is a durable contract: preserve backward and forward
compatibility with the latest released stable version. An unstable format may
change freely; do not add migrations, fallbacks, or fixtures for intermediate
unreleased revisions.

Current format routing lives in `rust/lance-file/src/version.rs` and
`rust/lance-file/src/versions/`. Keep public selectors (`stable`, `next`)
separate from exact persisted identities. Verify the current selectors in
that source. `stable` resolves to 2.2 and `next` to 2.3. The 2.3 specification
is stable, although `ConcreteFileVersion::is_unstable` returns true for 2.3
and its writers warn. Planar 2.3 metadata belongs in
`protos/encodings_v2_3.proto`. Preserve compatibility for that schema and the
2.1/2.2 schema. Keep experimental layouts out of both. Preserve frozen
legacy readers and implement new features in current writers.
In Planar fixed-size-list mini-blocks, chunk counts are whole lists. Derive
leaf counts from the dimensions and keep each layer's child validity intact
on partial reads. A null list can mask null items in a non-nullable child.
For decoded-byte estimates in List and LargeList mini-blocks, use the loaded
chunk bounds even for empty lists and partial boundary chunks. Include nested
dimensions, Arrow bitmap allocation rounding and any retained dictionary buffers.
For `FixedSizeList<Struct>` schema changes, recurse into the children only
when list widths agree. Preserve parent validity across split-column reads
and align deleted slots before merging children from different files.
A caller's batch can hold a dictionary with more entries than its key type
addresses, because PyArrow keeps every entry when it narrows the keys. Arrow
panics when it rebuilds such rows. Before a path filters, sorts, concatenates
or gathers a caller's batches, drop the unreachable entries with
`lance_arrow::dictionary::trim_batch_dictionaries`.

Transaction V2 schemas live under `protos/transaction/`. In `lance-table`,
`transaction/proto.rs` decodes a `CompositeOperation` into ordered steps.
The actions implemented in `transaction/action/` define how those steps apply
to a manifest and which concurrent changes conflict. Use the same action
constructors for Rust callers and protobuf decoding. Validate the action's
own inputs there and check table-dependent conditions against the manifest.
An unchecked constructor makes the caller responsible for the storage claims
in its contract. Preserve errors for unrecognized actions when reading history
or checking a commit. A composite operation must carry its original nonzero
read version. If apply rejects it at the latest version, the commit path
replays it at the read version. Success there identifies a retryable conflict.
Keep unsupported features and internal failures distinct from rejection.
For action-set conflicts, the resolver compares the manifest parts named by
each step's footprint across the commit window and checks the facts recorded
by intervening commits. A step's description is shown in conflict errors.
For mixed action sets and named operations, check both commit orders against
`transaction/action/footprint/legacy.rs`. A named operation that replaces
a whole schema or fragment depends on everything it restates.
In named transaction conflicts, a dataset config replacement touches
every key, even when the replacement is empty. Check both orders against
incremental edits and overwrites that set config keys.
When cleanup removed a version in the commit window, its transaction never
reaches the per-operation check. `check_missing_versions` and its siblings
in `commit/conflict_resolver/` compare the read and latest manifests
instead. Give a new or changed operation that comparison too.
An operation that publishes from the handle's checked-out snapshot verifies
that snapshot against storage first, as restore, cleanup, clones and tags
or branches created without a reference do. A table recreated at the same
URI can reuse the version. An explicit reference still resolves at the URI.

Execution schemas such as `ann.proto` and `filtered_read.proto` have their
own wire contracts. Preserve explicit empty selections, required projection
metadata and the ANN sub-index's `quantized_refine_factor`. The sub-index
encoder rejects a standalone `overlay_block` or `external_mask` because its
protobuf cannot represent those restrictions.
Both filtered-read decoders check a supplied dataset against the identifier's
URI and version. If the identifier embeds the planning manifest, use the
comparison in `io/exec/filtered_read_proto.rs` to detect a table recreated
at the same URI and version. It normalizes cached file sizes and base-path order.

Use `IndexSplitPolicy` for scalar coverage hints in `scanner/split.rs`.
Size a fragment as indexed only when metadata proves coverage by every
selected search, even under `OR`. Overlaid fragments and scans with a row
ID mask use unindexed limits. Workers still apply the original filter.
Scope scalar searches to the intersection of explicit fragments and
physical slices. Pass the scanner's `use_scalar_index` setting and ignored
index names into fragment pruning, so planning reads no file of an index
the scan will not use.

`scan_partial_state` in `scanner/partial_state.rs` loads its trimmed manifest
through a cache-less copy of the session, so that manifest never reaches
entries a full open reads. Share only data file metadata, through
`DSMetadataCache::data_files_only`. Its keys name the store and the object
path, while other entries are scoped by the table URI alone. Add a worker
option to Rust's `PartialScanOptions`, Python's keyword arguments and Java's
`PartialScanOptions` together.

Direct Rust retrieval APIs live in `lance/src/dataset/retrieval/`. Resolve
segment ownership and fallback coverage on the worker's pinned snapshot.
Vector candidates carry logical row IDs and a score domain. Exact scalar
filters return physical row-address masks or require residual evaluation.
For assigned segments of one single-key B-tree, Bitmap, LabelList, ZoneMap
or BloomFilter index,
keep both bounds from `evaluate_assigned_scalar_filter` and check evaluation
coverage separately. ZoneMap and BloomFilter return `AtMost` candidates that
need a residual. Clamp an exact leaf the same way when an unindexed conjunct
remains.
Carry the requested fragments and snapshot alongside the serialized result.
Bind per-request I/O recorders on cloned reader handles so cached readers
can serve other requests independently.

Look fragments up by ID with `TableView::find_fragments` or
`Manifest::find_present_fragment`. Legacy manifests can be unsorted or repeat
a fragment ID, so a bitmap rank is not a manifest position.
Read fragment metadata through `TableView::load_fragments` or
`load_all_fragments` instead of walking `manifest.fragments`. The handle's
`fragment_bitmap()` dates from its open. Where a manifest can be replaced in
place, use `TableView::current_fragment_bitmap`.

For index work, distinguish a logical index name from its physical segment
UUIDs and the row domain from fragment coverage. Compaction can require FRI
translation even on stable-row-ID tables. Vector segments below index version
`VECTOR_ROW_ADDR_DOMAIN_VERSION` (4) store row IDs in `_rowid`. From version
4 onward they store physical addresses in `_rowaddr`. Use
`fresh_vector_build_address_domain` for fresh builds. Preserve the domain
when extending or remapping a segment.
On a stable-row-ID table with a fragment reuse index, each user index must
store row addresses and apply the fragment reuse mapping. Exercise ownership,
overlay and remapping paths when changing segment reads or maintenance.
Use `index/provenance.rs` for freshness and staged replay, `index/lifecycle.rs`
and `index/frag_reuse_reader.rs` for query-visible coverage, and
`index/visibility.rs` for overlay exclusion/replay. On tagged FRI history,
check ownership along each committed row address's translation path and include
ownership in the translation cache key. Several segments can jointly cover
one rewritten fragment. Check the proposed segment set as a whole at partial
publication. When a rebase invalidates coverage that was valid at the
writer's read snapshot, return a retryable commit conflict. Coverage invalid
at the read snapshot stays invalid input. Commit a remapped segment
through `commit_remapped_segment` in `dataset/optimize/remapping.rs`. It
marks a segment stamped with the remap's read version as a local build,
which spares a replayed commit the history walk. An `AdjustIndexCoverage`
action may add a fragment only as the destination of a rewrite in the same
operation, and it must release the sources there. Keep the segment's original
fragment coverage when registering
a listing whose effective coverage depends on FRI. A scalar or FTS optimize
merge that writes live row addresses can claim a destination only if its
selection includes every contributor. When merging segments built at
different versions, look for overlays on the indexed field newer than the
oldest source. Refresh that coverage from current values and record the
merge snapshot. Collapsing to the oldest `dataset_version` masks rows a
newer source already indexed. Default optimization also selects covered
scalar segments whose indexed fields have newer overlay rows, so a bounded
plan can hold merge groups and no build tasks. Use
`IndexMetadata::keyed_fields()` and `dependency_fields()` instead of assuming
`covering_fields` is a suffix: manifests can declare independent covering
fields. Determine result domains from persisted index details/version. For
Inverted (FTS) segments, the row-address domain marker and the posting
format are separate. Read the stored posting format during maintenance.
Use `IndexSegmentBuilder` for uncommitted segments and `CreateIndexBuilder`
when you need publication options. Give each distributed FTS segment its
own Lance-generated UUID and publish the returned metadata with
`commit_existing_index_segments`.
On a shallow clone, resolve inherited segments by their own `base_id` and
write merged output to the clone.
For a JSON path index, use its persisted extracted key type on update and its
backing index type for each segment's compaction check. An affected NGram-backed
JSON segment needs a fresh build before publication, including on commit rebase.
Bounded JSON optimization delegates to the BTree, Bitmap or NGram merger.
Preserve the wrapper's path and target type when publishing the result.
When a writer's layout changes in a way readers of the same index version
still read, raise the type's `current_minor_version`
(`ScalarIndexPlugin`, or `vector_minor_version` in `index/segment.rs`).
Raise the index version for an incompatible change.

Fresh V3 IVF builds and incremental optimization share
`index/vector/builder/pipeline.rs`. Resolve the final centroids before
quantizing rows that move during a split or join. Validate a supplied PQ
codebook's dimensions and value type without reading a training sample.
Assign PQ codes to the nearest codeword by L2 for every metric, including
rows appended by optimization. The metric selects only how search scores them.
In XTR multivector search, scale indexed token distances before scoring
and apply `distance_range` to the combined document distance. Keep that
scaling below the sort that feeds `MultivectorScoringExec`, which reads
each token's candidates closest first.
The fewer-than-k prefilter shortcut returns rows without scoring them.
Drop the rows the index build leaves out, as `retain_rows_with_vectors`
does, before returning them.
An external partition artifact supplies row-major PQ codes for a whole-dataset
V3 IVF-PQ build. Rust, Python and Java expose `PartitionArtifactBuilder`.
Use an exclusive scratch root per attempt and row IDs from the pinned
snapshot. Call `finish` before passing the root URI and the producer's exact
metric, centroids and codebook to native finalization. Closing an unfinished
writer can leave bucket files for the caller to reclaim.
A segment merge reads each shard in its recorded code layout (`packed`
RaBitQ, `transposed` PQ) and restores row-major codes before it writes the
layout once. Keep those flags true to the stored bytes. The merge of a
published index in `index/merge.rs` treats worker results as untrusted and
checks them at the plan's read version.

Native RaBitQ raw payloads can be cached independently of FRI; translated row
views must still follow the current remapping plan. Share index listings only
when the manifest has a generation token (ETag). Without one, read the raw
metadata and derive coverage for that snapshot. Check the named branch's
identity after loading index or transaction history from storage, since a
replacement branch can reuse the same version. Quantized-refinement ranking
keys in `session/index_caches.rs` include the query and snapshot identity.
Reset `opened_vector_indices` wherever a handle replaces its manifest, object
store, session or base store parameters.
Budgeted IVF prewarm may reclaim retired entries for the same dataset,
branch and logical index only at a verified head. Protect every segment of
that index referenced by the raw manifest, including query-invisible ones.
Pass the planning options to distributed optimization commit, including in
Python/Java, so consolidation's complete-coverage checks run. Bounded suffix
consolidation reuses the newest selected model; explicit selected-segment
consolidation can retrain when models differ. In Python, forward
`segments_to_consolidate` to both plan and commit.

Explicit column repacks with registered output bases execute the whole plan
serially and publish one data replacement. Mixed compaction commits rewrites
and repacks in separate phases. Keep staged files for any phase whose
publication is uncertain, including files written to external bases.

## Rust gotchas

These are patterns LLMs reliably get wrong in async, Arrow-native, `unsafe`-touching code like Lance:

- **Lifetime laundering.** Don't return references whose lifetime is implicitly bound to a temporary or to an unrelated input — a cache keyed by `&'a str` collapses to an empty lifetime the moment any of its inputs goes out of scope. If two references have independent lifetimes, give them independent parameters (`<'a, 'b>`); if the borrow checker still won't let it pass, store owned data (`String`, `Vec<T>`) instead of `&str` / `&[T]`. When asking for help, show the calling code — lifetime errors usually live at the call site, not the signature.
- **Sync mutex inside async.** Use `tokio::sync::Mutex` whenever a guard may be held across an `.await`. `std::sync::Mutex` blocks the worker thread and deadlocks under tokio. Same rule for `RwLock`, channels, and `Notify` — pick the async-aware variant.
- **Waiting inside `spawn_cpu`.** A CPU closure must never wait on channels, I/O, locks, or `block_on`. The pool can have a single worker; keep waits in async orchestration and dispatch only substantial CPU work. See `rust/AGENTS.md` for the concurrency contract.
- **Drop order / RAII in async.** `Drop` runs in reverse declaration order and cannot be `async`. Transactions, file handles, and pooled connections must be closed explicitly (`tx.commit().await?`, `handle.shutdown().await?`) — never lean on implicit drop in async paths, which silently rolls back, blocks the executor, or panics.
- **Unsafe without invariants.** Every `unsafe { ... }` block needs a `// SAFETY:` comment naming the invariants the caller is upholding (alignment, aliasing, lifetime, init state). `ptr::read` on a network/Arrow buffer without an alignment guarantee is UB even when the test passes on x86.
- **Cancel-safety in async.** A future used in `tokio::select!`, `timeout`, or a task set can be dropped mid-`.await`; cancellation between "write" and "ack" can duplicate work on retry. Analyze those call sites explicitly, and document or isolate a non-cancel-safe critical section when cancellation would leave externally visible partial state. Do not add boilerplate annotations to unrelated async functions.
- **Blanket impls in public APIs.** `impl<T: Trait> Mine for T` is a semver landmine: a downstream `impl Mine for Foo` conflicts the moment your crate adds its own impl, and the breakage doesn't show up until someone else upgrades. Reserve blanket impls for sealed traits; otherwise write concrete impls per type.
- **Large values on the stack.** `fn f() -> [u8; 1 << 20]` and `let buf = [0u8; 1 << 20];` overflow in debug builds and aren't reliably elided by NRVO. Allocate on the heap instead: `vec![0u8; N].into_boxed_slice()` for a zeroed `Box<[u8]>`, or `Box::<[T]>::new_uninit_slice(N)` followed by per-element initialization and an `unsafe { slice.assume_init() }` (with a `// SAFETY:` note) when the element type doesn't have a meaningful zero. Don't reach for `Box::<[T; N]>::new_zeroed()` — it yields `Box<MaybeUninit<[T; N]>>`, needs unsafe `assume_init`, and is UB unless all-zero is a valid bit pattern for `T`.

Before committing Rust changes, run the Rust gates in the Pre-merge checklist above.

## Out of scope without explicit ask

- Adding dependencies — prefer std or existing workspace crates; gate optional/domain-specific deps behind a Cargo feature, and keep `Cargo.lock` changes intentional (revert unrelated bumps).
- Reformatting unrelated files or churning whitespace.
- "Future-proofing" abstractions for hypothetical features. Implement what the issue asks for and stop.
