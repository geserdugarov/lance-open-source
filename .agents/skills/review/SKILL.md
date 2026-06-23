---
name: review
description: Review checklist for reviewer agents on Lance PRs (a Rust workspace with Python/Java bindings), plus Rust-specific LLM defect patterns. Use when evaluating a developer-produced branch before approval or change-requests.
---

# Reviewer skill — Lance

Lance is a Rust workspace with thin Python (PyO3) and Java (JNI) bindings; the Rust core is the source of truth. Contributor and maintainer attention is the scarce resource — be concise and focus on P0/P1 issues (severe bugs, perf regressions, security, format/compatibility breaks). Don't reiterate detailed changes or repeat what's already well done.

Use `ARCHITECTURE.md` to check capability ownership and test placement.
Check fragment reads and writes, commit conflicts, and compaction in
`lance-table-runtime`. The `lance` crate owns scanner and index planning.
Python/PyO3 and JNI capability modules preserve their existing object and handle lifetimes.
Check overlay exclusion/replay in `index/visibility.rs`, RTree ownership in
`lance-geo`, and cleanup decisions in `dataset/cleanup/{expiry,file_verdict}.rs`.

For `FragmentReadContext` reads, check that `TableStorage` resolves every
registered base. Exercise same-authority reuse, independent cross-store
bindings and rejection of local bases on remote tables. For managed Blobs,
check that a root alias on another authority is rejected even when the
provider resolves it to the same backend and path. For staged writes,
check that `lance-table` applies each step atomically. A pinned commit
decision must run again on retry, and an ambiguous publication must leave
all `CommitArtifacts` intact. For an existing table, verify that checks run before
writing the external transaction file. For initial creation, check that Lance
attempts to reclaim the file if manifest preparation fails.

## CI / lint gates

Request fixes if a gate for a touched surface is red:

- Rust: `cargo fmt --all -- --check`, `cargo clippy --all --tests --benches -- -D warnings`, `cargo check --workspace --tests --benches`, `cargo test --workspace`.
- Python 3.11+ runs `uv run make lint`, `uv run make format`, `uv run make test` and `uv run make doctest`. Rerun bare-`python`/`pytest` failures through `uv run`.
- Java: `./mvnw spotless:check`, `cargo clippy --tests --manifest-path ./lance-jni/Cargo.toml`, `./mvnw test`.
- Lance Format Bot enforces Conventional Commits through its `PR Title Check` on the title and body.

For Arrow, DataFusion, or `half` upgrades, check the separate
`cargo test -p lance --test arrow_ordering` result and upstream release-note
review required by `rust/AGENTS.md`. The target is excluded from default tests.
CI runs the base fixtures before the PR's fixtures; updated expectations alone
do not establish compatibility. Ordering differences need an explanation of
affected comparisons and persisted indices/statistics, with the
`arrow-ordering-reviewed` label only after that review.

Cargo workspace dependency changes must update the root, Python, and JNI
Cargo lockfiles together. For Python dependencies, CI checks that
`python/uv.lock` matches `python/pyproject.toml`. For growing Rust modules,
inspect the module-size CI result and check that substantial new logic lives
in focused submodules. A `breaking-change` PR needs an Unreleased entry in
`docs/src/guide/migration.md`, or `no-migration-needed` from a maintainer.

## Public API & format compatibility

- No public API signature changes in place — old methods must be `#[deprecated]` / `@deprecated` with a new method added, not mutated or removed.
- For a stable on-disk format, require backward and forward compatibility with the latest released stable version. A "harmless rename" of a persisted key, proto field, or manifest field is a migration, not a refactor — reject it when framed as a refactor.
- Treat unstable formats as disposable. Do not request migrations, fallbacks, or compatibility fixtures for files written by intermediate unreleased revisions.
- Verify selectors against `rust/lance-file/src/version.rs`: `stable` selects 2.2 and `next` selects Planar 2.3. The 2.3 specification is stable while the code still flags the version unstable, so review a change to `protos/encodings_v2_3.proto` as a change to a stable format. Check exact identity dispatch in `lance-file`; experimental layouts must not leak into stable schemas.
- For Planar fixed-size-list codecs, verify whole-list versus leaf counts, masked child nulls and partial reads across mini-block boundaries.
- For `FixedSizeList<Struct>` evolution, project and cast individual children across split files. Check sibling values, null parents, deleted rows and mismatched list widths.
- For nested list byte estimates, exercise empty and partial boundary chunks. Include Arrow bitmap allocation rounding and shared dictionary buffers when the output retains a dictionary.
- For a path that takes a caller's batches, test a dictionary with more entries than its key type addresses (129 or more under int8 keys), plain and inside a list, map or struct. The path must trim the unreachable entries before Arrow rebuilds the rows.
- Preserve frozen legacy read behavior. New features should use current formats and writers; avoid legacy changes unless a shared boundary requires them and released-fixture coverage protects that behavior.
- Check Transaction V2 changes against `protos/transaction/` and `lance-table/src/transaction/action/`. Rust construction and protobuf decoding should enforce the same action-local checks. Verify storage claims at unchecked constructor call sites. Supported actions must round-trip in step order, apply to the manifest and participate in conflict checks. An unrecognized action must fail decoding.
- For a composite operation rejected at the latest version, check replay against its original nonzero read version. A successful replay yields a retryable conflict. A second rejection preserves the latest rejection, and a failure to prepare the replay surfaces its own error.
- Exercise mixed action sets and named operations in both commit orders. Check schema and fragment replacements against the full state they restate.
- Race a full dataset config replacement, including an empty one, with a config edit in either order. An empty incremental patch must still be allowed.
- For a conflict rule, also exercise a commit window with cleaned-up versions. Their transactions cannot be loaded, so the check must compare the read and latest manifests and return a retryable conflict.
- Check that execution-plan transport preserves explicit empty selections, projection metadata and the ANN sub-index's quantized refinement factor. A node with a standalone overlay or external mask must reject serialization to avoid widening the search.
- For both filtered-read decoders, exercise a supplied handle to a recreated table at the same URI and version. An embedded manifest must detect the mismatch while accepting a reopened copy of the planned snapshot with learned file sizes.
- For index-aware scan and aggregate splits, test alternating coverage, overlays and an `OR` with only one covered search. Verify the default boundaries and compare worker results with an unsplit scan. A slice outside index coverage should skip the search. A masked scan uses the unindexed limits, and planning must not read an index the scan disables or ignores.
- For partial table state scans, compare the workers' combined rows with the unsplit scan in Rust, Python and Java. On a shared session, only data file metadata may be cached. A state created before a delete must return its own version's rows after a full open of the newer version has used that session.
- For `evaluate_assigned_scalar_filter`, check both physical address bounds and evaluation coverage. Omitting a contributor after compaction must yield unknown bounds for the requested scope. Duplicate or foreign UUIDs must fail even for an empty scope. ZoneMap and BloomFilter results stay `AtMost` with a residual, and an unindexed conjunct must clamp an exact `IS NULL` leaf too. Segments of different index types under one name must fail.
- Spot-check that moved code still routes through the same I/O, object-store, and error paths. A refactor is not allowed to silently change side effects.
- For segment changes, check logical names versus physical UUIDs, row-ID versus row-address domains, and coverage translated through FRI after compaction. Check whether a partial replacement removes a contributor needed to cover a rewritten fragment. Exclude stale overlay/ownership rows before candidate selection, including on stable-row-ID tables.
- Check that vector segments use `_rowid` below index version 4 and `_rowaddr` from version 4 onward. Fresh builds must use the same domain selection logic across paths. Extending or remapping a segment must preserve its domain. On a stable-row-ID table with a fragment reuse index, verify that each user index stores row addresses and applies the mapping.
- A `CreateIndex` commit whose coverage was valid at its read snapshot and fails only after a rebase must return a retryable conflict. Coverage invalid at the read snapshot stays invalid input. A remap must commit through `commit_remapped_segment`. An `AdjustIndexCoverage` that adds a fragment without the rewrite that produced it, or without releasing the sources, must be rejected.
- Fragment lookups by ID must tolerate legacy manifests with unsorted or duplicate fragment IDs. A bitmap rank is not a manifest position.
- On tagged FRI history, verify committed entries have an owned source or translation path. Two segments can reach the same live fragment. A scalar or FTS optimize merge that writes live addresses must include every contributor to the coverage it claims.
- For a merge of segments built at different versions, test an overlay on the indexed field that a newer source already indexed. Collapsing to the oldest `dataset_version` masks that row under `fast_search`. The merge must refresh its coverage from current values before recording the merge snapshot, and later overlays must stay masked.
- For default optimization, test an overlay on the indexed field of a scalar segment that covers every fragment. The segment must be refreshed, also through a bounded plan with merge groups and no build tasks, and a second pass must find no work. Explicit merge counts and size ratios keep their selection.
- For JSON path indices, check that updates use the persisted key type. Staging and commit rebase must reject a stale NGram-backed segment and still allow an unaffected one alongside a BTree segment whose coverage can be pruned.
- For index format changes, check the segment's `index_feature_flags` and the paired manifest flag `FLAG_INDEX_FEATURE_FLAGS`. All segment bits are reserved in this revision. A zero word is the default, and this reader and writer reject a manifest carrying the flag.
- Readers ignore a segment's `minor_version`. Writers record it only on a table that set the sticky opt-in flag `FLAG_INDEX_MINOR_VERSIONS`. A reader-compatible change to an index writer's layout must raise that type's `current_minor_version`; an incompatible one raises the index version. An upgrade keeps a segment's index version.
- Native RaBitQ may reuse raw cached payloads across FRI changes. Check that translated row views and selection still use the current remapping plan; exercise both cached and uncached reads across compaction.
- For budgeted IVF prewarm, check that only a verified branch head can reclaim retired entries of its logical index. Historical reads can use free capacity, and query-invisible segments referenced by the head must stay protected.
- Check `IndexMetadata::keyed_fields()` and `dependency_fields()` use: independent covering fields need not be a suffix of `fields`. Determine the result domain from persisted index details/version. FTS maintenance must also preserve the independently recorded posting format.
- Distributed FTS builds return independent segments with Lance-generated UUIDs. Check that incremental reindexing masks stale postings per segment and that deletion cleanup refreshes BM25 statistics.
- For shallow-clone optimization, exercise inherited and local segments together. Check that merged files belong to the clone and source files stay intact.
- For XTR, check unrefined cosine distances on quantized HNSW segments and apply range bounds to the combined document score. Plan the search for several partitions and check that scoring still receives each token's candidates in distance order.
- For a prefilter that allows at most `k` rows, compare the indexed result with a flat search over rows holding null, non-finite and, under cosine, zero vectors.
- A cosine search with a zero query vector returns no rows. Compare the flat, indexed, paged and direct segment paths, and a batch where only one query is zero.
- Check that raw and derived index listings bypass shared caches when the manifest ETag is absent. A recreated table at the same URI can reuse a version number. Quantized-refinement rankings must include the query and snapshot identity. Overlay exclusion and replay must use the same snapshot-local visibility selection. After a handle replaces its object store, session or base store parameters, an opened vector index must not keep reading through the old store.
- An operation that publishes from the handle's checked-out snapshot (restore, cleanup, a clone, a tag or branch created without a reference) must verify that snapshot against storage first. Exercise a handle opened before a drop and recreate, with and without a table UUID.
- Distributed optimization commit must receive the planning options in Rust/Python/Java so consolidation enforces complete coverage. Distinguish bounded suffix consolidation, which reuses the newest model, from selected-segment consolidation, which can retrain on differing models.
- PQ encoding must pick the nearest codeword by L2 for every metric, including rows appended by optimization. The metric only selects search scoring.
- For a vector segment merge, merge an output again and check recall against brute force. Packing or transposing codes twice corrupts them without an error. Each shard's recorded layout decides whether its codes are restored first.
- For delegated IVF-PQ builds, check the branch and snapshot used for training, encoding and native finalization. The packed codes must match the supplied model. Fragment workers take shared model arrays. Partition artifacts require a whole-dataset V3 build. Test PQ4 packing and root URI handoff in Python and Java. Closing an unfinished writer must leave no manifest.
- For compaction retries, check rewrite and repack publication independently. A timed-out manifest write can still publish, so an unknown phase must retain its staged files. For explicit per-file placement, check that the serial repack publishes one data replacement and preserves row addresses and index coverage across bases.

## Cross-language bindings

- Validation and logic live in the Rust core, not duplicated into the bindings; Python/Java stay thin wrappers.
- Parameter names are identical across Rust, Python, and Java — flag any rename that lands in only one.
- A Java fragment ID with its high bit set must round-trip from candidate pruning and split planning through JNI into a worker scan.
- For Python row-ID takes, exercise primitive and extension Arrow inputs. A null ID raises `TypeError` and a negative ID raises `OverflowError`, with the failing position counted across chunks.
- Mutually exclusive options are a single enum/mode, validated with a clear error; reject silent clamping of out-of-range inputs.
- A Python call that commits must raise `lance.commit.CommitConflictError` with `retryable` on a conflict, not a plain `OSError`.
- New API reads idiomatically per language (Pythonic named args; Java `XxxOptions`/builders and JavaBean `getXxx()` accessors).
- For Python index progress, check that a raising stage-start callback prevents publication and a full progress queue still lets lifecycle callbacks run. A callback error first delivered after completion is logged and preserves the operation's result.

## Error handling & code style (Rust core)

Call these out explicitly:

- `.unwrap()` / `.expect()` / `panic!()` / `assert!()` / `todo!()` / `unimplemented!()` in library (non-test) code — require `?` with a root-cause-matched `Error` variant (`invalid_input` / `corrupt_file` / `not_found` / `io`) and context-rich messages.
- `#[allow(dead_code)]` instead of deleting dead code; obsolete `pub(crate)`/private methods left behind once their replacement landed.
- `wrapping_add` / `wrapping_mul` on counters/IDs (want `checked_*`); `.is_none()`-then-`.unwrap()`; `unwrap_or(default)` on a required config lookup.
- Memory: collecting a `RecordBatch` stream into memory; `HashSet<u32>` / `Vec<Range<u64>>` where `RoaringBitmap` / `RowAddrTreeMap` belongs; deep clones of schemas/metadata that should be `Arc`-wrapped.

## Tests required

No bugfix or feature merges without tests. Verify:

- Cases that differ only in inputs use `rstest` / `@pytest.mark.parametrize`, added to existing test modules rather than overlapping new files.
- Multi-fragment dataset scenarios and NULL edge cases (null items, all-null/empty collections, null columns) for index changes.
- Vector index tests assert recall (`>= 0.5`), not just successful creation.
- Local unit-test cases stay under one second on typical developer hardware by reducing fixtures or splitting independent matrices, without relaxing assertions or recall thresholds.
- Backwards-compat changes read checked-in `test_data/` via `copy_test_data_to_tmp` with a version-asserting `datagen.py`.
- The automatic cross-version matrix selects stable releases only, including `min_version`. Reject pre-release boundaries in `python/python/tests/compat`; current-branch feature checks belong in ordinary unit or integration tests.
- A skipped test links a tracking issue — reject a bare `#[ignore]` / `@pytest.mark.skip` / `@Ignore`.
- Also review test economy and assertion quality:
  - Identify newly added tests that duplicate existing tests or each other; request merging into cases/loops when the only difference is fixture values, null density, or branch selection.
  - Verify each added test fails against the old behavior or directly protects a changed contract.
  - For resource-usage fixes, reject tests that only assert final output size if the bug was over-read, over-retention, or temporary buffer growth; require at least one assertion at the producer/helper level.
  - Prefer fewer tests with clear distinct coverage over many narrowly overlapping regression tests.

## Documentation drift

After a symbol or behavior move, search the PR for stale pointers and require updates to the relevant `AGENTS.md` (root + touched directory), the affected public doc comments/examples, and `docs/src/format/` + `protos/` whenever the format or messages change. `CLAUDE.md` aliases have been removed; do not require them. Treat blanket claims ("every helper is re-exported") with suspicion — verify them literally against the code.

## Comment hygiene

- Flag diff-relative comments — "previously", "the old `2 * hint` over-fetch", "instead of a hash set", "now uses" — in code and test docs alike. A comment must read correctly to someone who never saw the change; the before/after story belongs in the commit message or PR description.
- Flag comments that paraphrase an already-readable line or the assert below them instead of stating a why (invariant, non-local consumer, prevented failure). Ask for the reason or for deletion. Do not flag plain-language summaries above genuinely dense code (bit arithmetic, unsafe byte-offset math, multi-step iterator chains) — a comment that is faster to understand than the code it heads earns its place.

## Commit hygiene

- Conventional Commits: `<type>(<optional scope>): <subject>`, type one of `feat`, `fix`, `docs`, `perf`, `ci`, `test`, `build`, `style`, `chore`. Reject a non-imperative or mistyped subject.

## Rust gotchas

For Rust changes, the patterns below are LLM-prone defects to call out explicitly:

- **Lifetime laundering.** Reject functions whose returned reference is implicitly tied to a temporary or to an unrelated input — the borrow checker collapses both lifetimes to their intersection and the caller hits a `does not live long enough` error far from the signature. Ask for split lifetimes (`<'a, 'b>`) or owned data (`String`, `Vec<T>`).
- **Sync mutex in async paths.** Flag any `std::sync::Mutex` / `std::sync::RwLock` / `std::mpsc` whose guard or receiver can span an `.await`. Require `tokio::sync::*` (or `parking_lot` only where the critical section is provably sync).
- **Waiting inside `spawn_cpu`.** Reject channel waits, I/O, locks, or `block_on` in a CPU closure: a single-worker pool can deadlock. Waiting belongs in the surrounding async orchestration.
- **Drop in async paths.** A `Drop` impl that performs blocking or async-unsafe work inside an async path is a defect — silent rollback on a failed `commit().await?`, blocking I/O on an executor thread, panics from re-entry. Require an explicit `commit().await?` / `close().await?` / `shutdown().await?`, not implicit drop.
- **Unsafe without `// SAFETY:`.** Every `unsafe` block must carry a `// SAFETY:` comment naming the invariants the caller upholds (alignment, aliasing, lifetime, init state). `ptr::read` / `from_raw_parts` / `transmute` over external or Arrow bytes are the usual suspects.
- **Cancel-safety unanalyzed.** Inspect futures used inside `tokio::select!`, `timeout`, or task sets. Request an explicit invariant or isolation when cancellation can leave externally visible state half-written; do not require boilerplate cancel-safety comments on unrelated async functions.
- **Blanket impls in public APIs.** `impl<T: Trait> MyTrait for T` in a non-sealed public trait is a semver landmine — a downstream `impl MyTrait for Foo` conflicts the moment the upstream adds its own impl. Ask for concrete impls per type or a sealed trait.
- **Large stack values.** Returning `[T; N]` or binding `let x = [T; N];` with large `N` (rule of thumb: > ~16 KiB) belongs on the heap. NRVO is not guaranteed and debug builds will overflow. Expect `Vec<T>`, `vec![..; N].into_boxed_slice()`, or `Box::<[T]>::new_uninit_slice(N)` with explicit initialization and a `// SAFETY:` note around `assume_init()`. Reject `Box::<[T; N]>::new_zeroed()` patterns — they return `Box<MaybeUninit<_>>`, require unsafe `assume_init`, and are only sound when zero is a valid bit pattern for `T`.

## Out of scope — push back

- New dependencies where std or existing workspace crates suffice; unintentional `Cargo.lock` churn; optional/domain-specific deps not gated behind a Cargo feature.
- Reformatting of files outside the change's blast radius.
- Abstractions or generality added for hypothetical future features. The issue's stated scope is the source of truth.
