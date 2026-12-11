# Distributed operations in Lance

Lance supplies snapshot-scoped reads, worker-side writes and a manifest
commit path. A caller can execute the work in separate processes that share
storage. The table version determines which files and index segments each
reader sees. [Source revision](00-overview.md) · [Table runtime](../../rust/lance-table-runtime/README.md)

| Operation | Worker result | Publication or query completion |
| --- | --- | --- |
| Ingestion | `write_fragments` writes data files and returns fragment metadata. | A caller gathers the selected metadata and commits an `Overwrite` for creation or an `Append` to an existing dataset at a read version. [Distributed writes](../../docs/src/guide/distributed_write.md) |
| Merge insert | Python's `execute_uncommitted` returns a transaction and merge statistics. Java's `Dataset.mergeInsertUncommitted` returns an `UncommittedMergeInsertResult`. | Pass the prepared transaction to `LanceDataset.commit` in Python or the result to `Dataset.commitTransaction` in Java to preserve the row information used for conflict checks. [Python builder](../../python/python/lance/_dataset/merge_insert.py) · [Java dataset API](../../java/src/main/java/org/lance/Dataset.java) |
| Vector index creation | A fragment-scoped build returns an uncommitted segment. | The caller optionally merges compatible groups, then publishes one named index. [Creation and merge](05-distributed-vector-index-creation.md) |
| Bitmap index creation | Each fragment-scoped build writes `bitmap_page_lookup.lance` under a Lance-generated segment UUID. | Publish the returned segments with `commit_existing_index_segments`. Unpublished legacy shards must be rebuilt from their source fragments. [Segment builder](../../rust/lance/src/index/create.rs) · [Bitmap format and builder](../../rust/lance-index/src/scalar/bitmap.rs) |
| Index optimization | Build and merge tasks from `OptimizeIndicesPlan` return segment results. Bounded tasks support FMIndex, compatible v1 ZoneMap segments and JSON paths backed by BTree, Bitmap or NGram. | The caller commits the results with the planning options, including any selection of vector segment UUIDs. [Optimizer](../../rust/lance/src/index/optimize.rs) |
| Compaction | A planned task rewrites fragments or repacks columns within one fragment. Java's `Compaction.planCompactionGroups` accepts explicit fragment groups. Rust's `plan_groups_with_output_bases` can direct each group's rewrite to a registered storage base. | In a mixed run Lance commits the rewrite first, then the repack. Failures can carry a publication outcome for each phase. [Java planner](../../java/src/main/java/org/lance/compaction/Compaction.java) · [Rust planner](../../rust/lance/src/dataset/optimize/planner.rs) · [Compaction commit](../../rust/lance-table-runtime/src/optimize/commit.rs) |
| Explicit column placement | Rust's `plan_repack_columns_with_output_bases` groups top-level non-Blob fields by output file within each V2 fragment. Each group can use primary storage or a registered base. | One executor runs the whole plan serially and publishes one data replacement. Fragment IDs, physical row addresses and index coverage survive the move. [Repack API](../../rust/lance/src/dataset/optimize.rs) |
| Scans and vector search | A scanner can restrict reads to fragments or to physical row ranges within them, and a vector query to selected segment UUIDs. Its `plan_splits` divides a scan into such ranges, capped by physical rows or by bytes estimated from known data file sizes; a single row can exceed the byte cap. | Lance applies its snapshot's visibility and scoring rules to the requested scope. The caller owns dispatch and aggregation across processes. [Scanner API](../../python/python/lance/dataset.py) · [Search execution](03-index-on-disk-and-search.md) |
| Full-text search | Rust match, phrase and compound execution nodes accept `with_segment_partition_scopes` for explicitly selected segments. Workers can search disjoint lists of persistent postings partition IDs within one segment. | For distributed fuzzy matching, give workers the same corpus-wide `PreparedBm25Query` so token expansion and scoring agree. [Segment selection](../../rust/lance/src/io/exec/fts/selection.rs) · [Match execution](../../rust/lance/src/io/exec/fts/match_query.rs) |

When prewarming full-text positions, a worker processes selected segments
one at a time and bounds concurrent reads inside each partition. Requests
for postings alone can warm multiple segments in parallel. [Segment prewarm](../../rust/lance/src/index/prewarm.rs) · [Posting reads](../../rust/lance-index/src/scalar/inverted/index/posting_prewarm.rs)

Modern native Match and Phrase queries and direct indexed cursor pages
charge search allocations to the DataFusion task memory pool. A worker
using a finite pool can receive a retryable `ResourcesExhausted` error
when the pool refuses a reservation. [FTS execution](../../rust/lance/src/io/exec/fts/) · [Indexed pagination](../../rust/lance/src/dataset/scanner/pagination_exec.rs)

## Two writers and one publication

Both worker bodies run locally in this example. Each produces a data file
for the same new dataset. The publisher passes both sets of fragment
metadata to one commit. Reopening version 1 sees all four rows. [Fragment writer](../../python/python/lance/fragment.py) · [Distributed write guide](../../docs/src/guide/distributed_write.md)

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import lance
import pyarrow as pa
from lance.fragment import write_fragments

schema = pa.schema([("id", pa.int64()), ("text", pa.string())])
with TemporaryDirectory() as scratch:
    uri = str(Path(scratch) / "example.lance")
    worker_inputs = [
        pa.table({"id": [1, 2], "text": ["one", "two"]}, schema=schema),
        pa.table({"id": [3, 4], "text": ["three", "four"]}, schema=schema),
    ]
    fragments = []
    for batch in worker_inputs:
        fragments.extend(write_fragments(batch, uri, schema=schema))

    operation = lance.LanceOperation.Overwrite(schema, fragments)
    lance.LanceDataset.commit(uri, operation, read_version=0)
    dataset = lance.dataset(uri, version=1)
    assert len(dataset.get_fragments()) == 2
    assert sorted(dataset.to_table(columns=["id"])["id"].to_pylist()) == [1, 2, 3, 4]
```

## Snapshot boundaries

**Planning filtered scans.** Rust's `Dataset::candidate_fragment_ids`,
Python's `dataset.fragment_ids(filter=...)` and Java's
`Dataset.candidateFragmentIds(String filter)` use snapshot metadata to find
fragments that may match. Uncovered fragments and inconclusive cases stay
in the result. Java returns unsigned 32-bit IDs in an `int[]`. Pass their
bit patterns through to `ScanOptions.Builder.fragmentIds`, including IDs
that appear negative. Python's `scanner.scan_batches()` streams batches
tagged with their source fragment. [Fragment pruning](../../rust/lance/src/dataset/fragment_pruning.rs) · [Java dataset API](../../java/src/main/java/org/lance/Dataset.java) · [Tagged batches](../../python/python/lance/_dataset/scanner.py)

Bind values such as the query timestamp once, then apply the same predicate
on every worker at the pinned version. If the SQL uses a custom scalar
function, call Rust's `register_filter_function` in each process that plans
that filter string. Registration is process-local. A worker reusing a dataset
handle for a serialized filtered read can check it against the coordinator's
embedded manifest. [Filter function registry](../../rust/lance-datafusion/src/udf.rs) · [Snapshot identity](04-lance-versions.md)

For an eligible native scalar-index scan with stable row IDs, Lance can
apply offset and limit to the live matches in the requested fragment order.
The exported plan retains the limit so a distributed executor can apply
additional visibility rules before selecting the page. [Scan planner](../../rust/lance/src/dataset/scanner/plan.rs)

**Cursor pagination.** Rust's `Scanner::paginate` supports whole-snapshot
scans in manifest order, with an explicit sort, or with exact row-level
full-text search. Explicit sorts break ties by physical row address.
Full-text pages order by descending normalized score, then ascending
`_rowaddr`, including on stable-row-ID tables. Consume the page through
`try_into_stream_with_metadata` to clean EOF before reading
`QueryMetadata.next_page_token`. Resuming checks both the snapshot and
query. Custom fragment subsets, physical row selections and nearest-neighbor
queries remain outside the cursor API. [Page request](../../rust/lance/src/dataset/scanner/pagination.rs) · [Pagination execution](../../rust/lance/src/dataset/scanner/pagination_exec.rs)

**Search scope.** An explicit segment selection with no fragment restriction
searches the selected segments. For an ordinary full-table vector query,
Lance searches indexed candidates, uncovered fragments and stale rows inside
covered fragments. A newer overlay on the vector field can make one row stale
while its neighbors remain searchable in the segment. With `fast_search=True`,
Lance excludes that stale entry and skips the flat fallback that would read
its new value. Fragment coverage alone cannot describe this selection.
[Vector planner](../../rust/lance/src/dataset/scanner/vector.rs) · [Overlay visibility](../../rust/lance/src/index/visibility.rs)

Rust workers can call `Dataset::resolve_vector_target` on the pinned
snapshot. The target supplies segment ownership, fallback fragments and
stale overlay addresses. `search_vector_segment` returns logical row IDs
and distances tagged with their score domain. Direct full-text search can
share a prepared BM25 scorer. Exact scalar filtering returns a physical
row-address mask or `RequiresResidual` when the index cannot answer the
whole predicate in scope. [Retrieval APIs](../../rust/lance/src/dataset/retrieval/mod.rs)

**Publication and retention.** All publishers for a table must use the same
commit protocol. A registered object-store provider can declare its default
commit handler. An explicitly supplied handler or external coordinator takes
precedence. [Provider contract](../../rust/lance-io/src/object_store/providers.rs) · [Commit handler resolution](../../rust/lance-table/src/io/commit.rs)

Writing a fragment or segment precedes publication. A failed worker can
leave an unreferenced file behind. On a returned build error, Lance makes a
best-effort cleanup of segment directories whose UUIDs it allocated. A caller
that supplied a UUID owns its directory. Cancellation and process loss can
also leave files behind. A source tag retains the selected manifest and its
referenced files. Uncommitted index files have a separate seven-day cleanup
grace period, which `delete_unverified=True` waives. By default cleanup
reports an error on an old tagged version.
`error_if_tagged_old_versions=False` lets it clean around retained tags.
[Index build cleanup](../../rust/lance/src/index/create.rs) · [Cleanup policy](../../rust/lance/src/dataset/cleanup.rs) · [File classification](../../rust/lance/src/dataset/cleanup/file_verdict.rs)

**Scalar index maintenance.** A pure FMIndex merge copies and renumbers
existing partitions, preserving their Burrows–Wheeler and suffix-array data.
Tombstones keep document positions stable when addresses are removed. A staged
merge that needs tagged fragment-reuse translation rebuilds the affected
coverage from the current snapshot. [FMIndex partition merge](../../rust/lance-index/src/scalar/fmindex.rs) · [Staged FMIndex merge](../../rust/lance/src/index/scalar/fmindex.rs)

For JSON path indices, updates use the persisted extracted key type.
Bounded optimization delegates to the BTree, Bitmap or NGram merger after
checking that segments share the path and have compatible targets. A pure
consolidation can reuse the backing index data. If
compaction moved rows covered by a staged NGram-backed JSON segment, the
publisher must rebuild that segment from the current dataset. Lance checks
the backing type and coverage per segment, including when a concurrent
commit forces a rebase. [JSON segment merger](../../rust/lance/src/index/scalar/json.rs) · [Segment publication](../../rust/lance/src/index/lifecycle.rs) · [Conflict checks](../../rust/lance-table-runtime/src/commit/conflict_resolver/check/create_index.rs)

**Recovering compaction.** Rust's `commit_compaction_with_outcome` and
Python's `CompactionCommitError` expose separate `rewrite` and `repack`
outcomes on failure. A published phase carries its version and metrics. If
publication is unknown after a timeout, the manifest write may still land.
Reconcile that phase with the table before retrying its tasks. [Rust commit API](../../rust/lance/src/dataset/optimize.rs) · [Python phase outcomes](../../python/python/lance/optimize.py)

Python's `reclaim_dead_columns=True` selects up to one eligible primary-storage
V2 file per fragment with both dead slots and live columns. For example, after
an embedding is recomputed, this can remove its old column from a shared file
while leaving the replacement embedding file in place. Older snapshots retain
their files until cleanup. Whole-fragment rewrites take precedence when both
kinds of work are eligible. [Compaction options and examples](../../docs/src/guide/read_and_write.md)

**Retrying an append.** Rust's `CommitBuilder::with_append_idempotency_property`
deduplicates an individual append to an existing branch. Every attempt must
use the same nonempty property value and original read version. If that append
already committed, the error exposes its version. Retain the intervening
transaction history so the check can establish the outcome.
Each external transaction file has a fresh per-attempt filename. For
recovery, follow the committed manifest and read the logical transaction
UUID or idempotency property from its transaction record. A custom Rust
commit handler can receive that UUID and the original read version through
`commit_with_transaction_id` for both inline and external transactions.
History reads on a named branch verify its identity if the name and version
are reused after branch recreation. [Commit builder](../../rust/lance-table-runtime/src/commit/builder.rs) · [Commit handler](../../rust/lance-table/src/io/commit.rs) · [Transaction records](../../rust/lance-table-runtime/src/commit/publish.rs)

**Concurrent action sets.** A `CompositeOperation` must carry the nonzero
version it read. Lance compares the manifest entries each step depends on
across the commit window. It also checks facts recorded by intervening
transactions, such as inserted rows or written keys. Conflict messages name
the affected user steps. If applying the actions to the latest manifest
fails after a concurrent commit, Lance replays them at their read version.
Success there yields a retryable conflict. Rejection at both versions
preserves the latest rejection. An unsupported feature or a failure to load
replay inputs surfaces its own error. [Action-set conflict window](../../rust/lance-table/src/transaction/action/footprint/window.rs) · [Commit conflict classification](../../rust/lance-table-runtime/src/commit/transaction.rs)
