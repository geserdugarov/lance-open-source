# Distributed scan planning

This benchmark measures the cost of splitting one filtered Lance scan among
workers. It varies split size, worker handle reuse, scalar index use and the
metadata shipped with each assignment. Both runners verify the exact schema
and unordered rows, including duplicates, against an unsplit native scan.

[Proposed protocol](PROTOCOL.md) · [Standalone runner](multiprocessing.md) · [Cross-node checks](cluster.md) · [Issue #11499](https://github.com/lance-format/lance/issues/11499)

## Strategies

| Strategy | Driver | Worker | Direct comparison |
| --- | --- | --- | --- |
| `baseline` | List all live fragments | Open the pinned snapshot per fragment and scan by fragment | Ray repeats this as `baseline-repeat` to measure noise |
| `worker-fragment` | Plan one whole-fragment split per candidate | Open per split and scan physical slices | `baseline` |
| `worker-sized` | Cap splits at `target_rows` physical rows | Open per split and scan physical slices | `worker-fragment` |
| `worker-index-aware-N` | Group up to N indexed fragments, cap unindexed splits at `target_rows` | Same full reader | `worker-sized` |
| `worker-reused` | Same assignments as `worker-sized` | Keep one handle per URI and version in each worker session | `worker-sized` |
| `worker-no-index` | Same assignments as `worker-sized` | Open per split and disable worker scalar indices | `worker-sized` |
| `partial-fragment` | Serialize partial state for each whole-fragment split | Decode state and scan the supplied slices | `worker-fragment` |
| `partial-sized` | Serialize partial state for each row-capped split | Same partial reader | `worker-sized`, `worker-no-index`, `partial-fragment` |

All strategies apply the same projection, predicate, batch size and early
materialization. The driver plans with scalar indices enabled even when the
worker will skip index searches. Reader selection travels separately from the
pickled assignment. The three row-capped full readers get byte-identical
payloads. Each timed query pays for its own planning.

`plan_splits()` gives whole fragments. Row-capped splits use
`plan_splits(max_rows=target_rows)`. [Index-aware planning](../../../../docs/src/guide/read_and_write.md#size-splits-by-scalar-index-coverage)
uses `plan_splits(indexed_max_fragments=N, unindexed_max_rows=target_rows)`.
The bare name `worker-index-aware` selects 8. Ray expands the default strategy
list with caps 2, 8 and 32 for smoke and matrix, and 8 for stress. Override
those defaults with `--indexed-max-fragments 4 16`. For a subset use
`--arms worker-sized worker-index-aware-4`. Ray always adds both baseline
controls.

[Partial state](../../../../docs/src/guide/read_and_write.md#scan-splits-from-a-partial-table-state-in-rust)
contains a trimmed manifest, naming scheme and slices. The worker bypasses
session caches and scalar indices. It needs the same Lance version and the
original table location. On the pinned base, opening from state sends no
manifest request, including for dictionary columns. A named branch can still
read its branch reference. Replacing a table or recreating a branch under the
same name and version can redirect a full open. Partial state still refers to
the original data files, and missing files can fail a scan after output has
started. Discard failed reads. The campaign uses immutable, fingerprinted
fixtures.

## Reproduce

Run the comparison and its calibration on **one patched build**. Stock serves
as a separate full-reader equivalence check. The [benchmark binding](patches/pr13567-benchmark-binding.patch)
exposes the Rust partial scanner, sets batch size, materialization and the scan
callback, and captures storage counters at open. It preserves Rust's validation
of fragment IDs and physical bounds.

From the benchmark checkout, create two isolated build trees. The base includes
[slice validation](https://github.com/lance-format/lance/pull/13669) and
[manifest-free partial opens](https://github.com/lance-format/lance/pull/13700).

```sh
bench_checkout=$(git rev-parse --show-toplevel)
patch="$bench_checkout/python/python/ci_benchmarks/distributed_scan/patches/pr13567-benchmark-binding.patch"
base=7eeea12cb854637f4b686d54336f17114373fbdd
builds=$(mktemp -d)
git worktree add --detach "$builds/stock" "$base"
git worktree add --detach "$builds/partial" "$base"
git -C "$builds/partial" apply --index "$patch"
test "$(git -C "$builds/partial" write-tree)" = c4d777140522f8fabe4a1211a7b987ddc694c4c7
git -C "$builds/partial" commit -m 'perf(bench): expose partial table state to the scan benchmark'
for variant in partial stock; do
    (cd "$builds/$variant/python" && MATURIN_PEP517_ARGS='--profile release-with-debug' \
        make install UV_SYNC='uv sync --locked --python 3.12 --reinstall-package pylance')
done
```

Expose only the benchmark package from this checkout. Load Lance from each
build's environment. Keep generated JSON and CSV files outside Git.

```sh
bench_imports=$(mktemp -d)
ln -s "$bench_checkout/python/python/ci_benchmarks" "$bench_imports/ci_benchmarks"
export PYTHONPATH="$bench_imports" RAY_ENABLE_UV_RUN_RUNTIME_ENV=0
export LANCE_CPU_THREADS=2 LANCE_IO_THREADS=2 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
fixture_root="$HOME/dscan-fixtures"
run_dir=$(mktemp -d)
```

### Verify the build under test

Run the same suite on both builds. Only the binding-specific tests should
skip on stock. The suite checks snapshot replay, missing manifests, invalid
slices, worker filters, exact physical ranges, handle reuse, I/O accounting
and matched reports across independent Ray driver processes.

```sh
for variant in stock partial; do
    cd "$builds/$variant/python"
    uv run --no-sync --with 'ray==2.61.0' python -m pytest -q -rs --import-mode=importlib \
        "$bench_checkout/python/python/tests/test_distributed_scan_benchmark.py"
done
```

Run the smoke campaign on the patched build. It checks early close and a
ZoneMap predicate that retains two fragments across the BTree boundary.

```sh
cd "$builds/partial/python"
uv run --no-sync --with 'ray==2.61.0' python -m ci_benchmarks.distributed_scan.ray_benchmark \
    --data-dir "$fixture_root" --campaign smoke --output "$run_dir/smoke.json.gz"
uv run --no-sync python -m ci_benchmarks.distributed_scan.report \
    "$run_dir/smoke.json.gz" > "$run_dir/smoke.csv"
uv run --no-sync python -m ci_benchmarks.distributed_scan.partial_state_probe \
    --data-dir "$fixture_root" --output "$run_dir/probe.json"
```

The probe times `serialize_partial_state` for 128 one-row splits per pass
over 10, 100, 1,000 and 4,096 fragments. Each split names one fragment.
`serialization` records 25 passes after warmup, total encoded bytes and
median nanoseconds per split. This isolates the cost of walking the fragment
inventory for every call. `--driver-only` skips the separate worker tests
of metadata size, fresh and warm I/O and repeated scans without Ray.

## Timed protocol

| Campaign | Fixture and queries | Actors | Concurrent queries | Sessions | Queries per case × independent runs |
| --- | --- | ---: | --- | --- | --- |
| `smoke` | 4,096 rows in 64 fragments, partial coverage | 2 | 1, 2 | warm | 2 × 1 |
| `matrix` | 262,144 rows in 64 small, two large, or 16 skewed fragments, complete/partial/absent coverage | 4 | 1, 4 | warm | 96 × 5 |
| `stress` | 16,777,216 rows in 256 fragments, complete BTree coverage, selective filter | 8 | 1, 8, 32 | warm, fresh | 96 × 5 |

The row caps are 512, 32,768 and 262,144 respectively. All fixtures have
sparse deletions. The skewed layout puts half its rows in one fragment.
Matrix and smoke run selective and broad filters plus a prunable broad query.
That query retains two adjacent fragments in the small and skewed layouts and
only the second fragment in the large layout. The driver checks candidate IDs.

Each repetition starts a new driver, local Ray instance and actors. Strategies
are shuffled within each workload with a recorded seed. Workers receive tasks
round-robin, with at most one outstanding Arrow batch request per actor per
query. Each case begins with two isolated accounting queries. The first
verifies the data using fresh sessions. The second uses the same sessions.
Warm cases then run an extra warm-up wave. Fresh cases replace the driver
and worker sessions before each timed wave. A wave's concurrent queries share
those sessions and the OS page cache. [Standalone cache controls](multiprocessing.md#cache-control-and-its-limitations)

Latency runs from pinned open through end-of-stream. Driver `open_s`,
`split_s`, `state_s` and `pickle_s` time snapshot open, split planning,
state encoding and pickling. `planning_s` also includes Python bookkeeping.
`state_bytes` counts opaque states and `payload_bytes` counts entire pickled
assignments. The arrays for task initialization, first batch and handle opens
share completion order. Task times start at worker entry,
separately from time to first batch at the driver. Empty tasks have no first
batch. `worker_opens` counts full opens and partial decodes, excluding handle
hits. The CSV averages this count over queries, including those sharing a
handle within a wave.

`fresh_` and `warm_` read counts and bytes come from the isolated accounting
queries. Worker stages split storage I/O at snapshot open, reader creation and
end-of-stream. Prefetch may move reads across the last two stages. Concurrent
readers share counters, so timed storage totals cover the whole case.
The CSV also reports driver and actor CPU, absolute peak RSS, phase-local
driver growth when available, task skew and worker index searches.
[Calibration, paired ratios and decision rule](PROTOCOL.md)

## Earlier measurements

The [December 24 results](results/2026-12-24-pr13567/README.md) and
[reader checks](results/2026-12-24-pr13567/reader-checks.md) predate the
removal of per-split manifest requests. Their open I/O describes that build.

The [pilot](results/README.md), [three-build comparison](results/2026-12-14/README.md),
[December 15](results/2026-12-15-pr12666/README.md) and
[December 22](results/2026-12-22-pr12666/README.md) reports each pin the
runner used for that experiment.
