# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Fixtures, case configuration and harness of the distributed scan benchmark."""

import csv
import gc
import gzip
import json
import multiprocessing
import os
import pickle
import shutil
import subprocess
import sys
import time
import weakref
from functools import partial
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import SimpleNamespace

import ci_benchmarks.distributed_scan.harness as harness
import lance
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from ci_benchmarks.distributed_scan import fixtures, resources
from ci_benchmarks.distributed_scan.__main__ import main
from ci_benchmarks.distributed_scan.config import (
    BATCH_SIZE_MAX,
    CPU_THREADS_MAX,
    FRAGMENT_ROWS_MAX,
    FRAGMENTS_MAX,
    IO_THREADS_MAX,
    ROWS_MAX,
    TRANSPORT_CAPACITY_MAX,
    FixtureSpec,
    PoolConfig,
    QuerySpec,
    RunConfig,
)
from ci_benchmarks.distributed_scan.environment import import_paths, lance_settings
from ci_benchmarks.distributed_scan.fixtures import (
    fixture_name,
    fragment_sizes,
    generate_rows,
    get_fixture,
)
from ci_benchmarks.distributed_scan.harness import (
    Coordinator,
    DistributedScanError,
    WorkerExitedError,
    WorkerPool,
    assert_same_multiset,
    native_scan,
    percentile,
    run_case,
)
from ci_benchmarks.distributed_scan.planning import (
    WorkerSession,
    default_strategies,
    plan,
    strategy,
)
from ci_benchmarks.distributed_scan.ray_benchmark import main as ray_campaign
from ci_benchmarks.distributed_scan.ray_benchmark import pruned_range
from ci_benchmarks.distributed_scan.report import PAIRED_METRICS, paired_rows
from ci_benchmarks.distributed_scan.report import main as report

# Five fragments: one large and four small, the first three indexed, with
# scattered deletions, NULL keys and payloads, and repeated keys.
SKEWED_PARTIAL = FixtureSpec(4000, "skewed", "partial", "sparse", fragments=5)

HAS_PLAN_SPLITS = hasattr(lance.LanceScanner, "plan_splits")
requires_plan_splits = pytest.mark.skipif(
    not HAS_PLAN_SPLITS,
    reason="LanceScanner.plan_splits required (https://github.com/lance-format/lance/pull/12372)",
)
HAS_PARTIAL_STATE = hasattr(lance.lance._Dataset, "serialize_partial_state")
requires_partial_state = pytest.mark.skipif(
    not HAS_PARTIAL_STATE,
    reason="partial state binding required (https://github.com/lance-format/lance/pull/13567)",
)
ARM_PARAMS = [
    pytest.param(
        arm,
        marks=[
            mark
            for needed, mark in (
                (arm.startswith("partial-"), requires_partial_state),
                (arm != "baseline", requires_plan_splits),
            )
            if needed
        ],
    )
    for arm in default_strategies()
]
# The arms whose skip conditions are all false on this build.
AVAILABLE_ARMS = [
    param.values[0]
    for param in ARM_PARAMS
    if not any(mark.args[0] for mark in param.marks)
]

requires_process_measurement = pytest.mark.skipif(
    not resources.AVAILABLE,
    reason="the harness measures its processes with the POSIX resource module",
)
requires_page_cache_drop = pytest.mark.skipif(
    not hasattr(os, "posix_fadvise"),
    reason="the cold cache state drops the page cache with os.posix_fadvise",
)


@pytest.fixture(scope="module")
def data_dir(tmp_path_factory):
    return tmp_path_factory.mktemp("distributed_scan")


@pytest.fixture(scope="module")
def skewed_partial(data_dir):
    return get_fixture(data_dir, SKEWED_PARTIAL)


@pytest.fixture(scope="module")
def pool():
    config = PoolConfig(
        workers=2,
        local_concurrency=2,
        lance_cpu_threads=2,
        lance_io_threads=2,
        transport_capacity=4,
    )
    with WorkerPool(config) as pool:
        yield pool


def _run_one(pool, fixture, query):
    run = RunConfig(queries=1, warmup_queries=0)
    (result,) = Coordinator(pool, fixture, query).run(run, 1, "test", retain=True)
    return result


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        (FixtureSpec(10, "tiny", "absent", "none", fragments=4), [3, 3, 2, 2]),
        (FixtureSpec(9, "large", "absent", "none"), [5, 4]),
        (SKEWED_PARTIAL, [2000, 500, 500, 500, 500]),
    ],
    ids=["tiny", "large", "skewed"],
)
def test_fragment_sizes(spec, expected):
    assert fragment_sizes(spec) == expected
    assert spec.largest_fragment_rows == max(expected)


def test_generated_rows_do_not_depend_on_chunk_boundaries():
    assert generate_rows(0, 200).slice(70).equals(generate_rows(70, 200))


@pytest.mark.parametrize(
    "row_id",
    [(2**63 - 1) // 7919 + 1, ROWS_MAX - 1],
    ids=["key_product_beyond_int64", "last_id"],
)
def test_generated_values_follow_the_documented_formulas(row_id):
    (row,) = generate_rows(row_id, row_id + 1).to_pylist()
    length = (row_id * 37) % 97
    letters = "".join(chr(ord("a") + (row_id + k) % 26) for k in range(length))
    assert row == {
        "id": row_id,
        "key": None if row_id % 23 == 0 else (row_id * 7919) % 1000,
        "payload": None if row_id % 31 == 0 else letters,
    }


def test_fixture_is_described_and_reused(data_dir, skewed_partial):
    info = skewed_partial
    assert info.uri == str(data_dir.resolve() / fixture_name(SKEWED_PARTIAL))
    assert info.fragment_rows == [2000, 500, 500, 500, 500]
    assert info.indexed_fragment_ids == info.fragment_ids[:3]
    assert info.removed_fragment_ids == []
    assert info.deleted_rows == len(range(3, 4000, 101))
    assert info.live_rows == 4000 - info.deleted_rows
    assert get_fixture(data_dir, SKEWED_PARTIAL) == info

    table = lance.dataset(info.uri, version=info.version).to_table()
    keys = table["key"]
    assert keys.null_count > 0
    assert len(keys.unique()) < len(keys)
    payload = table["payload"]
    assert payload.null_count > 0
    lengths = pc.utf8_length(payload)
    assert (pc.min(lengths).as_py(), pc.max(lengths).as_py()) == (0, 96)


def test_fixture_is_generated_and_validated_in_bounded_batches(tmp_path, monkeypatch):
    # Row generation, deletion accounting and the index comparison's buffers
    # are the per-row work.
    batch_rows = []
    rows_for_ids, deleted = fixtures._rows_for_ids, fixtures._deleted
    id_chunks = fixtures._id_chunks

    def recorded_rows(ids):
        batch_rows.append(len(ids))
        return rows_for_ids(ids)

    def recorded_deleted(spec, ids):
        batch_rows.append(len(ids))
        return deleted(spec, ids)

    def recorded_chunks(scanner):
        for chunk in id_chunks(scanner):
            batch_rows.append((chunk if chunk.base is None else chunk.base).size)
            yield chunk

    monkeypatch.setattr(fixtures, "BATCH_ROWS", 7)
    monkeypatch.setattr(fixtures, "_rows_for_ids", recorded_rows)
    monkeypatch.setattr(fixtures, "_deleted", recorded_deleted)
    monkeypatch.setattr(fixtures, "_id_chunks", recorded_chunks)
    # Batches of 7 rows straddle the boundaries of the 10-row fragments.
    spec = FixtureSpec(40, "tiny", "partial", "sparse", fragments=4)
    fixture = get_fixture(tmp_path, spec)
    assert fixture.fragment_rows == [10, 10, 10, 10]
    assert (fixture.deleted_rows, fixture.live_rows) == (1, 39)
    assert batch_rows and max(batch_rows) <= 7


def test_fragment_removed_by_deletions_is_accounted(tmp_path):
    # Row 3 is the only row of the last fragment.
    spec = FixtureSpec(4, "tiny", "complete", "sparse", fragments=4)
    fixture = get_fixture(tmp_path, spec)
    assert fixture.removed_fragment_ids == [3]
    assert fixture.fragment_ids == fixture.indexed_fragment_ids == [0, 1, 2]
    assert (fixture.deleted_rows, fixture.live_rows) == (1, 3)
    # The index still lists the removed fragment, which coverage must ignore.
    (index,) = lance.dataset(fixture.uri).describe_indices()
    assert 3 in {i for segment in index.segments for i in segment.fragment_ids}
    assert get_fixture(tmp_path, spec) == fixture


def _rewrite_payload_into_its_own_files(uri):
    # Same values under the same name, but a second data file per fragment.
    dataset = lance.dataset(uri)
    dataset.add_columns({"copied_payload": "payload"})
    dataset.drop_columns(["payload"])
    dataset.alter_columns({"path": "copied_payload", "name": "payload"})


def _rewrite(uri, data_storage_version, payload_metadata=None):
    """Write the same rows, fragments, version and config in other files."""
    config = lance.dataset(uri).config()
    shutil.rmtree(uri)
    rows = generate_rows(0, 2000)
    if payload_metadata is not None:
        column = rows.schema.get_field_index("payload")
        field = rows.schema.field(column).with_metadata(payload_metadata)
        rows = rows.set_column(column, field, rows.column(column))
    dataset = lance.write_dataset(
        rows,
        uri,
        max_rows_per_file=1000,
        data_storage_version=data_storage_version,
    )
    if payload_metadata is not None:
        # The metadata only steered the writer; without it only the files differ.
        dataset.update_field_metadata({"payload": {}}, replace=True)
    dataset.update_config(config)


def _replace_with_partial_coverage(uri):
    # Identical rows, fragments and index definition; only coverage differs.
    partial_spec = FixtureSpec(2000, "large", "partial", "none")
    partial = get_fixture(Path(uri).parent / "partial", partial_spec)
    shutil.rmtree(uri)
    shutil.copytree(partial.uri, uri)


def _replace_key_index_with_id_index(uri):
    dataset = lance.dataset(uri)
    dataset.drop_index("key_idx")
    dataset.create_scalar_index("id", "BTREE", name="key_idx")


def _replace_index_files(uri, remap_keys, record_fingerprint=False):
    """Overwrite key_idx's files with a valid BTree built from remapped keys."""

    def index_path(dataset):
        (segment,) = dataset.describe_indices()[0].segments
        return Path(dataset.uri) / "_indices" / str(segment.uuid)

    rows = generate_rows(0, 2000)
    keys = remap_keys(rows["key"])
    other_rows = rows.set_column(1, rows.schema.field("key"), keys)
    other_uri = Path(uri).parent / "other.lance"
    other = lance.write_dataset(other_rows, other_uri, max_rows_per_file=1000)
    other.create_scalar_index("key", "BTREE", name="key_idx")
    dataset = lance.dataset(uri)
    shutil.copytree(index_path(other), index_path(dataset), dirs_exist_ok=True)
    if record_fingerprint:
        dataset.update_config(fixtures._generation_record(dataset))


def _shallow_clone_with_local_copies(uri):
    # Local copies of every data file do not stop the clone from reading the
    # backing dataset's files through its base path.
    backing = Path(uri).rename(Path(uri).parent / "backing.lance")
    dataset = lance.dataset(backing)
    dataset.shallow_clone(uri, dataset.version)
    shutil.copytree(backing / "data", Path(uri) / "data")


def _move_data_behind_a_symlink(uri):
    # Before lance#12258, Lance reads the same bytes through the link, but a
    # cold run's cache drop does not follow it.
    data = Path(uri) / "data"
    moved = data.rename(Path(uri).parent / "moved-data")
    data.symlink_to(moved, target_is_directory=True)


def _swap_keys_100_and_101(keys):
    # No benchmark predicate tells these two keys apart.
    swapped = pc.if_else(pc.equal(keys, 101), 100, keys)
    return pc.if_else(pc.equal(keys, 100), 101, swapped)


def _rewrite_with_rows_3_and_4_swapped(uri):
    # Deleting row 3 hides the swap from the live values, counts and coverage.
    shutil.rmtree(uri)
    order = np.arange(2000)
    order[[3, 4]] = [4, 3]
    rows = generate_rows(0, 2000).take(pa.array(order))
    dataset = lance.write_dataset(rows, uri, max_rows_per_file=1000)
    dataset.create_scalar_index("key", "BTREE", name="key_idx")
    dataset.delete("id % 101 = 3")


@pytest.mark.parametrize(
    ("coverage", "deletions", "tamper", "message"),
    [
        (
            "partial",
            "none",
            lambda uri: lance.dataset(uri).delete("id = 0"),
            "fragments",
        ),
        (
            "partial",
            "sparse",
            _rewrite_payload_into_its_own_files,
            r"data files of fragments \[0, 1\] are not one Lance 2.2 file",
        ),
        (
            "absent",
            "none",
            partial(_rewrite, data_storage_version="2.0"),
            r"fragment 0 has \(fields, format\) \[\(\[0, 1, 2\], '2.0'\)\]",
        ),
        # The rows decode identically, but a scan reads about 3x the bytes.
        (
            "absent",
            "none",
            partial(
                _rewrite,
                data_storage_version="2.2",
                payload_metadata={"lance-encoding:compression": "none"},
            ),
            "data files differ from the fingerprint",
        ),
        # Metadata-only commits leave every file in place but rewrite the
        # manifest that opening the pinned version reads.
        (
            "complete",
            "sparse",
            lambda uri: lance.dataset(uri).update_metadata({"note": "x" * 4096}),
            r"latest version \d+ is not the generated version",
        ),
        (
            "absent",
            "none",
            lambda uri: lance.dataset(uri).update_config({"note": "x"}),
            r"latest version \d+ is not the generated version",
        ),
        (
            "absent",
            "none",
            _shallow_clone_with_local_copies,
            # Since lance#12258, Lance itself refuses to open the clone.
            r"(base paths \['.*backing.lance'\] outside the fixture directory"
            r"|opening it failed: .*backing.lance is outside dataset)",
        ),
        (
            "absent",
            "none",
            _move_data_behind_a_symlink,
            r"1 symbolic links inside the fixture directory, starting with \['data'\]",
        ),
        # The files are untouched, but every scanned batch carries the metadata.
        (
            "absent",
            "none",
            lambda uri: lance.dataset(uri).update_field_metadata(
                {"payload": {"description": "x" * 4096}}
            ),
            "schema",
        ),
        (
            "complete",
            "none",
            _replace_with_partial_coverage,
            r"indexed fragments \[0\] != expected \[0, 1\]",
        ),
        (
            "absent",
            "none",
            lambda uri: lance.dataset(uri).create_scalar_index(
                "key", "BTREE", name="extra"
            ),
            "indices",
        ),
        ("complete", "none", _replace_key_index_with_id_index, "indices"),
        (
            "complete",
            "sparse",
            _rewrite_with_rows_3_and_4_swapped,
            "ids 0..999 are not at their row addresses",
        ),
        (
            "absent",
            "none",
            lambda uri: shutil.rmtree(Path(uri) / "_versions"),
            "opening it failed: .*_versions",
        ),
        (
            "partial",
            "none",
            lambda uri: shutil.rmtree(Path(uri) / "_indices"),
            # Only the error type: its message is worded by the platform.
            "reading it failed: FileNotFoundError: ",
        ),
        (
            "absent",
            "sparse",
            lambda uri: next((Path(uri) / "data").glob("*.lance")).unlink(),
            "reading it failed: .*Not found",
        ),
        (
            "complete",
            "none",
            partial(_replace_index_files, remap_keys=_swap_keys_100_and_101),
            "index files differ from the fingerprint",
        ),
        # Even with a matching fingerprint, the cases' answers must hold.
        (
            "complete",
            "none",
            partial(
                _replace_index_files,
                remap_keys=lambda keys: pc.add(keys, 1),
                record_fingerprint=True,
            ),
            "'key = 17' through key_idx returns other rows",
        ),
    ],
    ids=[
        "extra_deletion",
        "payload_in_its_own_files",
        "other_file_format",
        "uncompressed_payload",
        "table_metadata",
        "config_entry",
        "shallow_clone",
        "data_behind_a_symlink",
        "payload_field_metadata",
        "partial_coverage_for_complete",
        "unexpected_index",
        "index_on_other_column",
        "deleted_row_offset",
        "missing_manifests",
        "missing_index_files",
        "missing_data_file",
        "index_with_swapped_keys",
        "fingerprinted_index_with_shifted_keys",
    ],
)
def test_fixture_rejects_a_changed_dataset(
    tmp_path, coverage, deletions, tamper, message
):
    spec = FixtureSpec(2000, "large", coverage, deletions)
    tamper(get_fixture(tmp_path, spec).uri)
    with pytest.raises(ValueError, match=f"does not match .*{message}") as raised:
        get_fixture(tmp_path, spec)
    # A read failure keeps the read error as the cause; a mismatch has none.
    text = str(raised.value)
    is_read_failure = "opening it failed: " in text or "reading it failed: " in text
    assert (raised.value.__cause__ is not None) == is_read_failure


def test_fingerprints_do_not_depend_on_the_path_separator(tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "part.lance").write_bytes(b"fixture bytes")
    posix = PurePosixPath("data", "part.lance")
    windows = PureWindowsPath("data", "part.lance")
    assert fixtures._sha256(tmp_path, [posix]) == fixtures._sha256(tmp_path, [windows])


def test_fixture_rejects_an_index_a_case_cannot_search(tmp_path, monkeypatch):
    spec = FixtureSpec(2000, "large", "complete", "none")
    get_fixture(tmp_path, spec)
    # key_idx still covers every fragment, but Lance plans this predicate as a
    # flat scan, which would answer it correctly while measuring no index.
    monkeypatch.setitem(fixtures.SCANS, "selective", "key + 1 = 18")
    with pytest.raises(ValueError, match=r"'key \+ 1 = 18' is not answered through"):
        get_fixture(tmp_path, spec)


INT64 = np.iinfo(np.int64)


@pytest.mark.parametrize(
    ("column", "values", "message"),
    [
        ("key", [999] * 10, "ids 0..9 differ from the generator"),
        # Adjacent differences of these IDs overflow int64.
        (
            "id",
            [0, INT64.max, INT64.min, -1, 4, 5, 6, 7, 8, 9],
            "ids 0..9 after -1 are not the fixture's live ids in order",
        ),
    ],
    ids=["values", "ids"],
)
def test_fixture_rejects_unrelated_contents_of_the_same_shape(
    tmp_path, column, values, message
):
    spec = FixtureSpec(10, "large", "absent", "none", fragments=1)
    rows = generate_rows(0, 10)
    index = rows.schema.get_field_index(column)
    unrelated = rows.set_column(index, rows.schema.field(index), pa.array(values))
    lance.write_dataset(unrelated, tmp_path / fixture_name(spec))
    with pytest.raises(ValueError, match=message):
        get_fixture(tmp_path, spec)


def test_fixture_published_concurrently_is_reused(tmp_path, monkeypatch):
    spec = FixtureSpec(10, "large", "absent", "none")
    write_fixture = fixtures._write_fixture
    published = []

    def publish_while_staging(path, spec):
        monkeypatch.setattr(fixtures, "_write_fixture", write_fixture)
        published.append(get_fixture(tmp_path, spec))
        write_fixture(path, spec)

    monkeypatch.setattr(fixtures, "_write_fixture", publish_while_staging)
    assert get_fixture(tmp_path, spec) == published[0]
    assert [path.name for path in tmp_path.iterdir()] == [fixture_name(spec)]


def test_partial_coverage_needs_covered_and_uncovered_fragments(tmp_path):
    # Deleting row 3 removes the only uncovered fragment, [3].
    spec = FixtureSpec(4, "skewed", "partial", "sparse", fragments=3)
    with pytest.raises(ValueError, match=r"leave 2 of 2 live fragments indexed"):
        get_fixture(tmp_path, spec)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("projection", "columns"),
    [("narrow", ["key"]), ("variable_width", ["id", "key", "payload"])],
    ids=["narrow", "variable_width"],
)
@pytest.mark.parametrize(
    ("scan", "predicate", "min_fraction", "max_fraction"),
    [
        ("full", None, 1.0, 1.0),
        ("selective", pc.field("key") == 17, 1e-4, 0.01),
        ("broad", pc.field("key") >= 50, 0.9, 0.95),
        ("empty", pc.field("key") < 0, 0.0, 0.0),
    ],
    ids=["full", "selective", "broad", "empty"],
)
def test_query_cases_select_the_documented_rows(
    skewed_partial, scan, predicate, min_fraction, max_fraction, projection, columns
):
    query = QuerySpec(scan, projection)
    live = pa.array(np.arange(SKEWED_PARTIAL.rows) % 101 != 3)
    expected = generate_rows(0, SKEWED_PARTIAL.rows).filter(live)
    live_rows = expected.num_rows
    if predicate is not None:
        expected = expected.filter(predicate)
    expected = expected.select(columns)
    dataset = lance.dataset(skewed_partial.uri, version=skewed_partial.version)
    actual = dataset.to_table(columns=query.columns, filter=query.filter)
    assert actual.column_names == columns
    order = [(column, "ascending") for column in columns]
    assert actual.sort_by(order).equals(expected.sort_by(order))
    assert min_fraction <= actual.num_rows / live_rows <= max_fraction


@pytest.mark.parametrize(
    ("make_config", "message"),
    [
        pytest.param(
            lambda: PoolConfig(workers=0), "workers must be >= 1", id="workers"
        ),
        pytest.param(
            lambda: PoolConfig(workers=True), "workers must be an integer", id="bool"
        ),
        pytest.param(
            lambda: PoolConfig(local_concurrency=0),
            "local_concurrency must be >= 1",
            id="local_concurrency",
        ),
        pytest.param(
            lambda: PoolConfig(lance_cpu_threads=0),
            "lance_cpu_threads must be >= 1",
            id="lance_threads",
        ),
        pytest.param(
            lambda: PoolConfig(transport_capacity=0),
            "transport_capacity must be >= 1",
            id="transport",
        ),
        pytest.param(
            lambda: PoolConfig(transport_capacity=TRANSPORT_CAPACITY_MAX + 1),
            f"transport_capacity must be <= {TRANSPORT_CAPACITY_MAX}",
            id="transport_beyond_semaphore",
        ),
        pytest.param(
            lambda: PoolConfig(lance_cpu_threads=CPU_THREADS_MAX + 1),
            f"lance_cpu_threads must be <= {CPU_THREADS_MAX}",
            id="cpu_threads_beyond_runtime",
        ),
        pytest.param(
            lambda: PoolConfig(lance_io_threads=IO_THREADS_MAX + 1),
            f"lance_io_threads must be <= {IO_THREADS_MAX}",
            id="io_threads_beyond_scheduler",
        ),
        pytest.param(
            lambda: PoolConfig(start_timeout_s=float("nan")),
            "start_timeout_s must be a finite number",
            id="nan_start_timeout",
        ),
        pytest.param(
            lambda: PoolConfig(start_timeout_s=10**400),
            r"start_timeout_s must be .* <= threading.TIMEOUT_MAX",
            id="start_timeout_beyond_float",
        ),
        pytest.param(
            lambda: RunConfig(concurrent_queries=0),
            "concurrent_queries must be >= 1",
            id="concurrent_queries",
        ),
        pytest.param(
            lambda: RunConfig(warmup_queries=-1),
            "warmup_queries must be >= 0",
            id="warmup_queries",
        ),
        pytest.param(
            lambda: RunConfig(verify="yes"), "verify must be a bool", id="verify"
        ),
        pytest.param(
            lambda: RunConfig(cache_state="lukewarm"),
            "cache_state must be one of",
            id="cache_state",
        ),
        pytest.param(lambda: RunConfig(arm="unknown"), "unknown strategy", id="arm"),
        pytest.param(
            lambda: RunConfig(arm="worker-index-aware-0"), "unknown strategy", id="cap"
        ),
        pytest.param(
            lambda: RunConfig(arm="worker-reused", cache_state="cold"),
            "needs a warm session",
            id="cold-reuse",
        ),
        pytest.param(
            lambda: RunConfig(close_after_batches=0),
            "close_after_batches must be >= 1",
            id="close_after_batches",
        ),
        pytest.param(
            lambda: RunConfig(idle_timeout_s=float("inf")),
            "idle_timeout_s must be a finite number",
            id="infinite_idle_timeout",
        ),
        pytest.param(
            lambda: QuerySpec("everything", "narrow"), "scan must be one of", id="scan"
        ),
        pytest.param(
            lambda: QuerySpec([], "narrow"),
            r"scan must be one of \['broad', 'empty', 'full', 'selective'\], got \[\]",
            id="unhashable_scan",
        ),
        pytest.param(
            lambda: QuerySpec("full", "wide"), "projection must be one of", id="columns"
        ),
        pytest.param(
            lambda: QuerySpec("full", "narrow", batch_size=0),
            "batch_size must be >= 1",
            id="batch_size",
        ),
        pytest.param(
            lambda: QuerySpec("full", "narrow", batch_size=BATCH_SIZE_MAX + 1),
            f"batch_size must be <= {BATCH_SIZE_MAX}",
            id="batch_size_beyond_planner",
        ),
        pytest.param(
            lambda: FixtureSpec(3, "tiny", "absent", "none", 4),
            r"rows \(3\) must be >= fragments \(4\)",
            id="empty_fragment",
        ),
        pytest.param(
            lambda: FixtureSpec(9, "skewed", "absent", "none", 1),
            "'skewed' needs at least 2 fragments",
            id="skewed",
        ),
        pytest.param(
            lambda: FixtureSpec(5, "skewed", "absent", "none", 5),
            "too small for a skewed layout",
            id="skewed_small_fragments",
        ),
        pytest.param(
            lambda: FixtureSpec(9, "large", "partial", "none", 1),
            "'partial' needs at least 2 fragments",
            id="partial",
        ),
        pytest.param(
            lambda: FixtureSpec(FRAGMENT_ROWS_MAX + 1, "large", "absent", "none", 1),
            f"holds {FRAGMENT_ROWS_MAX + 1} rows, more than Lance's fragment capacity",
            id="fragment_beyond_capacity",
        ),
        pytest.param(
            lambda: FixtureSpec(
                FRAGMENTS_MAX + 1, "tiny", "absent", "none", FRAGMENTS_MAX + 1
            ),
            f"fragments must be <= {FRAGMENTS_MAX}",
            id="fragments_beyond_ids",
        ),
        pytest.param(
            lambda: FixtureSpec(ROWS_MAX + 1, "large", "absent", "none", 2**31 + 1),
            f"rows must be <= {ROWS_MAX}",
            id="rows_beyond_int64_ids",
        ),
        pytest.param(
            lambda: FixtureSpec(2 * FRAGMENT_ROWS_MAX + 2, "skewed", "absent", "none"),
            f"holds {FRAGMENT_ROWS_MAX + 1} rows, more than Lance's fragment capacity",
            id="skewed_fragment_beyond_capacity",
        ),
    ],
)
def test_invalid_configuration_fails_clearly(make_config, message):
    with pytest.raises(ValueError, match=message):
        make_config()


def test_largest_counts_are_accepted_by_their_consumers(skewed_partial, tmp_path):
    pool = PoolConfig(transport_capacity=TRANSPORT_CAPACITY_MAX)
    multiprocessing.get_context("spawn").BoundedSemaphore(pool.transport_capacity)
    query = QuerySpec("broad", "variable_width", batch_size=BATCH_SIZE_MAX)
    dataset = lance.dataset(skewed_partial.uri, version=skewed_partial.version)
    scanner = dataset.scanner(
        columns=query.columns, filter=query.filter, batch_size=query.batch_size
    )
    assert scanner.to_table().num_rows == dataset.count_rows(query.filter)

    # A fresh worker picks up the CPU limit before the compute pool is fixed
    # and the I/O limit when Lance constructs its object stores.
    pool = PoolConfig(
        lance_cpu_threads=CPU_THREADS_MAX, lance_io_threads=IO_THREADS_MAX
    )
    work = (
        "import sys, lance, pyarrow as pa\n"
        "written = lance.write_dataset(pa.table({'key': [1, 2, 3]}), sys.argv[1])\n"
        "written.create_scalar_index('key', 'BTREE')\n"
        "fixture = lance.dataset(sys.argv[2], version=int(sys.argv[3]))\n"
        "print(written.count_rows('key >= 2'), "
        "fixture.to_table(columns=['key']).num_rows)\n"
    )
    environment = dict(
        os.environ,
        LANCE_USE_LITE_SCHEDULER="false",
        LANCE_CPU_THREADS=str(pool.lance_cpu_threads),
        LANCE_IO_THREADS=str(pool.lance_io_threads),
    )
    arguments = [str(tmp_path / "written.lance"), skewed_partial.uri]
    finished = subprocess.run(
        [sys.executable, "-c", work, *arguments, str(skewed_partial.version)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    assert finished.stdout.split() == ["2", str(skewed_partial.live_rows)]


def test_size_limits_are_accepted_at_their_boundary():
    # None is generated: fixtures this large are beyond a unit test.
    fragments = -(-ROWS_MAX // FRAGMENT_ROWS_MAX)
    spec = FixtureSpec(ROWS_MAX, "large", "absent", "none", fragments)
    assert spec.largest_fragment_rows <= FRAGMENT_ROWS_MAX
    spec = FixtureSpec(FRAGMENT_ROWS_MAX, "large", "absent", "none", fragments=1)
    assert spec.largest_fragment_rows == FRAGMENT_ROWS_MAX
    spec = FixtureSpec(FRAGMENTS_MAX, "tiny", "absent", "none", FRAGMENTS_MAX)
    assert (spec.fragment_count, spec.largest_fragment_rows) == (FRAGMENTS_MAX, 1)


def test_missing_platform_facilities_fail_clearly(monkeypatch):
    monkeypatch.setattr(resources, "AVAILABLE", False)
    with pytest.raises(NotImplementedError, match="POSIX resource module"):
        WorkerPool(PoolConfig())
    monkeypatch.delattr(os, "posix_fadvise", raising=False)
    with pytest.raises(ValueError, match="cache_state 'cold' .*posix_fadvise"):
        RunConfig(cache_state="cold")


@requires_process_measurement
@pytest.mark.parametrize("projection", ["narrow", "variable_width"])
@pytest.mark.parametrize("scan", ["full", "selective", "broad", "empty"])
def test_scan_in_two_processes_matches_native(pool, skewed_partial, scan, projection):
    query = QuerySpec(scan, projection)
    result = _run_one(pool, skewed_partial, query)

    expected = native_scan(skewed_partial, query)
    assert_same_multiset(result.table, expected)
    assert result.observation["tasks"] == len(skewed_partial.fragment_ids)
    assert {task["worker_index"] for task in result.tasks} == {0, 1}
    assert result.observation["rows"] == expected.num_rows


@requires_process_measurement
def test_run_case_records_observations(pool, data_dir):
    fixture = get_fixture(data_dir, FixtureSpec(2000, "large", "complete", "none"))
    query = QuerySpec("selective", "narrow")
    run = RunConfig(concurrent_queries=2, queries=2, warmup_queries=1, verify=True)
    case = run_case(pool, fixture, query, run)
    json.dumps(case)

    assert case["verification"]["matched"]
    assert case["fixture"]["spec"]["fragments"] == len(fixture.fragment_ids)
    assert case["query"]["filter"] == query.filter
    (verified,) = [q for q in case["queries"] if q["phase"] == "verify"]
    verify_tasks = [t for t in case["tasks"] if t["query_id"] == verified["query_id"]]
    assert len(verify_tasks) == verified["tasks"] == len(fixture.fragment_ids)
    measured = [q for q in case["queries"] if q["phase"] == "measured"]
    assert len(measured) == 2
    for observation in measured:
        assert observation["latency_s"] >= observation["first_batch_s"] > 0
        assert observation["payload_bytes"] > 0
    measured_ids = {q["query_id"] for q in measured}
    tasks = [task for task in case["tasks"] if task["query_id"] in measured_ids]
    assert len(tasks) == 2 * len(fixture.fragment_ids)
    for task in tasks:
        assert task["status"] == "completed"
        assert task["open_s"] > 0 and task["reader_open_s"] > 0
        # Two tasks share each worker's warm session at the same time.
        assert task["io_scope"] == "shared" and task["scan_io"] is None
        stats = task["scan_stats"]
        # Warm sessions already hold the index: every task searches it again
        # without loading it.
        assert stats["scalar_index_evaluations"] == 1
        assert stats["indices_loaded"] == 0
    summary = case["summary"]
    assert summary["latency_s"]["count"] == 2
    assert summary["scalar_index_evaluations"]["p50"] == len(fixture.fragment_ids)
    assert summary["candidate_fragments"]["p50"] == len(fixture.fragment_ids)
    assert all(info["imports"] == import_paths() for info in pool.worker_info)
    # Shared-session I/O has no query scope, which is reported explicitly.
    assert summary["store_scan_read_iops"]["count"] == 0
    assert summary["store_scan_read_iops"]["unavailable_queries"] == 2
    store_io = summary["store_io"]
    assert (store_io["scope"], store_io["measured_queries"]) == ("case", 2)
    assert store_io["workers"]["read_iops"] > 0
    process_resources = case["resources"]
    assert process_resources["coordinator"]["peak_rss_bytes"] > 0
    assert store_io["workers"]["read_iops"] == sum(
        worker["store_io"]["read_iops"] for worker in process_resources["workers"]
    )


@requires_process_measurement
@pytest.mark.parametrize("arm", ARM_PARAMS[1:])
def test_standalone_candidate_matches_native(pool, skewed_partial, arm):
    case = run_case(
        pool,
        skewed_partial,
        QuerySpec("selective", "variable_width"),
        RunConfig(arm=arm, target_rows=900, queries=1, warmup_queries=0, verify=True),
    )
    assert case["verification"]["matched"]
    query = next(q for q in case["queries"] if q["phase"] == "measured")
    assert query["candidate_fragments"] == 5
    assert (query["state_bytes"] > 0) == arm.startswith("partial-")
    # Two slices of the large fragment, its tail with the next fragment, and
    # the three other fragments.
    chosen = strategy(arm)
    if chosen.sizing == "index-aware":
        assert query["tasks"] == (4 if chosen.indexed_max_fragments == 2 else 3)
    else:
        assert query["tasks"] == (5 if chosen.sizing == "fragment" else 6)
    for stage in ("open_s", "split_s", "pickle_s"):
        assert 0 < query[stage] < query["planning_s"]
    assert (query["state_s"] > 0) == (chosen.reader == "partial")
    assert case["summary"]["task_init_s"]["count"] == query["tasks"]
    if chosen.reader == "reused":
        assert case["summary"]["worker_opens"]["p50"] == 0
        assert sum(t["opened"] for t in case["tasks"]) == 2
    if not chosen.use_scalar_index:
        assert case["summary"]["scalar_index_evaluations"]["p50"] == 0
        assert case["summary"]["store_io"]["workers"]["read_bytes"] > 0


@requires_process_measurement
def test_standalone_rejects_mismatched_imports(monkeypatch):
    monkeypatch.setattr(
        harness,
        "import_paths",
        lambda: {**import_paths(), "lance_package": "/different"},
    )
    with (
        pytest.raises(DistributedScanError, match="loaded different packages"),
        WorkerPool(PoolConfig(workers=1)),
    ):
        pytest.fail("worker with mismatched imports was accepted")


@requires_process_measurement
@requires_page_cache_drop
@pytest.mark.parametrize(("coverage", "searches"), [("complete", 1), ("absent", 0)])
def test_cold_scan_attributes_its_work_to_tasks(pool, data_dir, coverage, searches):
    fixture = get_fixture(data_dir, FixtureSpec(2000, "large", coverage, "sparse"))
    query = QuerySpec("selective", "variable_width")
    run = RunConfig(cache_state="cold", queries=1, warmup_queries=0, verify=True)
    case = run_case(pool, fixture, query, run)
    assert case["verification"]["matched"]

    (measured,) = [q for q in case["queries"] if q["phase"] == "measured"]
    tasks = [task for task in case["tasks"] if task["query_id"] == measured["query_id"]]
    for task in tasks:
        # A cold task owns its session, so its object-store I/O is its own, and
        # it loads the index that it searches.
        assert task["io_scope"] == "task"
        assert task["open_io"]["read_iops"] > 0
        assert task["scan_stats"]["scalar_index_evaluations"] == searches
        assert task["scan_stats"]["indices_loaded"] == searches
    task_iops = sum(
        t[stage]["read_iops"]
        for t in tasks
        for stage in ("open_io", "plan_io", "scan_io")
    )
    store_io = case["summary"]["store_io"]
    assert store_io["workers"]["read_iops"] == task_iops
    assert store_io["coordinator"] == measured["open_io"]
    assert store_io["coordinator"]["read_iops"] > 0
    assert case["summary"]["store_scan_read_iops"]["unavailable_queries"] == 0


@requires_process_measurement
@requires_page_cache_drop
def test_cold_queries_start_in_waves_from_a_dropped_cache(pool, skewed_partial):
    run = RunConfig(cache_state="cold", concurrent_queries=2)
    coordinator = Coordinator(pool, skewed_partial, QuerySpec("full", "narrow"))
    first, second, third = sorted(
        (result.observation for result in coordinator.run(run, 3, "test")),
        key=lambda observation: observation["submitted_at"],
    )
    # One drop for each wave, recorded on its first query.
    drops = [o["cache_drop_s"] is not None for o in (first, second, third)]
    assert drops == [True, False, True]
    # The second wave's drop starts after the first wave's last query ended,
    # so it is on no query's clock.
    wave_ended = max(o["submitted_at"] + o["latency_s"] for o in (first, second))
    assert third["submitted_at"] - third["cache_drop_s"] >= wave_ended


@requires_process_measurement
def test_verification_results_are_released_before_measurement(
    pool, data_dir, monkeypatch
):
    fixture = get_fixture(data_dir, FixtureSpec(2000, "large", "absent", "none"))
    tables = []
    live_at_measurement = []
    native_scan = harness.native_scan
    coordinator_run = harness.Coordinator.run

    def tracked_native_scan(*args):
        table = native_scan(*args)
        tables.append(weakref.ref(table))
        return table

    def tracked_run(self, run, count, phase, **options):
        if phase == "measured":
            gc.collect()
            live_at_measurement.extend(ref for ref in tables if ref() is not None)
        results = coordinator_run(self, run, count, phase, **options)
        if phase == "verify":
            tables.extend(weakref.ref(result.table) for result in results)
        return results

    monkeypatch.setattr(harness, "native_scan", tracked_native_scan)
    monkeypatch.setattr(harness.Coordinator, "run", tracked_run)
    run = RunConfig(queries=1, warmup_queries=0, verify=True)
    run_case(pool, fixture, QuerySpec("full", "variable_width"), run)
    assert len(tables) == 2
    assert live_at_measurement == []


@requires_process_measurement
def test_early_close_ends_every_task(pool, skewed_partial):
    query = QuerySpec("full", "variable_width", batch_size=64)
    run = RunConfig(queries=2, warmup_queries=0, close_after_batches=1)
    # run_case also fails if a worker still reports an active task afterwards.
    case = run_case(pool, skewed_partial, query, run)
    for observation in case["queries"]:
        assert observation["closed_early"]
        assert observation["batches"] == 1
        assert observation["early_close_s"] >= 0
        assert observation["tasks_cancelled"] > 0
        assert (
            observation["tasks_cancelled"] + observation["tasks_completed"]
            == observation["tasks"]
        )
    assert case["summary"]["early_close_s"]["count"] == 2

    # The pool stays usable after an early close.
    query = QuerySpec("broad", "narrow")
    result = _run_one(pool, skewed_partial, query)
    assert_same_multiset(result.table, native_scan(skewed_partial, query))


@requires_process_measurement
def test_idle_timeout_starts_when_work_is_dispatched(pool, data_dir, monkeypatch):
    fixture = get_fixture(data_dir, FixtureSpec(1000, "large", "absent", "none", 1))
    original = harness.plan

    def slow_plan(*args):
        time.sleep(0.5)
        return original(*args)

    monkeypatch.setattr(harness, "plan", slow_plan)
    run = RunConfig(queries=1, warmup_queries=0, idle_timeout_s=0.3)
    (result,) = Coordinator(pool, fixture, QuerySpec("full", "narrow")).run(
        run, 1, "test"
    )
    assert result.observation["rows"] == 1000


@requires_process_measurement
def test_failed_task_and_exited_worker_fail_clearly(data_dir, monkeypatch):
    fixture = get_fixture(data_dir, FixtureSpec(1000, "large", "absent", "none", 1))
    run = RunConfig(queries=1, warmup_queries=0)
    with WorkerPool(PoolConfig(workers=1)) as failing_pool:
        coordinator = Coordinator(failing_pool, fixture, QuerySpec("full", "narrow"))
        with monkeypatch.context() as patched:
            original = harness.plan

            def invalid_fragment(*args):
                planned = original(*args)
                planned.tasks[0]["fragment_ids"] = [7]
                planned.payloads[0] = pickle.dumps(planned.tasks[0])
                return planned

            patched.setattr(harness, "plan", invalid_fragment)
            failed = r"\(fragments \[7\]\) failed on worker 0 .*references fragment 7"
            with pytest.raises(DistributedScanError, match=failed):
                coordinator.run(run, 1, "test")
        failing_pool.processes[0].kill()
        with pytest.raises(WorkerExitedError, match="exited with code -9"):
            coordinator.run(run, 1, "test")


@requires_process_measurement
def test_receive_deadline_covers_a_frame_still_arriving(monkeypatch):
    pool = harness.WorkerPool(PoolConfig(workers=1, transport_capacity=1))
    reader, writer = pool._context.Pipe(duplex=False)
    pool.readers.append(reader)
    pool.credits.acquire()
    payload = pickle.dumps(("ready", 0, {}))
    chunks = iter([harness.FRAME_HEADER.pack(len(payload)), payload])
    clock = [0.0]

    def each_wait_delivers_a_chunk_two_seconds_later(readers, timeout):
        os.write(writer.fileno(), next(chunks))
        clock[0] += 2.0
        return readers

    monkeypatch.setattr(harness, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(
        harness.multiprocessing.connection,
        "wait",
        each_wait_delivers_a_chunk_two_seconds_later,
    )
    try:
        with pytest.raises(TimeoutError, match="No complete worker message"):
            pool.receive(1.0, "receiving one frame")
    finally:
        writer.close()
        pool.close(timeout_s=0.0)


@requires_process_measurement
def test_only_lance_read_settings_are_recorded(pool, monkeypatch):
    # Recorded settings end up in published results; credentials must not.
    monkeypatch.setenv("LANCE_RELEASE_TOKEN", "not-a-real-token")
    monkeypatch.setenv("LANCE_IO_CORE_RESERVATION", "1")
    monkeypatch.setenv("LANCE_FILE_SINGLE_GET_RANGE", "0")
    monkeypatch.setenv("LANCE_PARALLEL_TAIL_READ", "0")
    settings = lance_settings()
    assert settings["LANCE_IO_CORE_RESERVATION"] == "1"
    assert settings["LANCE_FILE_SINGLE_GET_RANGE"] == "0"
    assert settings["LANCE_PARALLEL_TAIL_READ"] == "0"
    assert "LANCE_RELEASE_TOKEN" not in settings
    worker_settings = pool.worker_info[0]["env"]
    assert worker_settings["LANCE_CPU_THREADS"] == "2"
    assert worker_settings["LANCE_IO_THREADS"] == "2"


def test_cli_rejects_invalid_matrix_before_running(tmp_path, capsys):
    with pytest.raises(SystemExit) as raised:
        main(["--data-dir", str(tmp_path), "--workers", "2,0"])
    assert raised.value.code == 2
    assert "workers must be >= 1" in capsys.readouterr().err
    assert list(tmp_path.iterdir()) == []


@requires_process_measurement
@pytest.mark.parametrize("arm", [None, "fragment"])
def test_cli_writes_a_verified_case(tmp_path, arm):
    output = tmp_path / "results.json"
    arguments = ["--data-dir", str(tmp_path / "data"), "--output", str(output)]
    arguments += ["--rows", "2000", "--layout", "large", "--index-coverage", "partial"]
    arguments += ["--scan", "selective", "--queries", "2", "--verify"]
    if arm:
        arguments += ["--arm", arm]
    assert main(arguments + ["--no-artifact-hash"]) == 0

    # The results replace the previous file in one step, leaving nothing behind.
    assert sorted(path.name for path in tmp_path.iterdir()) == ["data", "results.json"]
    record = json.loads(output.read_text())
    assert record["build"]["lance_version"] == lance.__version__
    (case,) = record["cases"]
    assert case["case_id"] == (
        f"{arm or 'baseline'}/large2/index-partial/deletions-none/selective/narrow/"
        "workers2x1/cpudefault-iodefault/queries1/warm"
    )
    assert case["verification"]["matched"]
    assert case["summary"]["latency_s"]["count"] == 2
    # One of the two fragments is indexed, and only its task searches the index.
    assert case["summary"]["scalar_index_evaluations"]["p50"] == 1


def test_multiset_comparison_and_percentile():
    expected = pa.table({"key": pa.array([1, 1, None], pa.int64())})
    reordered = pa.table({"key": pa.array([None, 1, 1], pa.int64())})
    assert_same_multiset(reordered, expected)
    with pytest.raises(AssertionError, match="as a multiset"):
        assert_same_multiset(pa.table({"key": pa.array([1, None, None])}), expected)
    with pytest.raises(AssertionError, match="Row count"):
        assert_same_multiset(pa.table({"key": pa.array([1, None])}), expected)
    with pytest.raises(AssertionError, match="schema"):
        assert_same_multiset(expected.replace_schema_metadata({"a": "b"}), expected)

    assert percentile([4.0, 1.0, 3.0, 2.0], 0.5) == 2.0
    assert percentile([4.0, 1.0, 3.0, 2.0], 0.95) == 4.0
    assert percentile([], 0.5) is None


@pytest.mark.parametrize("arm", ARM_PARAMS)
def test_task_execution_pins_snapshot_and_row_domain(tmp_path, arm):
    # Deletions create holes in each fragment. Stable row IDs on the second
    # fragment differ from the physical addresses of the sized tasks' slices.
    from ci_benchmarks.distributed_scan.ray_worker import ScanActor

    data = pa.table({"value": [1, None, 2, 1, None, 2, 1, 2, None, 3, 1, 3]})
    ds = lance.write_dataset(
        data, tmp_path / "ds", max_rows_per_file=4, enable_stable_row_ids=True
    )
    ds.create_scalar_index("value", "BTREE")
    ds.delete("value = 2")
    captured = ds.version
    planned = plan(ds, arm, ["value"], "value = 1", 2, 3)
    tasks = planned.payloads
    # Workers must still read the snapshot captured during planning.
    ds.delete("value = 1")
    expected = lance.dataset(ds.uri, version=captured).to_table(
        columns=["value"], filter="value = 1"
    )
    if arm.startswith("partial-"):
        # Removing the directory also catches attempts to locate the manifest.
        shutil.rmtree(tmp_path / "ds" / "_versions")
        decoded = list(map(pickle.loads, tasks))
        assert all(t["filter"] == "value = 1" and "slices" not in t for t in decoded)
        assert planned.state_bytes == sum(len(t["partial_state"]) for t in decoded)
    actor = ScanActor()
    actor.reset()
    batches = []
    worker_searches = []
    for task in tasks:
        while True:
            batch, end = actor.pull(0, task, arm)
            if end is not None:
                worker_searches.append(end["index_searches"])
                if arm.startswith("partial-"):
                    assert end["open_io"] == {"read_iops": 0, "read_bytes": 0}
                if end["rows"]:
                    assert 0 < end["init_s"] <= end["first_batch_s"]
                else:
                    assert end["first_batch_s"] is None
                break
            batches.append(batch)
            task = None
    assert_same_multiset(pa.Table.from_batches(batches), expected)
    chosen = strategy(arm)
    if chosen.sizing == "index-aware":
        assert len(tasks) == (2 if chosen.indexed_max_fragments == 2 else 1)
    else:
        assert len(tasks) == (6 if chosen.sizing == "rows" else 3)
    if not chosen.use_scalar_index:
        assert sum(worker_searches) == 0
        assert actor.usage()["storage_io"]["read_bytes"] > 0
    else:
        assert sum(worker_searches) > 0
    assert actor.readers == {}


@requires_plan_splits
@pytest.mark.parametrize(
    "arm", ["worker-sized", pytest.param("partial-sized", marks=requires_partial_state)]
)
def test_sized_tasks_carry_the_planned_splits(tmp_path, arm):
    spec = FixtureSpec(16, "skewed", "absent", "none", fragments=5, id_zonemap=True)
    fixture = get_fixture(tmp_path, spec)
    ds = lance.dataset(fixture.uri, version=fixture.version)
    planned = plan(ds, arm, ["id"], None, 8, 5)
    expected = [
        ([0], [(0, 0, 5)]),
        ([0, 1], [(0, 5, 3), (1, 0, 2)]),
        ([2, 3], [(2, 0, 2), (3, 0, 2)]),
        ([4], [(4, 0, 2)]),
    ]
    for payload, (ids, slices) in zip(planned.payloads, expected, strict=True):
        task = pickle.loads(payload)
        assert task["fragment_ids"] == ids
        if arm == "partial-sized":
            scan = WorkerSession().open_reader(arm, task, lambda _: None)
            reference = ds.scanner(
                columns=["id"],
                fragment_slices=[lance.FragmentSlice(*s) for s in slices],
            ).to_table()
            assert_same_multiset(scan.reader.read_all(), reference)
        else:
            assert task["slices"] == slices
    assert planned.candidate_fragment_ids == [0, 1, 2, 3, 4]
    # The ZoneMap rules out every fragment.
    planned = plan(ds, arm, ["id"], "id < 0", 8, 5)
    assert planned.payloads == [] and not planned.candidate_fragment_ids
    assert planned.state_bytes == 0


@requires_plan_splits
def test_split_controls_preserve_assignments(skewed_partial):
    dataset = lance.dataset(skewed_partial.uri, version=skewed_partial.version)
    args = (["id"], "key = 17", 128, 900)
    sized = plan(dataset, "worker-sized", *args)
    for name in ("worker-no-index", "worker-reused"):
        assert plan(dataset, name, *args).payloads == sized.payloads

    # Three indexed fragments, then two 500-row fragments without coverage.
    capped = plan(dataset, "worker-index-aware-2", *args)
    assert [task["slices"] for task in capped.tasks] == [
        [(0, 0, 2000), (1, 0, 500)],
        [(2, 0, 500)],
        [(3, 0, 500)],
        [(4, 0, 500)],
    ]


@requires_partial_state
@pytest.mark.parametrize("v2", [False, True], ids=["v1", "v2"])
def test_partial_dictionary_without_manifest(tmp_path, v2):
    uri = tmp_path / "ds"
    ds = lance.write_dataset(
        pa.table(
            {
                "id": range(6),
                "label": pa.array(["a", None, "b"] * 2).dictionary_encode(),
            }
        ),
        uri,
        max_rows_per_file=3,
        enable_v2_manifest_paths=v2,
    )
    expected = ds.to_table(filter="id >= 1")
    planned = plan(ds, "partial-sized", ["id", "label"], "id >= 1", 2, 6)
    (task,) = planned.tasks
    shutil.rmtree(uri / "_versions")
    session = WorkerSession()
    for _ in range(2):
        scan = session.open_reader("partial-sized", task, lambda _: None)
        assert scan.open_io == {"read_iops": 0, "read_bytes": 0}
        actual = scan.reader.read_all()
        assert actual.schema.equals(expected.schema, check_metadata=True)
        # Batch boundaries can change dictionary indices for the same values.
        assert actual.sort_by("id").to_pylist() == expected.sort_by("id").to_pylist()
        assert scan.source.io_stats_incremental().read_bytes > 0


@requires_partial_state
@pytest.mark.parametrize(
    ("bounds", "reason"),
    [
        ((9, 0, 1), "not present"),
        ((1, 1, 2), "outside fragment bounds"),
        ((0, 1, 2**64 - 1), "end overflow"),
    ],
)
def test_partial_state_rejects_invalid_slice(tmp_path, bounds, reason):
    ds = lance.write_dataset(
        pa.table({"id": range(4)}), tmp_path / "ds", max_rows_per_file=2
    )
    with pytest.raises(ValueError, match=reason) as exc:
        ds._ds.serialize_partial_state([(0, 0, 2), bounds])
    for key, value in zip(
        ("fragment_id", "row_offset", "row_count"), bounds, strict=True
    ):
        assert f"{key}={value}" in str(exc.value)


@pytest.mark.parametrize(
    "name",
    ["worker-sized", pytest.param("partial-sized", marks=requires_partial_state)],
)
@pytest.mark.parametrize("change", ["advance", "recreate", "replace", "retain-files"])
@pytest.mark.parametrize("uuid", [False, True])
def test_replay_planned_splits(tmp_path, name, change, uuid):
    uri = tmp_path / "table"

    def table(start):
        return pa.table({"id": range(start, start + 4)})

    main = lance.write_dataset(
        table(0), uri, max_rows_per_file=2, enable_table_uuid=uuid
    )
    if change in ("advance", "recreate"):
        ds = lance.write_dataset(table(10), main.create_branch("dev"), mode="append")
    else:
        ds = main
    expected = ds.to_table(filter="id % 2 = 1")
    planned = plan(ds, name, ["id"], "id % 2 = 1", 2, 3)

    def read(session):
        tables = []
        for task in planned.tasks:
            scan = session.open_reader(name, task, lambda _: None)
            if name == "partial-sized":
                # Named branches resolve their reference, even with no manifest I/O.
                if change in ("advance", "recreate"):
                    branch_ref = uri / "_refs" / "branches" / "dev.json"
                    assert scan.open_io == {
                        "read_iops": 1,
                        "read_bytes": branch_ref.stat().st_size,
                    }
                else:
                    assert scan.open_io == {"read_iops": 0, "read_bytes": 0}
            tables.append(scan.reader.read_all())
            scan.source.io_stats_incremental()
        return pa.concat_tables(tables)

    warm = WorkerSession()
    assert_same_multiset(read(warm), expected)
    if change == "advance":
        current = lance.write_dataset(table(20), main, mode="append")
        assert lance.write_dataset(table(30), ds, mode="append").version > ds.version
    elif change == "recreate":
        main.branches.delete("dev")
        current = lance.write_dataset(
            table(20), main.create_branch("dev"), mode="append"
        )
    else:
        uri.rename(tmp_path / "old")
        current = lance.write_dataset(
            table(20), uri, max_rows_per_file=2, enable_table_uuid=uuid
        )
        if uuid:
            assert current.uuid != ds.uuid
        if change == "retain-files":
            for path in (tmp_path / "old" / "data").glob("*.lance"):
                path.rename(uri / "data" / path.name)
    assert current.version == ds.version
    replacement = current.to_table(filter="id % 2 = 1")
    assert not expected.equals(replacement)
    if name == "partial-sized":
        for versions in uri.rglob("_versions"):
            shutil.rmtree(versions)
    for session in (warm, WorkerSession()):
        if change == "advance":
            assert_same_multiset(read(session), expected)
        elif name == "worker-sized":
            # A URI and numeric version cannot distinguish a recreated table.
            assert_same_multiset(read(session), replacement)
        elif change == "retain-files":
            assert_same_multiset(read(session), expected)
        else:
            with pytest.raises(pa.ArrowInvalid, match=r"Not found: .*\.lance"):
                read(session)


@requires_partial_state
@pytest.mark.parametrize("single_split", [True, False])
def test_partial_state_probe(tmp_path, single_split):
    from ci_benchmarks.distributed_scan.partial_state_probe import (
        _probe,
        _profile_serialization,
    )

    ds = lance.write_dataset(
        pa.table({"id": range(12)}), tmp_path / "ds", max_rows_per_file=4
    )
    profile = _profile_serialization(ds, rounds=1, splits=4)
    assert profile["fragments"] == 3 and profile["state_bytes"] > 0
    assert profile["median_ns_per_split"] == profile["elapsed_ns"][0] / 4
    result = _probe(ds, ["id"], None, 1, single_split=single_split)
    assert result["tasks_per_pass"] == (1 if single_split else 3)
    assert len(result["state_bytes_per_split"]) == 3
    assert 0 < max(result["state_bytes_per_split"]) < result["manifest_bytes"]
    samples = result["observations"]
    assert len(samples) == (6 if single_split else 3)
    assert all(row["rows"] == (4 if single_split else 12) for row in samples)
    for row in samples:
        for unit in ("read_iops", "read_bytes"):
            assert row[unit] == sum(stage[unit] for stage in row["store_io"].values())
        if row["arm"] == "partial-fragment":
            assert row["read_bytes"] > 0
            assert row["store_io"]["open"] == {"read_iops": 0, "read_bytes": 0}


@pytest.mark.parametrize(
    ("layout", "coverage", "expected"),
    [
        ("tiny", "partial", [31, 32]),
        ("skewed", "absent", [7, 8]),
        ("large", "complete", [1]),
        ("large", "partial", [1]),
    ],
)
def test_matrix_prunes_each_layout_on_a_reusable_snapshot(
    tmp_path, layout, coverage, expected
):
    spec = FixtureSpec(1024, layout, coverage, "sparse", id_zonemap=True)
    fixture = get_fixture(tmp_path, spec)
    ds = lance.dataset(fixture.uri, version=fixture.version)
    predicate, candidates = pruned_range(fixture)
    assert candidates == list(ds.fragment_ids(filter=predicate)) == expected
    assert ds.count_rows(filter=predicate) > 0
    assert get_fixture(tmp_path, spec) == fixture


@pytest.mark.parametrize(
    ("arm", "owner", "name"),
    [
        ("worker-sized", lance.LanceScanner, "plan_splits"),
        ("partial-fragment", lance.lance._Dataset, "serialize_partial_state"),
    ],
)
def test_arm_names_the_missing_lance_api(tmp_path, monkeypatch, arm, owner, name):
    ds = lance.write_dataset(pa.table({"id": range(2)}), tmp_path / "ds")
    monkeypatch.delattr(owner, name, raising=False)
    with pytest.raises(RuntimeError, match=f"{owner.__name__}.{name}"):
        plan(ds, arm, ["id"], "id = 1", 2, 1)


@pytest.mark.parametrize(
    "arm",
    [
        pytest.param("worker-sized", marks=requires_plan_splits),
        pytest.param("partial-sized", marks=requires_partial_state),
    ],
)
def test_worker_reads_only_assigned_physical_range(tmp_path, arm):
    from ci_benchmarks.distributed_scan.ray_worker import ScanActor

    ds = lance.write_dataset(
        pa.table({"id": range(40)}), tmp_path / "ranges", max_rows_per_file=20
    )
    tasks = plan(ds, arm, ["id"], "id >= 0", 3, 7).payloads
    actor = ScanActor()
    actor.reset()
    scanned = []
    ids = []
    for task in tasks:
        while True:
            batch, end = actor.pull(0, task, arm)
            if end is not None:
                scanned.append(end["rows_scanned"])
                break
            assert batch.num_rows <= 3
            ids.extend(batch.column("id").to_pylist())
            task = None
    assert scanned == [7, 7, 6, 7, 7, 6]
    assert ids == list(range(40))


@pytest.mark.parametrize(
    ("campaign", "options", "caps"),
    [
        ("matrix", [], [2, 8, 32]),
        ("stress", [], [8]),
        ("stress", ["--indexed-max-fragments", "1", "3"], [1, 3]),
    ],
)
def test_ray_default_strategies(monkeypatch, campaign, options, caps):
    captured = []
    monkeypatch.setattr(
        "ci_benchmarks.distributed_scan.ray_benchmark.campaign",
        lambda args, *_: captured.append(args.arms),
    )
    ray_campaign(["--campaign", campaign, "--repetitions", "1", *options])
    assert captured == [default_strategies(caps)]
    assert strategy("worker-index-aware").indexed_max_fragments == 8


@pytest.mark.parametrize(
    "options",
    [
        ["--indexed-max-fragments", "0"],
        ["--indexed-max-fragments", "8", "--arms", "worker-sized"],
        ["--arms", "worker-index-aware-0"],
    ],
)
def test_ray_rejects_invalid_fragment_caps(options):
    with pytest.raises(SystemExit) as exc:
        ray_campaign(options)
    assert exc.value.code == 2


def test_ray_campaign_and_paired_report(tmp_path, monkeypatch, capsys):
    pytest.importorskip(
        "ray",
        reason="optional Ray transport (https://github.com/lance-format/lance/issues/11499)",
    )
    for name in (
        "LANCE_CPU_THREADS",
        "LANCE_IO_THREADS",
        "OPENBLAS_NUM_THREADS",
        "OMP_NUM_THREADS",
    ):
        monkeypatch.setenv(name, "1")
    output = tmp_path / "smoke.json.gz"
    ray_campaign(
        [
            "--campaign",
            "smoke",
            "--data-dir",
            str(tmp_path / "data"),
            "--output",
            str(output),
            "--concurrency",
            "2",
            "--cache-states",
            "fresh",
            "--queries",
            "2",
            "--repetitions",
            "2",
            "--arms",
            *AVAILABLE_ARMS,
        ]
    )
    paths = sorted(tmp_path.glob("smoke.r*.json.gz"))
    assert len(paths) == 2
    drivers = set()
    for path in paths:
        with gzip.open(path, "rt") as source:
            record = json.load(source)
        drivers.add(record["driver_pid"])
        assert (
            len({a["pid"] for a in record["actor_processes"]} | {record["driver_pid"]})
            == 3
        )
        assert record["complete"]
        build = record["build"]
        for actor in record["actor_processes"]:
            assert actor["imports"] == {
                "harness": build["harness"]["path"],
                "lance_package": build["lance_package"],
                "native_extension": build["native_artifacts"][0]["path"],
            }
        cases = {c["arm"]: c for c in record["cases"] if c["scan"] == "pruned-broad"}
        for arm in AVAILABLE_ARMS[1:]:
            assert (
                cases[arm]["planned_fragment_ids"]
                == cases[arm]["expected_candidate_ids"]
            )
            (wave,) = cases[arm]["waves"]
            assert len(wave["queries"]) == 2
            for query in wave["queries"]:
                assert query["rows"] == cases[arm]["verified_rows"] > 0
                assert query["candidate_fragments"] == 2
                assert (query["state_bytes"] > 0) == arm.startswith("partial-")
                assert len(query["task_init_s"]) == query["tasks"]
                assert all(t > 0 for t in query["task_init_s"])
                assert len(query["task_first_batch_s"]) == query["tasks"]
                assert all(t is None or t > 0 for t in query["task_first_batch_s"])
                assert sum(query["task_opened"]) == query["worker_opens"]
                assert query["worker_index_searches"] >= 0
                if arm.startswith("partial-") or arm == "worker-no-index":
                    assert query["worker_index_searches"] == 0
            for sample in cases[arm]["accounting"].values():
                assert set(sample) == {"open", "plan", "scan", "driver"}
                if arm.startswith("partial-"):
                    assert sample["open"] == {"read_iops": 0, "read_bytes": 0}
            if arm == "worker-reused":
                assert sum(q["worker_opens"] for q in wave["queries"]) == 1
    assert len(drivers) == 2
    capsys.readouterr()
    report([str(paths[0])])
    rows = list(csv.DictReader(capsys.readouterr().out.splitlines()))
    assert {r["cache_state"] for r in rows} == {"fresh"}
    assert "driver_peak_growth_mib" in rows[0]
    for row in rows:
        assert (int(row["state_bytes"]) > 0) == row["arm"].startswith("partial-")
        assert float(row["worker_read_iops_per_query"]) > 0
        assert float(row["task_init_p50_ms"]) > 0
        assert float(row["split_p50_ms"]) > 0
        assert float(row["pickle_p50_ms"]) > 0
        if row["arm"].startswith("partial-"):
            assert int(row["fresh_open_read_iops"]) == 0
            assert float(row["state_p50_ms"]) > 0
    report(["--paired", *map(str, paths)])
    rows = list(csv.DictReader(capsys.readouterr().out.splitlines()))
    control = next(r for r in rows if r["arm"] == "baseline-repeat")
    assert int(control["repetitions"]) == 2
    assert 0 < float(control["p95_ms_ratio_min"]) <= float(control["p95_ms_ratio_max"])


def test_paired_report_uses_each_repetitions_baseline():
    rows = []
    for repetition, baseline in enumerate((1, 4), start=1):
        for arm, duration in (("baseline", baseline), ("baseline-repeat", 2)):
            rows.append(
                dict(
                    repetition=repetition,
                    layout="large",
                    key_index="partial",
                    scan="selective",
                    concurrent=1,
                    cache_state="fresh",
                    arm=arm,
                    **dict.fromkeys(PAIRED_METRICS, duration),
                )
            )
        for arm, duration in (
            ("worker-sized", 4),
            ("worker-no-index", 8),
            ("partial-sized", 2),
        ):
            rows.append({**rows[-1], "arm": arm, "p95_ms": duration, "state_p50_ms": 0})
    ratios = {(row["arm"], row["reference"]): row for row in paired_rows(rows)}
    direct = ratios["partial-sized", "worker-no-index"]
    assert direct["p95_ms_ratio_median"] == 0.25
    assert direct["state_p50_ms_ratio_median"] is None
    assert ratios["partial-sized", "worker-sized"]["p95_ms_ratio_median"] == 0.5
    control = ratios["baseline-repeat", "baseline"]
    assert [control[f"p95_ms_ratio_{s}"] for s in ("min", "median", "max")] == [
        0.5,
        1.25,
        2.0,
    ]
    with pytest.raises(ValueError, match="incomplete repetitions"):
        list(paired_rows(rows[:-1]))
    with pytest.raises(ValueError, match="missing paired baseline control"):
        list(paired_rows(rows[1:]))
