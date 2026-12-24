# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Deterministic synthetic datasets for the distributed scan benchmark.

Every value is derived arithmetically from the global row number ``id``, so a
:class:`FixtureSpec` always produces identical data without a random number
generator. Columns:

``id``
    ``int64``, not nullable, unique.
``key``
    ``int64``, nullable. ``(id * 7919) % KEY_CARDINALITY``, NULL when
    ``id % 23 == 0``. Values repeat, so projections keep duplicate rows.
``payload``
    ``utf8``, nullable. ``(id * 37) % 97`` consecutive letters starting at
    letter ``id % 26`` (including empty strings), NULL when ``id % 31 == 0``.

Sparse deletions remove rows with ``id % 101 == 3`` after the index is built;
a one-row fragment holding such a row is removed from the dataset entirely.
Partial index coverage indexes the first half of the fragments and appends the
rest afterwards. The generator and the validation hold row data in batches of
at most ``BATCH_ROWS`` rows, hash files in fixed-size blocks and count
deletions arithmetically, so their row memory depends on ``BATCH_ROWS``, not on
the number of rows. Per-fragment metadata grows with the fragment count, and
Lance's index build and scan read-ahead are outside both bounds.
"""

from __future__ import annotations

import hashlib
import itertools
import os
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import Dict, Iterable, Iterator, List, Optional

import lance
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ci_benchmarks.distributed_scan.config import KEY_CARDINALITY, SCANS, FixtureSpec

# Bump whenever generated data, layout, file format or naming changes.
FIXTURE_REVISION = 5
# Pinned rather than left to Lance's default, which changes between releases;
# a file in another format is not reused. The byte-level identity of a reused
# fixture comes from the recorded file fingerprints.
DATA_STORAGE_VERSION = "2.2"
INDEX_NAME = "key_idx"
ZONEMAP_NAME = "id_zonemap"
# Dataset config entries recording the SHA-256 of the files as generated, and
# the version of the commit that records them, which is the pinned snapshot.
DATA_FINGERPRINT_KEY = "dscan.data_sha256"
INDEX_FINGERPRINT_KEY = "dscan.index_sha256"
VERSION_KEY = "dscan.version"
DELETE_MODULUS = 101
DELETE_REMAINDER = 3
DELETE_PREDICATE = f"id % {DELETE_MODULUS} = {DELETE_REMAINDER}"
BATCH_ROWS = 16384

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("key", pa.int64()),
        pa.field("payload", pa.utf8()),
    ]
)


@dataclass(frozen=True)
class FixtureInfo:
    """A generated fixture and the snapshot every query pins."""

    spec: FixtureSpec
    uri: str
    version: int
    fragment_ids: List[int]
    fragment_rows: List[int]
    # Fragments written by the generator whose rows were all deleted.
    removed_fragment_ids: List[int]
    indexed_fragment_ids: List[int]
    # Deleted rows, including the rows of removed fragments.
    deleted_rows: int
    live_rows: int


def fragment_sizes(spec: FixtureSpec) -> List[int]:
    """Physical row counts of the fragments, in write order."""
    count = spec.fragment_count
    if spec.layout == "skewed":
        # One fragment holds half of the rows; the rest share the remainder.
        large = spec.rows // 2
        return [large] + _split_evenly(spec.rows - large, count - 1)
    return _split_evenly(spec.rows, count)


def _split_evenly(rows: int, parts: int) -> List[int]:
    base, remainder = divmod(rows, parts)
    return [base + 1 if i < remainder else base for i in range(parts)]


def generate_rows(start: int, end: int) -> pa.Table:
    """Rows ``start <= id < end`` of every fixture."""
    return _rows_for_ids(np.arange(start, end, dtype=np.int64))


def _generated_batches(start: int, end: int) -> pa.RecordBatchReader:
    def batches():
        for batch_start in range(start, end, BATCH_ROWS):
            batch_end = min(batch_start + BATCH_ROWS, end)
            yield from generate_rows(batch_start, batch_end).to_batches()

    return pa.RecordBatchReader.from_batches(SCHEMA, batches())


def _rows_for_ids(ids: np.ndarray) -> pa.Table:
    # Every product and sum below reduces `ids` first, so it stays far inside
    # int64 and matches the documented formulas for IDs up to 2**63 - 1.
    keys = pa.array(
        ((ids % KEY_CARDINALITY) * 7919) % KEY_CARDINALITY, mask=ids % 23 == 0
    )

    lengths = ((ids % 97) * 37) % 97
    offsets = np.zeros(len(ids) + 1, dtype=np.int64)
    np.cumsum(lengths, out=offsets[1:])
    # Letter k of row `id` is (id + k) % 26, which depends on the row alone and
    # not on where a generated chunk starts.
    position = np.arange(offsets[-1], dtype=np.int64) - np.repeat(offsets[:-1], lengths)
    letters = (np.repeat(ids % 26, lengths) + position) % 26 + ord("a")
    payload = pa.LargeStringArray.from_buffers(
        len(ids), pa.py_buffer(offsets), pa.py_buffer(letters.astype(np.uint8))
    ).cast(pa.utf8())
    payload = pc.if_else(pa.array(ids % 31 == 0), pa.scalar(None, pa.utf8()), payload)
    return pa.Table.from_arrays([pa.array(ids), keys, payload], schema=SCHEMA)


def _deleted(spec: FixtureSpec, ids: np.ndarray) -> np.ndarray:
    if spec.deletions == "none":
        return np.zeros(len(ids), dtype=bool)
    return ids % DELETE_MODULUS == DELETE_REMAINDER


def _deleted_in_range(spec: FixtureSpec, start: int, end: int) -> int:
    """How many of the IDs ``start <= id < end`` are deleted."""
    if spec.deletions == "none":
        return 0

    def deleted_below(end: int) -> int:
        # IDs below `end` that are congruent to the remainder.
        return (end + DELETE_MODULUS - 1 - DELETE_REMAINDER) // DELETE_MODULUS

    return deleted_below(end) - deleted_below(start)


def fixture_name(spec: FixtureSpec) -> str:
    suffix = "_id_zonemap" if spec.id_zonemap else ""
    return (
        f"dscan_r{FIXTURE_REVISION}_{spec.rows}rows_{spec.layout}"
        f"{spec.fragment_count}_{spec.index_coverage}_{spec.deletions}{suffix}.lance"
    )


def expected_deleted_rows(spec: FixtureSpec) -> int:
    return _deleted_in_range(spec, 0, spec.rows)


def _expected_fragments(spec: FixtureSpec) -> Dict[int, Dict[str, int]]:
    """Physical and deleted rows of every written fragment, by fragment ID.

    Fragment IDs follow write order, which is also ``id`` order.
    """
    fragments = {}
    start = 0
    for fragment_id, size in enumerate(fragment_sizes(spec)):
        fragments[fragment_id] = {
            "rows": size,
            "deleted": _deleted_in_range(spec, start, start + size),
        }
        start += size
    return fragments


def _live_fragments(spec: FixtureSpec) -> Dict[int, Dict[str, int]]:
    # Lance drops a fragment from the manifest once all of its rows are deleted.
    return {
        fragment_id: fragment
        for fragment_id, fragment in _expected_fragments(spec).items()
        if fragment["deleted"] < fragment["rows"]
    }


def _indexed_prefix(spec: FixtureSpec) -> int:
    """How many fragments, in write order, the index is built over."""
    fragments = spec.fragment_count
    return {
        "complete": fragments,
        "partial": (fragments + 1) // 2,
        "absent": 0,
    }[spec.index_coverage]


def check_coverage(spec: FixtureSpec) -> None:
    """Reject a spec whose deletions leave a coverage other than its label.

    Deleting the only row of a one-row fragment removes the fragment, which
    can leave a ``partial`` fixture with no covered or no uncovered fragment.
    """
    if spec.index_coverage != "partial":
        return
    live = sorted(_live_fragments(spec))
    covered = [i for i in live if i < _indexed_prefix(spec)]
    if not covered or len(covered) == len(live):
        removed = sorted(set(_expected_fragments(spec)) - set(live))
        raise ValueError(
            f"{spec} is labeled 'partial', but deletions remove fragments "
            f"{removed} and leave {len(covered)} of {len(live)} live fragments "
            "indexed; choose more rows or fewer fragments"
        )


def get_fixture(data_dir: os.PathLike, spec: FixtureSpec) -> FixtureInfo:
    """Open the fixture for ``spec`` under ``data_dir``, generating it if absent.

    A fixture is written to a temporary sibling and renamed into place, so an
    interrupted generation never leaves a partial dataset behind, and a caller
    that loses a race to publish the same fixture uses the winner's. Every open
    compares the fragments, deletions, index definitions and coverage, and the
    contents of every live row with ``spec``; a dataset that differs is an
    error rather than reused.
    """
    check_coverage(spec)
    data_dir = Path(data_dir).expanduser().resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    path = data_dir / fixture_name(spec)
    if not path.exists():
        staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=data_dir))
        try:
            _write_fixture(staging / "dataset.lance", spec)
            try:
                os.replace(staging / "dataset.lance", path)
            except OSError:
                # Another caller published the fixture first; validate theirs.
                if not path.exists():
                    raise
        finally:
            shutil.rmtree(staging, ignore_errors=True)
    return _describe(path, spec)


def _write_fixture(path: Path, spec: FixtureSpec) -> None:
    sizes = fragment_sizes(spec)
    indexed_prefix = _indexed_prefix(spec) if spec.index_coverage == "partial" else 0
    phases = [sizes[:indexed_prefix], sizes[indexed_prefix:]]
    start = 0
    mode = "create"
    for phase_index, phase_sizes in enumerate(phases):
        for run_size, run_length in _runs(phase_sizes):
            rows = run_size * run_length
            # Lance cuts files at max_rows_per_file regardless of batch
            # boundaries, so streamed batches keep the fragment sizes.
            lance.write_dataset(
                _generated_batches(start, start + rows),
                path,
                schema=SCHEMA,
                mode=mode,
                max_rows_per_file=run_size,
                # Appends take the version too: Lance writes each file in the
                # version it is given, even into a dataset of another one.
                data_storage_version=DATA_STORAGE_VERSION,
            )
            start += rows
            mode = "append"
        if phase_index == 0 and indexed_prefix:
            lance.dataset(path).create_scalar_index("key", "BTREE", name=INDEX_NAME)
    ds = lance.dataset(path)
    if spec.index_coverage == "complete":
        ds.create_scalar_index("key", "BTREE", name=INDEX_NAME)
    if spec.deletions == "sparse":
        ds.delete(DELETE_PREDICATE)
    if spec.id_zonemap:
        ds.create_scalar_index("id", "ZONEMAP", name=ZONEMAP_NAME)
    ds = lance.dataset(path)
    ds.update_config(_generation_record(ds))


def _generation_record(ds: lance.LanceDataset) -> Dict[str, str]:
    """Config entries that identify the snapshot committing them to ``ds``."""
    return {**_fingerprints(ds), VERSION_KEY: str(ds.version + 1)}


def _fingerprints(ds: lance.LanceDataset) -> Dict[str, str]:
    """SHA-256 of the data and deletion files, and of the index files, by config key."""
    root = Path(ds.uri)
    data = []
    for fragment in ds.get_fragments():
        data += [Path("data", file.path) for file in fragment.data_files()]
        deletion = fragment.metadata.deletion_file
        # An inline deletion vector is kept in the manifest and has no path.
        deletion_path = (
            None if deletion is None else deletion.path(fragment.fragment_id)
        )
        if deletion_path is not None:
            data.append(Path(deletion_path))
    segments = sorted(
        str(segment.uuid)
        for index in ds.describe_indices()
        for segment in index.segments
    )
    index = [
        path.relative_to(root)
        for segment in segments
        for path in sorted((root / "_indices" / segment).iterdir())
    ]
    return {
        DATA_FINGERPRINT_KEY: _sha256(root, data),
        INDEX_FINGERPRINT_KEY: _sha256(root, index),
    }


def _sha256(root: Path, paths: Iterable[PurePath]) -> str:
    """SHA-256 over the relative path, size and bytes of every file in ``paths``.

    Paths are hashed with ``/`` separators, so a fixture copied to another
    platform keeps its fingerprints.
    """
    digest = hashlib.sha256()
    for path in paths:
        digest.update(f"{path.as_posix()}:{(root / path).stat().st_size}\n".encode())
        with (root / path).open("rb") as file:
            while block := file.read(1 << 20):
                digest.update(block)
    return digest.hexdigest()


def _record_mismatch(ds: lance.LanceDataset) -> Optional[str]:
    """Compare the files and the version with the record written at generation.

    Rows can decode to the generator's values from files that a scan reads
    differently, for example with other compression; and a BTree built from
    other keys can answer every benchmark predicate correctly when two keys no
    case selects are swapped. Only the files themselves show either change.
    A later commit leaves every file and row in place, yet even one that only
    updates table metadata or config writes a new, possibly much larger
    manifest, which every open of the latest version reads, so only the
    generated version is reused.
    """
    recorded = ds.config()
    for key, current in _fingerprints(ds).items():
        if recorded.get(key) != current:
            files = "data" if key == DATA_FINGERPRINT_KEY else "index"
            return (
                f"{files} files differ from the fingerprint recorded at "
                f"generation ({key}={recorded.get(key)!r})"
            )
    if recorded.get(VERSION_KEY) != str(ds.version):
        return (
            f"latest version {ds.version} is not the generated version "
            f"({VERSION_KEY}={recorded.get(VERSION_KEY)!r})"
        )
    return None


def _runs(sizes: List[int]):
    """Group consecutive equal fragment sizes so each group is one write."""
    runs: List[List[int]] = []
    for size in sizes:
        if runs and runs[-1][0] == size:
            runs[-1][1] += 1
        else:
            runs.append([size, 1])
    return [tuple(run) for run in runs]


def _mismatch(path: Path, spec: FixtureSpec, problems: List[str]) -> ValueError:
    return ValueError(
        f"Dataset at {path} does not match {spec}: "
        + "; ".join(problems)
        + ". Remove it to regenerate the fixture."
    )


def _describe(path: Path, spec: FixtureSpec) -> FixtureInfo:
    """Open the fixture at ``path`` and check it against ``spec``.

    A file that cannot be read, such as a removed manifest, data or index file,
    makes the fixture as unusable as different contents, so it is reported the
    same way, with the read error as the cause.
    """
    try:
        ds = lance.dataset(path)
    except (OSError, ValueError) as error:
        # Lance reports a missing or unreadable manifest as a ValueError.
        raise _mismatch(
            path, spec, [f"opening it failed: {type(error).__name__}: {error}"]
        ) from error
    try:
        return _inspect(ds, path, spec)
    except (OSError, pa.ArrowException) as error:
        raise _mismatch(
            path, spec, [f"reading it failed: {type(error).__name__}: {error}"]
        ) from error


def _inspect(ds: lance.LanceDataset, path: Path, spec: FixtureSpec) -> FixtureInfo:
    written = _expected_fragments(spec)
    expected = _live_fragments(spec)
    fragments = ds.get_fragments()
    actual = {
        fragment.fragment_id: {
            "rows": fragment.metadata.physical_rows,
            "deleted": fragment.metadata.num_deletions,
        }
        for fragment in fragments
    }
    fragment_ids = [fragment.fragment_id for fragment in fragments]
    indices = ds.describe_indices()
    # Any other index could serve the query and change the measured workload.
    definitions = sorted(
        (index.name, index.index_type, tuple(index.field_names)) for index in indices
    )
    expected_definitions = (
        [] if spec.index_coverage == "absent" else [(INDEX_NAME, "BTree", ("key",))]
    )
    if spec.id_zonemap:
        expected_definitions.append((ZONEMAP_NAME, "ZoneMap", ("id",)))
    # A removed fragment stays in the index's fragment bitmap, so coverage is
    # compared over the fragments that remain.
    coverage = {
        index.name: sorted(
            {
                fragment_id
                for segment in index.segments
                for fragment_id in segment.fragment_ids
            }
            & set(fragment_ids)
        )
        for index in indices
    }
    indexed = coverage.get(INDEX_NAME, [])
    expected_indexed = [i for i in sorted(expected) if i < _indexed_prefix(spec)]
    problems = []
    # A cold run drops the page cache of the files it finds by walking the
    # fixture directory without following linked directories, and the
    # fingerprints hash files there. Before lance#12258, Lance reads files
    # behind a base path from another directory even when local copies sit in
    # this one, and reads through symbolic links into places the walk may not
    # reach.
    base_paths = sorted(base.path for base in ds.base_paths().values())
    if base_paths:
        problems.append(
            f"files resolve through base paths {base_paths} outside the fixture "
            "directory"
        )
    links = sorted(
        entry.relative_to(path).as_posix()
        for entry in path.rglob("*")
        if entry.is_symlink()
    )
    if links:
        problems.append(
            f"{len(links)} symbolic links inside the fixture directory, "
            f"starting with {links[:3]}"
        )
    if definitions != sorted(expected_definitions):
        problems.append(f"indices {definitions} != expected {expected_definitions}")
    if spec.id_zonemap and coverage.get(ZONEMAP_NAME) != fragment_ids:
        problems.append(f"{ZONEMAP_NAME} must cover all live fragments {fragment_ids}")
    # Metadata travels with the schema of every scanned batch, so it is part of
    # the workload even though no data file changes.
    if not ds.schema.equals(SCHEMA, check_metadata=True):
        problems.append(f"schema {ds.schema} != expected {SCHEMA}")
    if actual != expected:
        problems.append(f"fragments {actual} != expected {expected}")
    # The generator writes each fragment as one file in the pinned format that
    # holds every column, with the field IDs a fresh write assigns; split or
    # rewritten columns, or another format, would change the reads of the same
    # scan.
    expected_files = [(list(range(len(SCHEMA))), DATA_STORAGE_VERSION)]
    relaid = {}
    for fragment in fragments:
        files = [
            (list(file.fields), f"{file.file_major_version}.{file.file_minor_version}")
            for file in fragment.data_files()
        ]
        if files != expected_files:
            relaid[fragment.fragment_id] = files
    if relaid:
        first = next(iter(relaid))
        problems.append(
            f"data files of fragments {list(relaid)} are not one Lance "
            f"{DATA_STORAGE_VERSION} file with fields {expected_files[0][0]} each; "
            f"fragment {first} has (fields, format) {relaid[first]}"
        )
    if indexed != expected_indexed:
        problems.append(f"indexed fragments {indexed} != expected {expected_indexed}")
    if not problems:
        mismatch = _content_mismatch(ds, spec) or _record_mismatch(ds)
        if mismatch is None and spec.index_coverage != "absent":
            mismatch = _index_mismatch(ds, spec)
        if mismatch is not None:
            problems.append(mismatch)
    if problems:
        raise _mismatch(path, spec, problems)
    deleted_rows = expected_deleted_rows(spec)
    return FixtureInfo(
        spec=spec,
        uri=str(path),
        version=ds.version,
        fragment_ids=fragment_ids,
        fragment_rows=[actual[i]["rows"] for i in fragment_ids],
        removed_fragment_ids=sorted(set(written) - set(expected)),
        indexed_fragment_ids=indexed,
        deleted_rows=deleted_rows,
        live_rows=spec.rows - deleted_rows,
    )


def _out_of_order(ids: np.ndarray, previous: int, rows: int) -> bool:
    """Whether ``ids`` are not strictly increasing IDs in ``(previous, rows)``.

    Neighbors are compared directly; ``np.diff`` could overflow ``int64``.
    """
    return bool(ids[0] <= previous or (ids[1:] <= ids[:-1]).any() or ids[-1] >= rows)


def _content_mismatch(ds: lance.LanceDataset, spec: FixtureSpec) -> Optional[str]:
    """Compare every live row and its address with the generator, in ``id`` order.

    Metadata alone cannot tell the fixture from unrelated data of the same
    shape. Strictly increasing IDs that are all live, with the expected count,
    are exactly the live ID set. Each must also sit at its generated offset, so
    deletions hide the same physical rows the generator deleted.
    """
    # The last fragment's end may be 2**63, one past int64.
    starts = np.cumsum([0] + fragment_sizes(spec)[:-1])
    previous = -1
    seen = 0
    batches = ds.to_batches(
        batch_size=BATCH_ROWS, scan_in_order=True, with_row_address=True
    )
    for batch in batches:
        if batch.num_rows == 0:
            continue
        rows = pa.Table.from_batches([batch])
        ids = rows.column("id").to_numpy()
        if _out_of_order(ids, previous, spec.rows) or _deleted(spec, ids).any():
            return (
                f"row ids {ids[0]}..{ids[-1]} after {previous} are not the "
                "fixture's live ids in order"
            )
        # Fragment IDs follow write order; a row address is the fragment ID in
        # the upper 32 bits and the row's offset in its fragment below them.
        fragments = np.searchsorted(starts, ids, side="right") - 1
        addresses = (fragments.astype(np.uint64) << np.uint64(32)) | (
            ids - starts[fragments]
        ).astype(np.uint64)
        if not np.array_equal(rows.column("_rowaddr").to_numpy(), addresses):
            return f"rows with ids {ids[0]}..{ids[-1]} are not at their row addresses"
        if not rows.drop_columns(["_rowaddr"]).equals(_rows_for_ids(ids)):
            return f"rows with ids {ids[0]}..{ids[-1]} differ from the generator"
        previous = int(ids[-1])
        seen += len(ids)
    expected_rows = spec.rows - expected_deleted_rows(spec)
    if seen != expected_rows:
        return f"{seen} live rows != expected {expected_rows}"
    return None


def _id_chunks(scanner: lance.LanceScanner) -> Iterator[np.ndarray]:
    """The scanned ``id`` column in chunks of exactly ``BATCH_ROWS`` rows.

    Only the last chunk is shorter, so two scans of the same rows yield equal
    chunks whatever batches each one produced. Each chunk is its own
    ``BATCH_ROWS`` buffer, so holding it keeps no larger array alive.
    """
    chunk = np.empty(BATCH_ROWS, dtype=np.int64)
    filled = 0
    for batch in scanner.to_batches():
        ids = batch.column("id").to_numpy()
        while len(ids):
            taken = min(BATCH_ROWS - filled, len(ids))
            chunk[filled : filled + taken] = ids[:taken]
            filled += taken
            ids = ids[taken:]
            if filled == BATCH_ROWS:
                yield chunk
                chunk = np.empty(BATCH_ROWS, dtype=np.int64)
                filled = 0
    if filled:
        yield chunk[:filled]


def _index_mismatch(ds: lance.LanceDataset, spec: FixtureSpec) -> Optional[str]:
    """Compare the rows filtered predicates select with and without ``key_idx``.

    The manifest can list an index whose files are missing or built from other
    keys; only searching it for each predicate the benchmark issues shows that
    the covered fragments select the generator's rows. Both scans read ``id``
    alone, in batches of ``BATCH_ROWS``: an ``id`` names its row, whose values
    were already compared with the generator. The cases' projections and batch
    sizes are not exercised here.
    """
    for predicate in filter(None, SCANS.values()):
        options = dict(
            columns=["id"], filter=predicate, batch_size=BATCH_ROWS, scan_in_order=True
        )
        indexed = ds.scanner(**options)
        if f"@{INDEX_NAME}(" not in indexed.explain_plan():
            return f"{predicate!r} is not answered through {INDEX_NAME}"
        unindexed = ds.scanner(**options, use_scalar_index=False)
        chunks = itertools.zip_longest(_id_chunks(indexed), _id_chunks(unindexed))
        for indexed_ids, unindexed_ids in chunks:
            if (
                indexed_ids is None
                or unindexed_ids is None
                or not np.array_equal(indexed_ids, unindexed_ids)
            ):
                return f"{predicate!r} through {INDEX_NAME} returns other rows"
    return None
