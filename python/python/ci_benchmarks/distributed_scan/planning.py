# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Benchmark implementations of the placements proposed in lance#11499."""

from __future__ import annotations

import pickle
from dataclasses import dataclass

import numpy as np
from lance._dataset.scanner import serialize_row_addrs

ARMS = (
    "baseline",
    "worker-fragment",
    "worker-sized",
    "prepared-fragment",
    "prepared-sized",
)


@dataclass(frozen=True)
class Scope:
    fragments: tuple[int, ...]
    # An oversized fragment can occupy multiple disjoint half-open address ranges.
    address_range: tuple[int, int] | None = None


def task_scopes(dataset, candidates, target_rows):
    if target_rows is None:
        return [Scope((fid,)) for fid in candidates]
    if target_rows < 1:
        raise ValueError(f"target_rows must be positive, got {target_rows}")

    scopes = []
    group = []
    rows = 0
    for fid in candidates:
        size = dataset.get_fragment(fid).physical_rows
        if group and rows + size > target_rows:
            scopes.append(Scope(tuple(group)))
            group, rows = [], 0
        if size > target_rows:
            base = fid << 32
            for offset in range(0, size, target_rows):
                stop = min(offset + target_rows, size)
                scopes.append(Scope((fid,), (base + offset, base + stop)))
        else:
            group.append(fid)
            rows += size
    if group:
        scopes.append(Scope(tuple(group)))
    return scopes


def prepare_masks(dataset, predicate, scopes, scan_stats):
    # The scanner mask consumes logical row IDs. Physical addresses place those
    # IDs in task scopes, including when a dataset has stable row IDs.
    selection = dataset.scanner(
        columns=[],
        with_row_id=True,
        with_row_address=True,
        filter=predicate,
        scan_stats_callback=scan_stats.append,
    ).to_table()
    addresses = selection["_rowaddr"].to_numpy()
    row_ids = selection["_rowid"].to_numpy()
    if np.any(addresses[1:] < addresses[:-1]):
        order = np.argsort(addresses)
        addresses, row_ids = addresses[order], row_ids[order]

    masks = []
    for scope in scopes:
        ranges = (
            [scope.address_range]
            if scope.address_range is not None
            else [(fid << 32, (fid + 1) << 32) for fid in scope.fragments]
        )
        pieces = []
        for begin, end in ranges:
            left, right = addresses.searchsorted([begin, end])
            pieces.append(row_ids[left:right])
        masks.append(serialize_row_addrs(np.concatenate(pieces).tolist()))
    return masks


def plan_tasks(dataset, arm, columns, predicate, batch_size, target_rows):
    """Return serialized, snapshot-pinned scanner arguments and driver counters."""
    if arm not in ARMS:
        raise ValueError(f"unknown benchmark arm {arm!r}")
    candidates = list(
        dataset.fragment_ids(filter=None if arm == "baseline" else predicate)
    )
    scopes = task_scopes(
        dataset, candidates, target_rows if arm.endswith("-sized") else None
    )
    stats = []
    prepared = arm.startswith("prepared-")
    masks = (
        prepare_masks(dataset, predicate, scopes, stats)
        if prepared and scopes
        else [None] * len(scopes)
    )
    payloads = []
    for scope, mask in zip(scopes, masks):
        worker_filter = None if prepared else predicate
        if scope.address_range is not None and not prepared:
            begin, end = scope.address_range
            bounds = f"_rowaddr >= {begin} AND _rowaddr < {end}"
            worker_filter = f"({predicate}) AND {bounds}" if predicate else bounds
        payloads.append(
            pickle.dumps(
                (
                    dataset.uri,
                    dataset.version,
                    scope.fragments,
                    columns,
                    worker_filter,
                    mask,
                    batch_size,
                ),
                protocol=5,
            )
        )
    return payloads, {
        "candidate_fragments": len(candidates),
        "driver_index_searches": sum(
            s.all_counts.get("scalar_index_evaluations", 0) for s in stats
        ),
        "selection_bytes": sum(len(mask) for mask in masks if mask is not None),
    }
