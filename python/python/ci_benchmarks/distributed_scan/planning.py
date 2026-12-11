# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Benchmark implementations of the placements proposed in lance#11499."""

from __future__ import annotations

import os
import pickle
from importlib import import_module

import lance

ARMS = (
    "baseline",
    "worker-fragment",
    "worker-sized",
    "prepared-fragment",
    "prepared-sized",
)
DEFAULT_ADAPTER = "lance._distributed_scan_bench"


def native_benchmark():
    """Load operations from the installed candidate only when an arm needs them."""
    name = os.environ.get("DSCAN_PLANNING_ADAPTER", DEFAULT_ADAPTER)
    try:
        adapter = import_module(name)
    except ImportError as exc:
        raise RuntimeError(
            f"Cannot load the candidate's planning adapter {name!r}. "
            "Use the baseline arms on a stock Lance build or install the candidate "
            "in the environment under measurement."
        ) from exc
    for operation in ("prepare", "read_prepared"):
        if not callable(getattr(adapter, operation, None)):
            raise RuntimeError(
                f"Planning adapter {name!r} does not provide {operation} on this build"
            )
    return adapter


def plan_assignments(dataset, arm, columns, predicate, batch_size, target_rows):
    """Plan once per query, independently of how the runner transports the tasks."""
    if arm not in ARMS:
        raise ValueError(f"unknown benchmark arm {arm!r}")
    options = dict(
        columns=columns,
        filter=predicate,
        batch_size=batch_size,
        late_materialization=False,
    )
    # A scope is a task's fragment IDs and, for a sized task, its split as
    # (fragment_id, row_offset, row_count) slices.
    if arm.endswith("-sized"):
        scanner = dataset.scanner(**options)
        if not hasattr(scanner, "plan_splits"):
            raise RuntimeError(
                f"The {arm} arm needs LanceScanner.plan_splits, which this Lance "
                "build lacks. Use the per-fragment arms."
            )
        scopes = [
            (
                list(dict.fromkeys(s.fragment_id for s in split)),
                [(s.fragment_id, s.row_offset, s.row_count) for s in split],
            )
            for split in scanner.plan_splits(max_rows=target_rows)
        ]
        candidates = list(dict.fromkeys(fid for ids, _ in scopes for fid in ids))
    else:
        if arm == "baseline":
            candidates = [fragment.fragment_id for fragment in dataset.get_fragments()]
        else:
            candidates = list(dataset.fragment_ids(filter=predicate))
        scopes = [([fid], None) for fid in candidates]
    searches = residual_fragments = selection_bytes = 0
    if arm.startswith("prepared-") and scopes:
        scanner = dataset.scanner(
            fragments=[dataset.get_fragment(fid) for fid in candidates], **options
        )
        plans, searches, residual_fragments, selection_bytes = (
            native_benchmark().prepare(scanner, scopes)
        )
    else:
        plans = [None] * len(scopes)
    assignments = [
        dict(
            uri=dataset.uri,
            version=dataset.version,
            fragment_ids=fragment_ids,
            slices=slices,
            columns=columns,
            filter=predicate if plan is None else None,
            batch_size=batch_size,
            plan=plan,
        )
        for (fragment_ids, slices), plan in zip(scopes, plans, strict=True)
    ]
    return assignments, {
        "candidate_fragments": len(candidates),
        "driver_index_searches": searches,
        "residual_fragments": residual_fragments,
        "selection_bytes": selection_bytes,
    }


def plan_tasks(dataset, arm, columns, predicate, batch_size, target_rows):
    """Serialize a query's assignments for Ray actors."""
    tasks, stats = plan_assignments(
        dataset, arm, columns, predicate, batch_size, target_rows
    )
    return [pickle.dumps(task, protocol=5) for task in tasks], stats


def open_task_reader(dataset, task, callback, fragments=None):
    if task["plan"] is not None:
        return native_benchmark().read_prepared(
            dataset, task["plan"], task["columns"], task["batch_size"], callback
        )
    if task["slices"] is not None:
        scope = {"fragment_slices": [lance.FragmentSlice(*s) for s in task["slices"]]}
    else:
        if fragments is None:
            fragments = [dataset.get_fragment(fid) for fid in task["fragment_ids"]]
        scope = {"fragments": fragments}
    return dataset.scanner(
        columns=task["columns"],
        filter=task["filter"],
        batch_size=task["batch_size"],
        late_materialization=False,
        scan_stats_callback=callback,
        **scope,
    ).to_reader()
