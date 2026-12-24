# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Split strategies of the distributed scan benchmark.

A strategy chooses split sizes and a worker reader. The references for each
strategy define direct comparisons within a workload. Both runners use
the same plan and WorkerSession.open_reader.
"""

from __future__ import annotations

import pickle
import re
import threading
import time
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

import lance

from ci_benchmarks.distributed_scan.resources import io_record

if TYPE_CHECKING:
    import pyarrow as pa

# Fragment caps of indexed splits that a campaign compares by default.
INDEXED_MAX_FRAGMENTS = (2, 8, 32)
_INDEX_AWARE = "worker-index-aware"


@dataclass(frozen=True)
class Strategy:
    name: str
    # "live" lists every live fragment without planning. The others call
    # plan_splits: one split per candidate fragment, row-capped splits, or
    # splits sized by scalar index coverage.
    sizing: str
    # "open" a pinned snapshot for each assignment, keep one "reused" handle
    # per worker, or decode a "partial" table state.
    reader: str
    use_scalar_index: bool = True
    indexed_max_fragments: Optional[int] = None
    # Direct comparisons to report alongside the baseline.
    references: Tuple[str, ...] = ()


_STRATEGIES = {
    strategy.name: strategy
    for strategy in (
        Strategy("baseline", "live", "open"),
        Strategy("worker-fragment", "fragment", "open", references=("baseline",)),
        Strategy("worker-sized", "rows", "open", references=("worker-fragment",)),
        Strategy(
            _INDEX_AWARE,
            "index-aware",
            "open",
            indexed_max_fragments=8,
            references=("worker-sized",),
        ),
        Strategy("worker-reused", "rows", "reused", references=("worker-sized",)),
        Strategy(
            "worker-no-index",
            "rows",
            "open",
            use_scalar_index=False,
            references=("worker-sized",),
        ),
        Strategy(
            "partial-fragment",
            "fragment",
            "partial",
            use_scalar_index=False,
            references=("worker-fragment",),
        ),
        Strategy(
            "partial-sized",
            "rows",
            "partial",
            use_scalar_index=False,
            references=("worker-sized", "worker-no-index", "partial-fragment"),
        ),
    )
}
# Names accepted without a fragment cap. `worker-index-aware` alone uses 8.
STRATEGIES = tuple(_STRATEGIES)


def strategy(name: str) -> Strategy:
    """Look up a strategy; `worker-index-aware-N` caps indexed splits at N fragments."""
    if not isinstance(name, str):
        raise ValueError(f"expected a strategy name, got {name!r}")
    if name in _STRATEGIES:
        return _STRATEGIES[name]
    match = re.fullmatch(rf"{_INDEX_AWARE}-([1-9][0-9]*)", name)
    if match is None:
        raise ValueError(
            f"unknown strategy {name!r}, expected one of {list(STRATEGIES)} "
            f"or {_INDEX_AWARE}-<fragments>"
        )
    cap = int(match.group(1))
    if cap >= 2**64:
        raise ValueError(f"indexed_max_fragments must fit u64, got {cap}")
    return replace(_STRATEGIES[_INDEX_AWARE], name=name, indexed_max_fragments=cap)


def default_strategies(indexed_max_fragments=INDEXED_MAX_FRAGMENTS) -> List[str]:
    """Every strategy, with one index-aware strategy per fragment cap."""
    names = []
    for name in STRATEGIES:
        if name == _INDEX_AWARE:
            names.extend(f"{_INDEX_AWARE}-{cap}" for cap in indexed_max_fragments)
        else:
            names.append(name)
    return names


def require_build_support(name: str) -> Strategy:
    """Refuse a strategy that the imported Lance build cannot run."""
    chosen = strategy(name)
    if chosen.reader == "partial" and not hasattr(lance, "scan_partial_state"):
        raise RuntimeError(
            f"The {name} strategy needs lance.scan_partial_state, "
            "which this build lacks."
        )
    if chosen.sizing != "live" and not hasattr(lance.LanceScanner, "plan_splits"):
        raise RuntimeError(
            f"The {name} strategy needs LanceScanner.plan_splits, "
            "which this build lacks."
        )
    return chosen


@dataclass
class Plan:
    """One query's assignments and what each driver stage cost."""

    tasks: List[Dict[str, Any]]
    payloads: List[bytes]
    candidate_fragment_ids: List[int]
    # Seconds spent planning splits, serializing partial states and pickling.
    split_s: float
    state_s: float
    pickle_s: float
    state_bytes: int

    def metrics(self):
        return {
            "tasks": len(self.tasks),
            "candidate_fragments": len(self.candidate_fragment_ids),
            "split_s": self.split_s,
            "state_s": self.state_s,
            "pickle_s": self.pickle_s,
            "payload_bytes": sum(map(len, self.payloads)),
            "state_bytes": self.state_bytes,
        }


def split_caps(chosen: Strategy, target_rows: Optional[int]) -> Dict[str, int]:
    """The plan_splits arguments of a strategy."""
    if chosen.sizing in ("rows", "index-aware") and target_rows is None:
        raise ValueError(f"{chosen.name} requires target_rows")
    if chosen.sizing == "rows":
        return {"max_rows": target_rows}
    if chosen.sizing == "index-aware":
        return {
            "indexed_max_fragments": chosen.indexed_max_fragments,
            "unindexed_max_rows": target_rows,
        }
    return {}


def plan(dataset, name, columns, predicate, batch_size, target_rows) -> Plan:
    """Plan one query on an open dataset, timing each stage separately."""
    chosen = require_build_support(name)
    started = time.perf_counter()
    if chosen.sizing == "live":
        scopes = [
            ([fragment.fragment_id], None, None) for fragment in dataset.get_fragments()
        ]
    else:
        # Every reader gets the splits of the same indexed plan, so a strategy
        # that reads without indices still receives identical assignments.
        scanner = dataset.scanner(
            columns=columns,
            filter=predicate,
            batch_size=batch_size,
            late_materialization=False,
        )
        scopes = [
            (
                list(dict.fromkeys(s.fragment_id for s in split)),
                [(s.fragment_id, s.row_offset, s.row_count) for s in split],
                split,
            )
            for split in scanner.plan_splits(**split_caps(chosen, target_rows))
        ]
    split_done = time.perf_counter()

    tasks = []
    state_s = 0.0
    state_bytes = 0
    for fragment_ids, slices, split in scopes:
        task = dict(
            uri=dataset.uri,
            version=dataset.version,
            fragment_ids=fragment_ids,
            columns=columns,
            filter=predicate,
            batch_size=batch_size,
        )
        if chosen.reader == "partial":
            state_started = time.perf_counter()
            task["partial_state"] = dataset.serialize_partial_state(split)
            state_s += time.perf_counter() - state_started
            state_bytes += len(task["partial_state"])
        else:
            task["slices"] = slices
        tasks.append(task)

    pickle_started = time.perf_counter()
    payloads = [pickle.dumps(task, protocol=5) for task in tasks]
    pickle_s = time.perf_counter() - pickle_started
    return Plan(
        tasks=tasks,
        payloads=payloads,
        candidate_fragment_ids=list(
            dict.fromkeys(fid for ids, *_ in scopes for fid in ids)
        ),
        split_s=split_done - started,
        state_s=state_s,
        pickle_s=pickle_s,
        state_bytes=state_bytes,
    )


@dataclass
class TaskReader:
    """A native batch stream and the counters for this assignment.

    A partial scan exposes no storage counters: its `source` and `open_io`
    are None.
    """

    source: Any
    reader: pa.RecordBatchReader
    open_io: Optional[Dict[str, int]]
    opened: bool
    open_s: Optional[float]


class WorkerSession:
    """One Lance session and the pinned handles retained by worker-reused."""

    def __init__(self):
        self.session = lance.Session()
        self.handles = {}
        self.lock = threading.Lock()

    def open_reader(self, name, task, callback) -> TaskReader:
        """Open the assigned scope using the strategy selected by the driver.

        Synchronize cache lookup and first open of a reused handle. The
        standalone runner can run several assignments in parallel per worker.
        """
        chosen = strategy(name)
        if chosen.reader == "partial":
            reader = lance.scan_partial_state(
                task["uri"],
                task["partial_state"],
                task["columns"],
                task["filter"],
                session=self.session,
                batch_size=task["batch_size"],
                late_materialization=False,
                scan_stats_callback=callback,
            )
            # Decoding state and constructing the reader share a native call.
            return TaskReader(None, reader, None, True, None)

        started = time.monotonic()
        uri, version = task["uri"], task["version"]
        if chosen.reader == "reused":
            with self.lock:
                dataset = self.handles.get((uri, version))
                opened = dataset is None
                if opened:
                    dataset = lance.dataset(uri, version=version, session=self.session)
                    self.handles[uri, version] = dataset
        else:
            dataset = lance.dataset(uri, version=version, session=self.session)
            opened = True
        if dataset.version != version:
            raise RuntimeError(
                f"Assignment pinned version {version} of {uri} "
                f"but opened version {dataset.version}"
            )
        open_io = io_record(dataset.io_stats_incremental())
        if task["slices"] is None:
            fragments = []
            for fid in task["fragment_ids"]:
                fragment = dataset.get_fragment(fid)
                if fragment is None:
                    raise ValueError(
                        f"Assignment references fragment {fid}, which "
                        f"is not in version {version} of {uri}"
                    )
                fragments.append(fragment)
            scope = {"fragments": fragments}
        else:
            scope = {
                "fragment_slices": [lance.FragmentSlice(*s) for s in task["slices"]]
            }
        open_s = time.monotonic() - started
        reader = dataset.scanner(
            columns=task["columns"],
            filter=task["filter"],
            batch_size=task["batch_size"],
            late_materialization=False,
            use_scalar_index=chosen.use_scalar_index,
            scan_stats_callback=callback,
            **scope,
        ).to_reader()
        return TaskReader(dataset, reader, open_io, opened, open_s)
