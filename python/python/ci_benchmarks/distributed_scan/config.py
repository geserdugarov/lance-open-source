# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Validated configuration for the distributed scan benchmark.

Every knob is validated when its object is constructed so that an invalid
matrix fails before a fixture is written or a worker process is started.
"""

from __future__ import annotations

import os
import struct
import threading
from dataclasses import dataclass
from multiprocessing.synchronize import SEM_VALUE_MAX
from typing import Any, Dict, List, Optional

from ci_benchmarks.distributed_scan.planning import strategy

# Keys are drawn from [0, KEY_CARDINALITY), so every key value repeats and a
# projection of `key` alone keeps many duplicate rows.
KEY_CARDINALITY = 1000

LAYOUTS = ("tiny", "large", "skewed")
DEFAULT_FRAGMENTS = {"tiny": 64, "large": 2, "skewed": 16}
INDEX_COVERAGES = ("complete", "partial", "absent")
DELETIONS = ("none", "sparse")

# Predicates over the nullable, indexed `key` column. NULL keys never match.
SCANS: Dict[str, Optional[str]] = {
    "full": None,
    # About 0.1% of the rows with a non-NULL key.
    "selective": "key = 17",
    # About 95% of the rows with a non-NULL key.
    "broad": "key >= 50",
    # Matches nothing, so every task is empty work.
    "empty": "key < 0",
}
PROJECTIONS: Dict[str, List[str]] = {
    "narrow": ["key"],
    "variable_width": ["id", "key", "payload"],
}

CACHE_STATES = ("cold", "warm")

# Lance plans scans with batch sizes up to u32::MAX rows.
BATCH_SIZE_MAX = 2**32 - 1
# A row address keeps the row's offset within its fragment in 32 bits.
FRAGMENT_ROWS_MAX = 2**32 - 1
# Row IDs 0 .. rows - 1 are stored in a signed int64 column.
ROWS_MAX = 2**63
# Fragment IDs are 32-bit and the generator assigns them from 0; the largest
# ID, 0xFFFFFFFF, is Lance's tombstone and never assigned.
FRAGMENTS_MAX = 2**32 - 1
_USIZE_MAX = 2 ** (8 * struct.calcsize("N")) - 1
# LANCE_CPU_THREADS is a `usize` that sizes the blocking pool of Lance's CPU
# runtime; tokio adds the runtime's one worker thread to it, and the sum must
# still fit a `usize`.
CPU_THREADS_MAX = _USIZE_MAX - 1
# LANCE_IO_THREADS is parsed as a `usize`, but the standard I/O scheduler keeps
# it as a `u32` capacity, which a larger value would wrap around.
IO_THREADS_MAX = min(_USIZE_MAX, 2**32 - 1)
# Transport credits are a semaphore's count.
TRANSPORT_CAPACITY_MAX = SEM_VALUE_MAX


def _require_int(
    name: str, value: Any, minimum: int, maximum: Optional[int] = None
) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"{name} must be an integer >= {minimum}, got {value!r} "
            f"of type {type(value).__name__}"
        )
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be <= {maximum}, got {value}")


def _require_timeout(name: str, value: Any) -> None:
    # Deadlines are capped at threading.TIMEOUT_MAX, the longest timeout a lock
    # or event wait accepts. A single connection wait can accept less (Linux
    # rejects it at this cap), so waiters must poll connections in shorter
    # steps. The chained comparison also rejects NaN and infinities, and
    # compares integers too large for a float exactly instead of converting.
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not 0 < value <= threading.TIMEOUT_MAX
    ):
        raise ValueError(
            f"{name} must be a finite number of seconds > 0 and <= "
            f"threading.TIMEOUT_MAX ({threading.TIMEOUT_MAX:g}), got {value!r}"
        )


def _require_choice(name: str, value: Any, choices) -> None:
    # Every choice is a string; checking the type first keeps an unhashable
    # value from failing the lookup with a TypeError.
    if not isinstance(value, str) or value not in choices:
        raise ValueError(f"{name} must be one of {sorted(choices)}, got {value!r}")


@dataclass(frozen=True)
class FixtureSpec:
    """A deterministic synthetic dataset.

    Rows are a pure function of their global row number, so a spec always
    produces the same data, fragment boundaries, index coverage and deletions.
    """

    rows: int
    layout: str
    index_coverage: str
    deletions: str
    # Number of fragments; ``None`` selects the layout default.
    fragments: Optional[int] = None
    id_zonemap: bool = False

    def __post_init__(self):
        _require_int("rows", self.rows, 1, ROWS_MAX)
        _require_choice("layout", self.layout, LAYOUTS)
        _require_choice("index_coverage", self.index_coverage, INDEX_COVERAGES)
        _require_choice("deletions", self.deletions, DELETIONS)
        if not isinstance(self.id_zonemap, bool):
            raise ValueError(f"id_zonemap must be a bool, got {self.id_zonemap!r}")
        if self.fragments is not None:
            _require_int("fragments", self.fragments, 1, FRAGMENTS_MAX)
        fragments = self.fragment_count
        if self.layout == "skewed" and fragments < 2:
            raise ValueError(
                f"layout 'skewed' needs at least 2 fragments, got {fragments}"
            )
        if self.index_coverage == "partial" and fragments < 2:
            raise ValueError(
                "index_coverage 'partial' needs at least 2 fragments to leave one "
                f"unindexed, got {fragments}"
            )
        if self.rows < fragments:
            raise ValueError(
                f"rows ({self.rows}) must be >= fragments ({fragments}) so that "
                "no fragment is empty"
            )
        if self.layout == "skewed" and self.rows - self.rows // 2 < fragments - 1:
            raise ValueError(
                f"rows ({self.rows}) is too small for a skewed layout with "
                f"{fragments} fragments: the small fragments share only "
                f"{self.rows - self.rows // 2} rows"
            )
        if self.largest_fragment_rows > FRAGMENT_ROWS_MAX:
            raise ValueError(
                f"the largest fragment of {self.rows} rows in a {self.layout!r} "
                f"layout with {fragments} fragments holds "
                f"{self.largest_fragment_rows} rows, more than Lance's fragment "
                f"capacity of {FRAGMENT_ROWS_MAX}; use more fragments"
            )

    @property
    def fragment_count(self) -> int:
        if self.fragments is not None:
            return self.fragments
        return DEFAULT_FRAGMENTS[self.layout]

    @property
    def largest_fragment_rows(self) -> int:
        """Rows of the largest fragment, computed without listing every fragment."""
        if self.layout == "skewed":
            # One fragment holds half of the rows; the rest share the remainder.
            remainder = self.rows - self.rows // 2
            return max(self.rows // 2, -(-remainder // (self.fragment_count - 1)))
        return -(-self.rows // self.fragment_count)


@dataclass(frozen=True)
class QuerySpec:
    """The scan every arm must answer: a named predicate and projection."""

    scan: str
    projection: str
    # Rows per batch requested from the native scanner.
    batch_size: int = 8192

    def __post_init__(self):
        _require_choice("scan", self.scan, SCANS)
        _require_choice("projection", self.projection, PROJECTIONS)
        _require_int("batch_size", self.batch_size, 1, BATCH_SIZE_MAX)

    @property
    def filter(self) -> Optional[str]:
        return SCANS[self.scan]

    @property
    def columns(self) -> List[str]:
        return list(PROJECTIONS[self.projection])


@dataclass(frozen=True)
class PoolConfig:
    """Worker processes and the resources each one may use."""

    # Separate worker processes, standing in for data nodes.
    workers: int = 2
    # Tasks one worker executes at the same time.
    local_concurrency: int = 1
    # LANCE_CPU_THREADS / LANCE_IO_THREADS for every worker; ``None`` keeps the
    # Lance defaults.
    lance_cpu_threads: Optional[int] = None
    lance_io_threads: Optional[int] = None
    # Messages that may be buffered between all workers and the coordinator.
    # A worker blocks once the transport is full, so a slow consumer applies
    # backpressure instead of growing memory.
    transport_capacity: int = 16
    start_timeout_s: float = 120.0

    def __post_init__(self):
        _require_int("workers", self.workers, 1)
        _require_int("local_concurrency", self.local_concurrency, 1)
        if self.lance_cpu_threads is not None:
            _require_int(
                "lance_cpu_threads", self.lance_cpu_threads, 1, CPU_THREADS_MAX
            )
        if self.lance_io_threads is not None:
            _require_int("lance_io_threads", self.lance_io_threads, 1, IO_THREADS_MAX)
        _require_int(
            "transport_capacity", self.transport_capacity, 1, TRANSPORT_CAPACITY_MAX
        )
        _require_timeout("start_timeout_s", self.start_timeout_s)


@dataclass(frozen=True)
class RunConfig:
    """How queries are issued against a started pool."""

    arm: str = "baseline"
    cache_state: str = "warm"
    # Queries in flight at the same time.
    concurrent_queries: int = 1
    # Measured queries, followed by summary statistics.
    queries: int = 5
    # Unmeasured queries issued first; they fill the caches in the warm state.
    warmup_queries: int = 1
    # Close each query once this many batches were consumed, cancelling its
    # remaining work. ``None`` consumes every batch.
    close_after_batches: Optional[int] = None
    # Compare one unmeasured query with an unsplit native scan before timing.
    verify: bool = False
    # Fail if no worker message arrives for this long while work is pending.
    idle_timeout_s: float = 300.0
    target_rows: int = 32768

    def __post_init__(self):
        chosen = strategy(self.strategy_name)
        if chosen.reader == "reused" and self.cache_state == "cold":
            raise ValueError("worker-reused needs a warm session across tasks")
        _require_int("target_rows", self.target_rows, 1, 2**64 - 1)
        _require_choice("cache_state", self.cache_state, CACHE_STATES)
        if self.cache_state == "cold" and not hasattr(os, "posix_fadvise"):
            raise ValueError(
                "cache_state 'cold' drops the page cache with os.posix_fadvise, "
                "which this platform does not provide"
            )
        _require_int("concurrent_queries", self.concurrent_queries, 1)
        _require_int("queries", self.queries, 1)
        _require_int("warmup_queries", self.warmup_queries, 0)
        if self.close_after_batches is not None:
            _require_int("close_after_batches", self.close_after_batches, 1)
        if not isinstance(self.verify, bool):
            raise ValueError(f"verify must be a bool, got {self.verify!r}")
        _require_timeout("idle_timeout_s", self.idle_timeout_s)

    @property
    def strategy_name(self) -> str:
        # Keep the standalone CLI's original case IDs.
        return "baseline" if self.arm == "fragment" else self.arm
