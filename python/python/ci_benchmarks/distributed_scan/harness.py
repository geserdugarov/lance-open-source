# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Coordinator of the distributed scan benchmark.

The coordinator pins one snapshot, plans each query into tasks, dispatches the
tasks to separate worker processes and consumes every returned batch. Latency
spans planning, transport, deserialization and consumption, not only native
execution.

Full and partial scans share the same split planner and result verifier.
"""

from __future__ import annotations

import itertools
import math
import multiprocessing
import multiprocessing.connection
import os
import pickle
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
)

import lance
import pyarrow as pa

from ci_benchmarks.distributed_scan import resources
from ci_benchmarks.distributed_scan.config import PoolConfig, QuerySpec, RunConfig
from ci_benchmarks.distributed_scan.environment import import_paths
from ci_benchmarks.distributed_scan.fixtures import FIXTURE_REVISION, FixtureInfo
from ci_benchmarks.distributed_scan.planning import plan
from ci_benchmarks.distributed_scan.resources import io_record
from ci_benchmarks.distributed_scan.worker import (
    FRAME_HEADER,
    worker_main,
)
from ci_benchmarks.utils import wipe_os_cache

if TYPE_CHECKING:
    from multiprocessing.connection import Connection

_POLL_S = 0.05
_READ_CHUNK_BYTES = 1 << 22


class DistributedScanError(RuntimeError):
    """A query could not complete; the message names the failing task."""


class WorkerExitedError(DistributedScanError):
    """A worker process exited while work was pending."""


@dataclass
class _Query:
    query_id: int
    phase: str
    submitted_at: float
    retain: bool
    close_after_batches: Optional[int]
    tasks: Dict[int, Dict[str, Any]] = field(default_factory=dict)
    pending: set = field(default_factory=set)
    batches: List[pa.RecordBatch] = field(default_factory=list)
    observation: Dict[str, Any] = field(default_factory=dict)
    task_observations: List[Dict[str, Any]] = field(default_factory=list)
    schemas: Dict[int, bytes] = field(default_factory=dict)
    closing: bool = False
    output_schema: Optional[pa.Schema] = None


@dataclass
class QueryResult:
    """One completed query, its raw observations and (when retained) its rows."""

    observation: Dict[str, Any]
    tasks: List[Dict[str, Any]]
    table: Optional[pa.Table]


class WorkerPool:
    """Worker processes started with ``spawn``, reused across queries.

    ``spawn`` gives every worker a fresh interpreter: forking a process that
    already runs Lance's native thread pools is unsafe. Use as a context
    manager so that workers are always stopped.

    Each worker returns results through its own pipe, whose write end only the
    worker holds: if the worker dies, even in the middle of a message, reading
    the pipe ends instead of blocking. Frames are assembled from whatever bytes
    have arrived, so a worker that stalls in the middle of a message runs into
    the receive deadline rather than blocking the coordinator. A semaphore
    shared by all workers bounds the messages in transit to
    ``transport_capacity``.
    """

    def __init__(self, config: PoolConfig):
        if not resources.AVAILABLE:
            raise NotImplementedError(
                "The distributed scan harness measures its processes with the "
                "POSIX resource module, which this platform does not provide"
            )
        self.config = config
        self._context = multiprocessing.get_context("spawn")
        self.credits = self._context.BoundedSemaphore(config.transport_capacity)
        self.inbound = [self._context.Queue() for _ in range(config.workers)]
        self.readers: List[Connection] = []
        self.processes: List[multiprocessing.process.BaseProcess] = []
        self.worker_info: List[Optional[Dict[str, Any]]] = [None] * config.workers
        self.startup_s: Optional[float] = None
        # Bytes received from each pipe that do not yet form a whole frame.
        self._pending: Dict[Connection, bytearray] = {}
        self._request_ids = itertools.count()
        # Workers remember cancelled query IDs, so IDs must be unique per pool,
        # not per coordinator.
        self.query_ids = itertools.count()
        self.task_ids = itertools.count()
        self._stopping = False

    def __enter__(self) -> "WorkerPool":
        try:
            self.start()
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def start(self) -> None:
        started = time.monotonic()
        env = {
            name: str(threads)
            for name, threads in (
                ("LANCE_CPU_THREADS", self.config.lance_cpu_threads),
                ("LANCE_IO_THREADS", self.config.lance_io_threads),
            )
            if threads is not None
        }
        saved = {name: os.environ.get(name) for name in env}
        # Thread pool sizes are read once when Lance initializes, so they must
        # be in the environment a spawned worker starts with.
        os.environ.update(env)
        try:
            for index, inbound in enumerate(self.inbound):
                reader, writer = self._context.Pipe(duplex=False)
                process = self._context.Process(
                    target=worker_main,
                    args=(
                        index,
                        self.config.local_concurrency,
                        inbound,
                        writer,
                        self.credits,
                    ),
                    name=f"dscan-worker-{index}",
                    daemon=True,
                )
                process.start()
                writer.close()
                self.readers.append(reader)
                self.processes.append(process)
        finally:
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
        deadline = started + self.config.start_timeout_s
        expected_paths = import_paths()
        while any(info is None for info in self.worker_info):
            message = self.receive(deadline, "waiting for workers to start")
            if message[0] == "ready":
                if message[2]["imports"] != expected_paths:
                    raise DistributedScanError(
                        f"Worker {message[1]} loaded different packages: "
                        f"{message[2]['imports']}, coordinator {expected_paths}"
                    )
                self.worker_info[message[1]] = message[2]
            else:
                raise DistributedScanError(
                    f"Unexpected message {message[0]!r} while starting workers"
                )
        self.startup_s = time.monotonic() - started

    def _exited(self, index: int, detail: str) -> WorkerExitedError:
        process = self.processes[index]
        process.join(5.0)
        return WorkerExitedError(
            f"Worker {index} (pid {process.pid}) exited with code "
            f"{process.exitcode} while work was pending{detail}"
        )

    def _check_workers(self) -> None:
        for index, process in enumerate(self.processes):
            if not process.is_alive():
                raise self._exited(index, "")

    def _read_available(self, reader: Connection) -> bool:
        """Buffer what ``reader`` has; False once its worker closed the pipe.

        Called only when ``reader`` is readable, so the read does not block.
        """
        chunk = os.read(reader.fileno(), _READ_CHUNK_BYTES)
        if not chunk:
            return False
        self._pending.setdefault(reader, bytearray()).extend(chunk)
        return True

    def _pop_frame(self) -> Optional[bytes]:
        """A complete buffered message, taking each pipe in turn."""
        for reader in list(self._pending):
            pending = self._pending[reader]
            if len(pending) < FRAME_HEADER.size:
                continue
            (length,) = FRAME_HEADER.unpack_from(pending)
            end = FRAME_HEADER.size + length
            if len(pending) < end:
                continue
            payload = bytes(pending[FRAME_HEADER.size : end])
            del pending[:end]
            # Move this pipe last, so a busy worker cannot starve the others.
            self._pending[reader] = self._pending.pop(reader)
            self.credits.release()
            return payload
        return None

    def receive(self, deadline: float, waiting_for: str):
        """Next worker message; fails on worker exit, worker error or deadline.

        The deadline covers the whole message, including a body that is still
        arriving after its header.
        """
        while True:
            payload = self._pop_frame()
            if payload is not None:
                break
            # Checked after every read, so a frame still being assembled
            # cannot complete past the deadline.
            if time.monotonic() > deadline:
                self._check_workers()
                raise TimeoutError(
                    f"No complete worker message within the timeout while {waiting_for}"
                )
            timeout = min(_POLL_S, max(0.0, deadline - time.monotonic()))
            ready = multiprocessing.connection.wait(self.readers, timeout)
            for reader in ready:
                if not self._read_available(reader):
                    partial = bool(self._pending.get(reader))
                    raise self._exited(
                        self.readers.index(reader),
                        ", ending its result stream"
                        + (" in the middle of a message" if partial else ""),
                    )
            if not ready:
                self._check_workers()
        message = pickle.loads(payload)
        if message[0] == "worker_error":
            raise DistributedScanError(f"Worker {message[1]} failed:\n{message[2]}")
        return message

    def send(self, worker_index: int, message) -> None:
        self.inbound[worker_index].put(message)

    def broadcast(self, message) -> None:
        for inbound in self.inbound:
            inbound.put(message)

    def resources(self, reset: bool, timeout_s: float = 60.0) -> List[Dict[str, Any]]:
        """CPU/peak RSS of every worker; ``reset`` starts a new peak phase.

        Only call while no query is in flight, so no batch message is waiting.
        """
        request_id = next(self._request_ids)
        self.broadcast(("resources", request_id, reset))
        reports: List[Optional[Dict[str, Any]]] = [None] * len(self.processes)
        deadline = time.monotonic() + timeout_s
        while any(report is None for report in reports):
            message = self.receive(deadline, "collecting worker resources")
            if message[0] != "resources" or message[2] != request_id:
                raise DistributedScanError(
                    f"Unexpected message {message[0]!r} while collecting resources"
                )
            reports[message[1]] = message[3]
        return reports

    def close(self, timeout_s: float = 10.0) -> None:
        if self._stopping:
            return
        self._stopping = True
        for process, inbound in zip(self.processes, self.inbound):
            if process.is_alive():
                inbound.put(("stop",))
        deadline = time.monotonic() + timeout_s
        open_readers = list(self.readers)
        # Keep draining so that workers waiting for a transport credit can
        # exit. Reads never block, so a stalled worker cannot hold up shutdown
        # past the deadline, after which it is terminated.
        while open_readers and time.monotonic() < deadline:
            for reader in multiprocessing.connection.wait(open_readers, _POLL_S):
                if not self._read_available(reader):
                    open_readers.remove(reader)
            while self._pop_frame() is not None:
                pass
        for process in self.processes:
            if process.is_alive():
                process.terminate()
            process.join(timeout_s)
        for reader in self.readers:
            reader.close()
        for inbound in self.inbound:
            inbound.cancel_join_thread()
            inbound.close()


def native_scan(fixture: FixtureInfo, query: QuerySpec) -> pa.Table:
    """The unsplit native scan that every arm must reproduce as a multiset."""
    dataset = lance.dataset(fixture.uri, version=fixture.version)
    return dataset.to_table(columns=query.columns, filter=query.filter)


def assert_same_multiset(actual: pa.Table, expected: pa.Table) -> None:
    """Same exact schema and same rows with multiplicity, in any order."""
    if not actual.schema.equals(expected.schema, check_metadata=True):
        raise AssertionError(
            f"Output schema differs from the native scan:\n{actual.schema}\n"
            f"!=\n{expected.schema}"
        )
    if actual.num_rows != expected.num_rows:
        raise AssertionError(
            f"Row count {actual.num_rows} differs from the native scan's "
            f"{expected.num_rows}"
        )
    # Sorting by every column puts equal rows next to each other, so equal
    # multisets produce equal tables; NULLs sort last on both sides.
    keys = [(name, "ascending") for name in expected.column_names]
    if not actual.sort_by(keys).equals(expected.sort_by(keys)):
        raise AssertionError("Rows differ from the native scan as a multiset")


class Coordinator:
    """Plans, dispatches and consumes queries over a started :class:`WorkerPool`."""

    def __init__(self, pool: WorkerPool, fixture: FixtureInfo, query: QuerySpec):
        self.pool = pool
        self.fixture = fixture
        self.query = query
        self._warm_session: Optional[lance.Session] = None

    def _session(self, cache_state: str) -> lance.Session:
        if cache_state == "cold":
            return lance.Session()
        if self._warm_session is None:
            self._warm_session = lance.Session()
        return self._warm_session

    def _drop_page_cache(self) -> float:
        """Evict the fixture's files from the page cache; the seconds it took."""
        started = time.monotonic()
        # Advice does not evict dirty pages, and a fixture written moments ago
        # still has them, so its files are written out first.
        for path in Path(self.fixture.uri).rglob("*"):
            if path.is_file():
                descriptor = os.open(path, os.O_RDONLY)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
        wipe_os_cache(self.fixture.uri)
        return time.monotonic() - started

    def _start(
        self, run: RunConfig, phase: str, retain: bool, cache_drop_s: Optional[float]
    ) -> _Query:
        query_id = next(self.pool.query_ids)
        submitted_at = time.monotonic()
        planning_cpu_started = resources.cpu_seconds()
        dataset = lance.dataset(
            self.fixture.uri,
            version=self.fixture.version,
            session=self._session(run.cache_state),
        )
        opened_at = time.monotonic()
        planned = plan(
            dataset,
            run.strategy_name,
            self.query.columns,
            self.query.filter,
            self.query.batch_size,
            run.target_rows,
        )
        output_schema = None
        if not planned.tasks:
            # Without tasks nothing reports a schema, so derive it here.
            output_schema = dataset.scanner(
                columns=self.query.columns, filter=self.query.filter
            ).projected_schema
        # Planning runs on this thread alone, so the session's I/O since the
        # previous query's planning belongs to this query.
        planning_io = dataset.io_stats_incremental()
        state = _Query(
            query_id=query_id,
            phase=phase,
            submitted_at=submitted_at,
            retain=retain,
            close_after_batches=run.close_after_batches,
            output_schema=output_schema,
        )
        for task_index, task in enumerate(planned.tasks):
            task_id = next(self.pool.task_ids)
            # Static round-robin placement, as a connector assigning fragments
            # to data nodes would do.
            state.tasks[task_id] = {
                "worker_index": task_index % len(self.pool.processes),
                "fragment_ids": task["fragment_ids"],
            }
        serialized_at = time.monotonic()
        planning_cpu = resources.cpu_seconds()
        for (task_id, task), payload in zip(
            state.tasks.items(), planned.payloads, strict=True
        ):
            task["dispatched_at"] = time.monotonic()
            state.pending.add(task_id)
            self.pool.send(
                task["worker_index"],
                (
                    "task",
                    query_id,
                    task_id,
                    run.cache_state,
                    run.strategy_name,
                    payload,
                ),
            )
        dispatched_at = time.monotonic()
        state.observation = {
            **planned.metrics(),
            "query_id": query_id,
            "phase": phase,
            "cache_drop_s": cache_drop_s,
            "submitted_at": submitted_at,
            "open_s": opened_at - submitted_at,
            "planning_s": serialized_at - submitted_at,
            # Process CPU, which includes Lance's native threads; the
            # coordinator consumes no batches while it plans.
            "planning_cpu_s": planning_cpu["user"]
            - planning_cpu_started["user"]
            + planning_cpu["system"]
            - planning_cpu_started["system"],
            "dispatch_s": dispatched_at - serialized_at,
            "open_io": io_record(planning_io),
            "batches": 0,
            "rows": 0,
            "wire_bytes": 0,
            "arrow_bytes": 0,
            "deserialize_s": 0.0,
            "first_batch_s": None,
            "closed_early": False,
            "cancel_requested_at": None,
        }
        return state

    def _consume_batch(self, state: _Query, payload: bytes) -> None:
        observation = state.observation
        if state.closing:
            discarded = observation.get("discarded_batches", 0)
            observation["discarded_batches"] = discarded + 1
            return
        decode_started = time.monotonic()
        batch = pa.ipc.open_stream(payload).read_next_batch()
        now = time.monotonic()
        observation["deserialize_s"] += now - decode_started
        if observation["first_batch_s"] is None:
            observation["first_batch_s"] = now - state.submitted_at
        observation["batches"] += 1
        observation["rows"] += batch.num_rows
        observation["wire_bytes"] += len(payload)
        observation["arrow_bytes"] += batch.nbytes
        if state.retain:
            state.batches.append(batch)
        if (
            state.close_after_batches is not None
            and observation["batches"] >= state.close_after_batches
        ):
            self._cancel(state)

    def _cancel(self, state: _Query) -> None:
        state.closing = True
        state.observation["closed_early"] = True
        state.observation["cancel_requested_at"] = time.monotonic()
        for worker_index in {task["worker_index"] for task in state.tasks.values()}:
            self.pool.send(worker_index, ("cancel", state.query_id))

    def _fail(self, state: _Query, task_observation: Dict[str, Any]) -> None:
        error = task_observation["error"]
        task = state.tasks[task_observation["task_id"]]
        # Release the query's other tasks before surfacing the failure.
        if not state.closing:
            self._cancel(state)
        raise DistributedScanError(
            f"Query {state.query_id} task {task_observation['task_id']} "
            f"(fragments {task['fragment_ids']}) failed on worker "
            f"{task['worker_index']} (pid {task_observation['pid']}): "
            f"{error['type']}: {error['message']}\n"
            f"Worker traceback:\n{error['traceback']}"
        )

    def _finish(self, state: _Query) -> QueryResult:
        # Compare decoded schemas: each worker may serialize the same
        # metadata entries in a different order.
        schemas = [
            pa.ipc.read_schema(pa.py_buffer(encoded))
            for encoded in state.schemas.values()
            if encoded is not None
        ]
        for other in schemas[1:]:
            if not other.equals(schemas[0], check_metadata=True):
                raise DistributedScanError(
                    f"Query {state.query_id} tasks returned different output "
                    f"schemas:\n{schemas[0]}\n!=\n{other}"
                )
        schema = schemas[0] if schemas else state.output_schema
        # Validating the output schema is consumption every arm has to do, so
        # the query ends after it.
        completed_at = time.monotonic()
        observation = state.observation
        observation["latency_s"] = completed_at - state.submitted_at
        if observation["cancel_requested_at"] is not None:
            observation["early_close_s"] = (
                completed_at - observation["cancel_requested_at"]
            )
        statuses = [task["status"] for task in state.task_observations]
        observation["tasks_completed"] = statuses.count("completed")
        observation["tasks_cancelled"] = statuses.count("cancelled")
        for task in state.task_observations:
            task.pop("schema", None)
        table = None
        if state.retain and schema is not None:
            table = pa.Table.from_batches(state.batches, schema=schema)
        return QueryResult(observation, state.task_observations, table)

    def run(
        self,
        run: RunConfig,
        count: int,
        phase: str,
        retain: bool = False,
        spool: Optional[IO[bytes]] = None,
    ) -> List[QueryResult]:
        """Run ``count`` queries, keeping up to ``run.concurrent_queries`` in flight.

        Cold queries start in waves of that size, each from a freshly dropped
        page cache: a drop while a query is in flight would run on that query's
        clock and evict the pages it is reading.

        With a ``spool``, each result is pickled to it as its query finishes
        and none is returned, so that finished queries hold no memory.
        """
        cold = run.cache_state == "cold"
        waiting = count
        in_flight: Dict[int, _Query] = {}
        finished: List[QueryResult] = []
        deadline = time.monotonic() + run.idle_timeout_s

        def finish(state: _Query) -> None:
            result = self._finish(state)
            if spool is None:
                finished.append(result)
            else:
                pickle.dump(result, spool)

        while waiting or in_flight:
            if cold:
                starting = 0 if in_flight else min(waiting, run.concurrent_queries)
            else:
                starting = min(waiting, run.concurrent_queries - len(in_flight))
            # Recorded on the first query of a wave.
            cache_drop_s = self._drop_page_cache() if cold and starting else None
            for _ in range(starting):
                waiting -= 1
                state = self._start(run, phase, retain, cache_drop_s)
                cache_drop_s = None
                if not state.pending:
                    finish(state)
                else:
                    in_flight[state.query_id] = state
                    # Workers are idle only once they have work; the time the
                    # coordinator spent planning is not theirs.
                    deadline = time.monotonic() + run.idle_timeout_s
            if not in_flight:
                continue
            message = self.pool.receive(deadline, f"running {phase} queries")
            deadline = time.monotonic() + run.idle_timeout_s
            kind = message[0]
            if kind == "batch":
                _, query_id, _, payload = message
                self._consume_batch(in_flight[query_id], payload)
            elif kind == "task_end":
                _, query_id, task_id, task_observation = message
                state = in_flight[query_id]
                state.pending.discard(task_id)
                state.schemas[task_id] = task_observation.get("schema")
                task_observation["dispatched_at"] = state.tasks[task_id][
                    "dispatched_at"
                ]
                task_observation["completed_at_coordinator"] = time.monotonic()
                state.task_observations.append(task_observation)
                if task_observation["status"] == "failed":
                    self._fail(state, task_observation)
                if not state.pending:
                    del in_flight[query_id]
                    finish(state)
            else:
                raise DistributedScanError(
                    f"Unexpected worker message {kind!r} while running queries"
                )
        return finished


def percentile(values: Sequence[float], fraction: float) -> Optional[float]:
    """Nearest-rank percentile: the smallest value covering ``fraction``."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[rank - 1]


def _distribution(values: Iterable[Optional[float]]) -> Dict[str, Optional[float]]:
    present = [value for value in values if value is not None]
    return {
        "count": len(present),
        "p50": percentile(present, 0.50),
        "p95": percentile(present, 0.95),
        "max": max(present) if present else None,
        "mean": sum(present) / len(present) if present else None,
    }


def _ratio_to_mean(values: Sequence[float]) -> Optional[float]:
    if not values:
        return None
    mean = sum(values) / len(values)
    return max(values) / mean if mean > 0 else None


def summarize(
    queries: List[Dict[str, Any]], tasks: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """Distributions over measured queries; skew is computed per query."""
    by_query = {q["query_id"]: [] for q in queries}
    for task in tasks:
        by_query[task["query_id"]].append(task)
    exec_skew = []
    rows_skew = []
    for query_tasks in by_query.values():
        exec_skew.append(_ratio_to_mean([task["exec_s"] for task in query_tasks]))
        rows_skew.append(_ratio_to_mean([task["rows"] for task in query_tasks]))

    # The stage a task must reach before a field can have a value. A task that
    # never reached it did no such work and contributes zero.
    stage_of = {
        "open_io": "init_s",
        "plan_io": "init_s",
        "scan_io": "init_s",
        "scan_stats": "init_s",
    }

    def task_total(name: str, nested: Optional[str] = None) -> Dict[str, Any]:
        """Per-query sums; a query is unavailable, not undercounted, when a
        task did the work but its value was not observed."""
        totals = []
        unavailable = 0
        for query_tasks in by_query.values():
            total: Optional[float] = 0
            for task in query_tasks:
                value = (task[nested] or {}).get(name) if nested else task.get(name)
                if value is not None:
                    total += value
                elif task.get(stage_of.get(nested, name)) is not None:
                    total = None
                    break
            if total is None:
                unavailable += 1
            else:
                totals.append(total)
        return {**_distribution(totals), "unavailable_queries": unavailable}

    return {
        "latency_s": _distribution(q["latency_s"] for q in queries),
        "first_batch_s": _distribution(q["first_batch_s"] for q in queries),
        "planning_s": _distribution(q["planning_s"] for q in queries),
        "payload_bytes": _distribution(q["payload_bytes"] for q in queries),
        "candidate_fragments": _distribution(q["candidate_fragments"] for q in queries),
        "state_bytes": _distribution(q["state_bytes"] for q in queries),
        "open_s": _distribution(q["open_s"] for q in queries),
        "split_s": _distribution(q["split_s"] for q in queries),
        "state_s": _distribution(q["state_s"] for q in queries),
        "pickle_s": _distribution(q["pickle_s"] for q in queries),
        "task_init_s": _distribution(t["init_s"] for t in tasks),
        "task_first_batch_s": _distribution(t["first_batch_s"] for t in tasks),
        "worker_opens": task_total("opened"),
        "rows": _distribution(q["rows"] for q in queries),
        "wire_bytes": _distribution(q["wire_bytes"] for q in queries),
        "early_close_s": _distribution(q.get("early_close_s") for q in queries),
        "task_exec_skew": _distribution(exec_skew),
        "task_rows_skew": _distribution(rows_skew),
        "worker_open_s": task_total("open_s"),
        "worker_reader_open_s": task_total("reader_open_s"),
        "worker_serialize_s": task_total("serialize_s"),
        "store_open_read_iops": task_total("read_iops", "open_io"),
        "store_open_read_bytes": task_total("read_bytes", "open_io"),
        "store_plan_read_iops": task_total("read_iops", "plan_io"),
        "store_plan_read_bytes": task_total("read_bytes", "plan_io"),
        "store_scan_read_iops": task_total("read_iops", "scan_io"),
        "store_scan_read_bytes": task_total("read_bytes", "scan_io"),
        "scan_iops": task_total("iops", "scan_stats"),
        "scan_requests": task_total("requests", "scan_stats"),
        "scan_bytes_read": task_total("bytes_read", "scan_stats"),
        "indices_loaded": task_total("indices_loaded", "scan_stats"),
        "parts_loaded": task_total("parts_loaded", "scan_stats"),
        "scalar_index_evaluations": task_total(
            "scalar_index_evaluations", "scan_stats"
        ),
    }


def _verify(
    coordinator: Coordinator,
    fixture: FixtureInfo,
    query: QuerySpec,
    run: RunConfig,
) -> QueryResult:
    """Compare one unmeasured query with the native scan.

    Returns its observations without the result table: both complete results
    are local to this function, so they are released before measurement
    instead of inflating the coordinator's memory.
    """
    verify_run = RunConfig(
        arm=run.arm,
        target_rows=run.target_rows,
        cache_state=run.cache_state,
        idle_timeout_s=run.idle_timeout_s,
    )
    (result,) = coordinator.run(verify_run, 1, "verify", retain=True)
    expected = native_scan(fixture, query)
    assert_same_multiset(result.table, expected)
    return QueryResult(result.observation, result.tasks, table=None)


def _sum_io(records: Iterable[Optional[Dict[str, int]]]) -> Dict[str, int]:
    total: Dict[str, int] = {}
    for record in records:
        for name, value in (record or {}).items():
            total[name] = total.get(name, 0) + value
    return total


def run_case(
    pool: WorkerPool,
    fixture: FixtureInfo,
    query: QuerySpec,
    run: RunConfig,
) -> Dict[str, Any]:
    """Verify (optionally), warm up and measure one case; raw JSON-ready record."""
    coordinator = Coordinator(pool, fixture, query)
    verified = [_verify(coordinator, fixture, query, run)] if run.verify else []
    warmup = coordinator.run(run, run.warmup_queries, "warmup")
    # Return memory freed by verification and warmup to the operating system,
    # so the coordinator's measured RSS starts from its working set.
    pa.default_memory_pool().release_unused()

    worker_start = pool.resources(reset=True)
    coordinator_peak_reset = resources.reset_peak_rss()
    coordinator_start = resources.snapshot(coordinator_peak_reset)
    # Measured observations wait on disk until the phase has been measured.
    # Held in memory they would grow the coordinator's resident memory with
    # every query, by an amount that follows the number of tasks an arm reports.
    with tempfile.TemporaryFile() as spool:
        phase_started = time.monotonic()
        coordinator.run(run, run.queries, "measured", spool=spool)
        phase_s = time.monotonic() - phase_started
        coordinator_end = resources.snapshot(coordinator_peak_reset)
        worker_end = pool.resources(reset=False)
        spool.seek(0)
        measured = [pickle.load(spool) for _ in range(run.queries)]

    leaked = [report["active_tasks"] for report in worker_end]
    if any(leaked):
        raise DistributedScanError(
            f"Workers still report active tasks {leaked} after every query finished"
        )
    queries = [r.observation for r in verified + warmup + measured]
    tasks = [task for r in verified + warmup + measured for task in r.tasks]
    measured_queries = [r.observation for r in measured]
    measured_tasks = [task for r in measured for task in r.tasks]
    summary = summarize(measured_queries, measured_tasks)
    spec = fixture.spec
    # Every object-store request of the measured phase, including requests of
    # concurrent tasks that share a session and cannot be attributed to one
    # task or query.
    summary["store_io"] = {
        "scope": "case",
        "measured_queries": len(measured_queries),
        "coordinator": _sum_io(q["open_io"] for q in measured_queries),
        # None when a partial scan ran: it exposes no storage counters.
        "workers": None
        if any(report["store_io"] is None for report in worker_end)
        else _sum_io(report["store_io"] for report in worker_end),
    }
    return {
        "fixture": {
            **asdict(fixture),
            # The layout default, when the specification leaves the count open.
            "spec": {**asdict(spec), "fragments": spec.fragment_count},
            "revision": FIXTURE_REVISION,
        },
        "query": {**asdict(query), "filter": query.filter, "columns": query.columns},
        "pool": asdict(pool.config),
        "run": asdict(run),
        "worker_startup_s": pool.startup_s,
        "workers": pool.worker_info,
        "verification": (
            {"rows": verified[0].observation["rows"], "matched": True}
            if verified
            else None
        ),
        "measured_phase_s": phase_s,
        "resources": {
            "coordinator": resources.phase_delta(coordinator_start, coordinator_end),
            "workers": [
                {**resources.phase_delta(start, end), "store_io": end["store_io"]}
                for start, end in zip(worker_start, worker_end)
            ],
        },
        "summary": summary,
        "queries": queries,
        "tasks": tasks,
    }
