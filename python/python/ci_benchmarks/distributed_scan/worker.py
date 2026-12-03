# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Worker process of the distributed scan benchmark.

A worker reopens the pinned snapshot for every task, runs the native scanner
over the task's fragments and streams each Arrow batch back as a self-contained
IPC stream through its own result pipe. A message is a pickled tuple framed
by its length (``FRAME_HEADER``), so the coordinator can assemble frames from
whatever bytes have arrived and enforce its deadline while a body is pending.
Every message first takes a credit from a semaphore shared by all workers,
which the coordinator returns when it receives the message, so the transport
holds at most ``transport_capacity`` messages.

Inbound messages (one queue per worker):

* ``("task", payload_bytes)``: a pickled task description.
* ``("cancel", query_id)``: stop the query's tasks and close their readers.
* ``("resources", request_id, reset)``: report CPU and peak RSS, then
  optionally reset the peak.
* ``("stop",)``: cancel remaining work and exit.

Outbound messages (result pipe): ``("ready", ...)``,
``("batch", query_id, task_id, ipc_bytes)``, ``("task_end", query_id,
task_id, observation)``, ``("resources", ...)`` and ``("worker_error", ...)``.
"""

from __future__ import annotations

import os
import pickle
import struct
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Optional

import lance
import pyarrow as pa

from ci_benchmarks.distributed_scan import resources
from ci_benchmarks.distributed_scan.environment import lance_settings

# Length prefix of every message on a result pipe.
FRAME_HEADER = struct.Struct("!Q")
# How often a worker blocked on a full transport rechecks cancellation.
_PUT_POLL_S = 0.05


def batch_to_ipc(batch: pa.RecordBatch) -> bytes:
    """A self-contained IPC stream, so dictionary columns need no shared state."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def _scan_stats(stats) -> Dict[str, Any]:
    return {
        "iops": stats.iops,
        "requests": stats.requests,
        "bytes_read": stats.bytes_read,
        "indices_loaded": stats.indices_loaded,
        "parts_loaded": stats.parts_loaded,
        "index_comparisons": stats.index_comparisons,
        "index_cache_hits": stats.index_cache_hits,
        "index_cache_misses": stats.index_cache_misses,
        "scalar_index_evaluations": stats.all_counts.get("scalar_index_evaluations", 0),
        "all_counts": dict(stats.all_counts),
        "all_times_ns": dict(stats.all_times),
    }


def io_record(stats) -> Dict[str, int]:
    """Object-store read operations and bytes."""
    return {"read_iops": stats.read_iops, "read_bytes": stats.read_bytes}


class _Worker:
    def __init__(self, index: int, local_concurrency: int, inbound, results, credits):
        self.index = index
        self.local_concurrency = local_concurrency
        self.inbound = inbound
        self.results = results
        self.credits = credits
        # A connection is not thread-safe, and task threads share it.
        self.send_lock = threading.Lock()
        self.lock = threading.Lock()
        self.cancelled = set()
        self.active_tasks = 0
        self.stopping = False
        self.sessions: Dict[str, lance.Session] = {}
        # One handle per warm session: its object store is shared by every
        # handle of the session, so draining it reads the session's I/O.
        self.warm_datasets: Dict[str, lance.LanceDataset] = {}
        # Object-store I/O of this worker since the last reset.
        self.store_io: Dict[str, int] = {}
        self.peak_reset = False

    def is_cancelled(self, query_id: int) -> bool:
        with self.lock:
            return self.stopping or query_id in self.cancelled

    def put(self, message, query_id: Optional[int] = None) -> Optional[float]:
        """Send ``message``; the seconds it took, or None if abandoned.

        The time covers both ways a slow consumer holds a sender back: the wait
        for a transport credit and the write to a full result pipe. A put
        abandoned because its query was cancelled releases the worker thread
        even when the coordinator stopped draining the transport.
        """
        started = time.monotonic()
        while not self.credits.acquire(timeout=_PUT_POLL_S):
            if query_id is not None and self.is_cancelled(query_id):
                return None
            if query_id is None and self.stopping:
                return None
        payload = pickle.dumps(message, protocol=pickle.HIGHEST_PROTOCOL)
        frame = memoryview(FRAME_HEADER.pack(len(payload)) + payload)
        with self.send_lock:
            while frame:
                frame = frame[os.write(self.results.fileno(), frame) :]
        return time.monotonic() - started

    def add_store_io(self, io: Dict[str, int]) -> None:
        with self.lock:
            for name, value in io.items():
                self.store_io[name] = self.store_io.get(name, 0) + value

    def drain_warm_sessions(self) -> None:
        """Move I/O not yet attributed to a task into the worker total.

        Called only between phases, when no task is in flight, so everything
        drained belongs to the phase that just ended.
        """
        with self.lock:
            datasets = list(self.warm_datasets.values())
        for dataset in datasets:
            self.add_store_io(io_record(dataset.io_stats_incremental()))

    def session_for(self, task: Dict[str, Any]) -> lance.Session:
        if task["cache_state"] == "cold":
            return lance.Session()
        with self.lock:
            session = self.sessions.get(task["uri"])
            if session is None:
                session = lance.Session()
                self.sessions[task["uri"]] = session
            return session

    def serve(self) -> None:
        self.peak_reset = resources.reset_peak_rss()
        self.put(
            (
                "ready",
                self.index,
                {
                    "pid": os.getpid(),
                    "lance_version": lance.__version__,
                    "env": lance_settings(),
                },
            )
        )
        with ThreadPoolExecutor(
            max_workers=self.local_concurrency,
            thread_name_prefix=f"dscan-worker-{self.index}",
        ) as executor:
            while True:
                message = self.inbound.get()
                kind = message[0]
                if kind == "task":
                    received_at = time.monotonic()
                    with self.lock:
                        self.active_tasks += 1
                    executor.submit(self.run_task, message[1], received_at)
                elif kind == "cancel":
                    # Task threads check the flag between batches.
                    with self.lock:
                        self.cancelled.add(message[1])
                elif kind == "resources":
                    _, request_id, reset = message
                    self.drain_warm_sessions()
                    with self.lock:
                        active = self.active_tasks
                        store_io = dict(self.store_io)
                        if reset:
                            self.store_io = {}
                    report = resources.snapshot(self.peak_reset)
                    report["active_tasks"] = active
                    report["store_io"] = store_io
                    if reset:
                        self.peak_reset = resources.reset_peak_rss()
                    self.put(("resources", self.index, request_id, report))
                elif kind == "stop":
                    with self.lock:
                        self.stopping = True
                    break
                else:
                    raise ValueError(f"Unknown worker message kind {kind!r}")

    def run_task(self, payload: bytes, received_at: float) -> None:
        try:
            message = self._run_task(payload, received_at)
        except BaseException:
            message = ("worker_error", self.index, traceback.format_exc())
        # Decrement before the terminal message is sent: once the coordinator
        # holds every terminal message, no task may still count as active.
        with self.lock:
            self.active_tasks -= 1
        self.put(message)

    def _run_task(self, payload: bytes, received_at: float):
        started_at = time.monotonic()
        task = pickle.loads(payload)
        query_id, task_id = task["query_id"], task["task_id"]
        observation: Dict[str, Any] = {
            "query_id": query_id,
            "task_id": task_id,
            "worker_index": self.index,
            "pid": os.getpid(),
            "fragment_ids": task["fragment_ids"],
            "payload_bytes": len(payload),
            "received_at": received_at,
            "started_at": started_at,
            "payload_decode_s": time.monotonic() - started_at,
            "batches": 0,
            "rows": 0,
            "wire_bytes": 0,
            "arrow_bytes": 0,
            "read_s": 0.0,
            "serialize_s": 0.0,
            "transport_wait_s": 0.0,
            "open_s": None,
            "reader_open_s": None,
            "first_batch_s": None,
            "close_s": None,
            "open_io": None,
            "scan_io": None,
            "scan_stats": None,
            "schema": None,
            "error": None,
        }
        # Object-store I/O counters are shared by every handle of a session, so
        # they are attributable to one task only when no other task can use
        # the same session concurrently. Shared I/O reaches the worker's phase
        # total when the session is drained between phases.
        io_isolated = task["cache_state"] == "cold" or self.local_concurrency == 1
        observation["io_scope"] = "task" if io_isolated else "shared"
        cpu_start = resources.cpu_seconds()
        status = "completed"
        try:
            if self.is_cancelled(query_id):
                status = "cancelled"
            else:
                status = self._scan(task, observation, io_isolated)
        except Exception as error:
            status = "failed"
            observation["error"] = {
                "type": type(error).__name__,
                "message": str(error),
                "traceback": traceback.format_exc(),
            }
        cpu_end = resources.cpu_seconds()
        observation["status"] = status
        observation["finished_at"] = time.monotonic()
        observation["exec_s"] = observation["finished_at"] - started_at
        observation["process_cpu_s_delta"] = (
            cpu_end["user"]
            - cpu_start["user"]
            + cpu_end["system"]
            - cpu_start["system"]
        )
        # Sent even after cancellation: the coordinator waits for one terminal
        # message per task before it ends the query.
        return ("task_end", query_id, task_id, observation)

    def _scan(self, task, observation, io_isolated) -> str:
        query_id, task_id = task["query_id"], task["task_id"]
        open_started = time.monotonic()
        dataset = lance.dataset(
            task["uri"], version=task["version"], session=self.session_for(task)
        )
        if dataset.version != task["version"]:
            raise RuntimeError(
                f"Task {task_id} pinned version {task['version']} of {task['uri']} "
                f"but opened version {dataset.version}"
            )
        fragments = []
        for fragment_id in task["fragment_ids"]:
            fragment = dataset.get_fragment(fragment_id)
            if fragment is None:
                raise ValueError(
                    f"Task {task_id} references fragment {fragment_id}, which "
                    f"is not in version {task['version']} of {task['uri']}"
                )
            fragments.append(fragment)
        observation["open_s"] = time.monotonic() - open_started
        if io_isolated:
            observation["open_io"] = io_record(dataset.io_stats_incremental())
            self.add_store_io(observation["open_io"])
        if task["cache_state"] == "warm":
            with self.lock:
                self.warm_datasets[task["uri"]] = dataset

        reader_started = time.monotonic()
        # Lance reports the statistics once, when the scan reaches its end and
        # before the reader does, so a scan that is closed early has none.
        scan_stats = []
        reader = dataset.scanner(
            columns=task["columns"],
            filter=task["filter"],
            fragments=fragments,
            batch_size=task["batch_size"],
            scan_stats_callback=scan_stats.append,
        ).to_reader()
        observation["reader_open_s"] = time.monotonic() - reader_started

        status = "completed"
        try:
            observation["schema"] = reader.schema.serialize().to_pybytes()
            while True:
                if self.is_cancelled(query_id):
                    status = "cancelled"
                    break
                read_started = time.monotonic()
                try:
                    batch = reader.read_next_batch()
                except StopIteration:
                    observation["read_s"] += time.monotonic() - read_started
                    break
                read_done = time.monotonic()
                observation["read_s"] += read_done - read_started
                if observation["first_batch_s"] is None:
                    observation["first_batch_s"] = read_done - observation["started_at"]
                message = batch_to_ipc(batch)
                observation["serialize_s"] += time.monotonic() - read_done
                waited = self.put(("batch", query_id, task_id, message), query_id)
                if waited is None:
                    status = "cancelled"
                    break
                observation["transport_wait_s"] += waited
                observation["batches"] += 1
                observation["rows"] += batch.num_rows
                observation["wire_bytes"] += len(message)
                observation["arrow_bytes"] += batch.nbytes
        finally:
            close_started = time.monotonic()
            reader.close()
            observation["close_s"] = time.monotonic() - close_started
        if io_isolated:
            observation["scan_io"] = io_record(dataset.io_stats_incremental())
            self.add_store_io(observation["scan_io"])
        if scan_stats:
            observation["scan_stats"] = _scan_stats(scan_stats[0])
        return status


def worker_main(index: int, local_concurrency: int, inbound, results, credits) -> None:
    worker = _Worker(index, local_concurrency, inbound, results, credits)
    try:
        worker.serve()
    except BaseException:
        worker.put(("worker_error", index, traceback.format_exc()))
        raise
