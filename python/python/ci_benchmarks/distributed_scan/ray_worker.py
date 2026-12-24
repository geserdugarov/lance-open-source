# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Read one assignment per query, one Arrow batch per call.

The driver asks for the next batch only after it consumed the previous one,
which bounds the work an actor does ahead of the consumer. The class has no
Ray dependency, so the probes run it in their own process.
"""

import pickle
import time
from collections import Counter

import lance

from ci_benchmarks.distributed_scan import resources
from ci_benchmarks.distributed_scan.environment import import_paths, lance_settings
from ci_benchmarks.distributed_scan.planning import WorkerSession
from ci_benchmarks.distributed_scan.resources import io_record


class ScanActor:
    def reset(self):
        """Start from a new session without pinned handles."""
        if getattr(self, "readers", {}):
            raise RuntimeError("Cannot reset an actor with open readers")
        self.readers = {}
        self.session = WorkerSession()
        self.io = Counter()
        return {
            "pid": self.begin_measurement()["pid"],
            "lance_version": lance.__version__,
            "imports": import_paths(),
            "settings": lance_settings(),
        }

    def begin_measurement(self):
        # Set by a partial scan, which exposes no storage counters.
        self.uncounted = False
        self._drain()
        self.io.clear()
        self.peak_reset = resources.reset_peak_rss()
        return resources.snapshot(self.peak_reset)

    def usage(self):
        self._drain()
        io = None if self.uncounted else {"read_iops": 0, "read_bytes": 0, **self.io}
        return {**resources.snapshot(self.peak_reset), "storage_io": io}

    def _count(self, source):
        """Add the storage requests since the last call, or None without counters."""
        if source is None:
            self.uncounted = True
            return None
        io = io_record(source.io_stats_incremental())
        self.io.update(io)
        return io

    def _drain(self):
        """Count the I/O of open readers, which no finished task reported yet."""
        for state in getattr(self, "readers", {}).values():
            self._count(state["source"])

    def close(self, query_id):
        state = self.readers.pop(query_id, None)
        if state is not None:
            state["reader"].close()
            self._count(state["source"])

    def pull(self, query_id, payload, name):
        """The next batch of the query's assignment, or its observation at the end.

        A payload starts a new assignment. `None` continues the current one.
        """
        started = time.perf_counter()
        if payload is not None:
            task = pickle.loads(payload)
            stats = []
            scan = self.session.open_reader(name, task, stats.append)
            self.io.update(scan.open_io or {})
            plan_io = self._count(scan.source)
            self.readers[query_id] = {
                "reader": scan.reader,
                "source": scan.source,
                "stats": stats,
                "active_s": 0.0,
                "rows": 0,
                "first_batch_s": None,
                "init_s": time.perf_counter() - started,
                "opened": scan.opened,
                "open_io": scan.open_io,
                "plan_io": plan_io,
            }

        state = self.readers[query_id]
        reader = state["reader"]
        try:
            batch = reader.read_next_batch()
        except StopIteration:
            schema = reader.schema
            reader.close()
            del self.readers[query_id]
            scan_io = self._count(state["source"])
            if len(state["stats"]) != 1:
                raise RuntimeError(
                    f"Expected scan statistics, received {len(state['stats'])}"
                )
            observation = state["stats"][0]
            return None, {
                "schema": schema,
                "active_s": state["active_s"] + time.perf_counter() - started,
                "init_s": state["init_s"],
                "first_batch_s": state["first_batch_s"],
                "opened": state["opened"],
                "rows": state["rows"],
                "index_searches": observation.all_counts.get(
                    "scalar_index_evaluations", 0
                ),
                "scan_bytes": observation.bytes_read,
                "rows_scanned": observation.all_counts.get("rows_scanned", 0),
                # Exact for an assignment only while it is the actor's single
                # open reader. Concurrent readers share the store's counters.
                "open_io": state["open_io"],
                "plan_io": state["plan_io"],
                "scan_io": scan_io,
            }
        elapsed = time.perf_counter() - started
        if state["first_batch_s"] is None:
            # The first call also opened the reader.
            state["first_batch_s"] = elapsed
        state["active_s"] += elapsed
        state["rows"] += batch.num_rows
        return batch, None
