# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Pull one Arrow batch per Ray call to bound work ahead of the consumer."""

import pickle
import time

import lance

from ci_benchmarks.distributed_scan import resources
from ci_benchmarks.distributed_scan.environment import import_paths, lance_settings
from ci_benchmarks.distributed_scan.planning import open_task_reader


class ScanActor:
    def reset(self):
        if getattr(self, "readers", {}):
            raise RuntimeError("Cannot reset an actor with open readers")
        self.readers = {}
        self.session = lance.Session()
        self.dataset = None
        return {
            "pid": self.begin_measurement()["pid"],
            "lance_version": lance.__version__,
            "imports": import_paths(),
            "settings": lance_settings(),
        }

    def begin_measurement(self):
        if self.dataset is not None:
            self.dataset.io_stats_incremental()
        self.peak_reset = resources.reset_peak_rss()
        return resources.snapshot(self.peak_reset)

    def usage(self):
        io = (
            resources.io_record(self.dataset.io_stats_incremental())
            if self.dataset is not None
            else {"read_iops": 0, "read_bytes": 0}
        )
        return {**resources.snapshot(self.peak_reset), "storage_io": io}

    def close(self, query_id):
        state = self.readers.pop(query_id, None)
        if state is not None:
            state[0].close()

    def pull(self, query_id, payload):
        started = time.perf_counter()
        if payload is not None:
            task = pickle.loads(payload)
            dataset = lance.dataset(
                task["uri"], version=task["version"], session=self.session
            )
            self.dataset = dataset
            stats = []
            reader = open_task_reader(dataset, task, stats.append)
            if task["scan_task"] is not None:
                # Scan tasks report no statistics.
                stats = None
            self.readers[query_id] = (reader, stats, 0.0)

        reader, stats, active = self.readers[query_id]
        try:
            batch = reader.read_next_batch()
        except StopIteration:
            schema = reader.schema
            self.close(query_id)
            if stats is None:
                searches = scan_bytes = rows_scanned = None
            elif len(stats) != 1:
                raise RuntimeError(f"Expected scan statistics, received {len(stats)}")
            else:
                searches = stats[0].all_counts.get("scalar_index_evaluations", 0)
                scan_bytes = stats[0].bytes_read
                rows_scanned = stats[0].all_counts.get("rows_scanned", 0)
            return None, {
                "schema": schema,
                "active_s": active + time.perf_counter() - started,
                "index_searches": searches,
                "scan_bytes": scan_bytes,
                "rows_scanned": rows_scanned,
            }
        self.readers[query_id] = (reader, stats, active + time.perf_counter() - started)
        return batch, None
