# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Pull one Arrow batch per Ray call to bound work ahead of the consumer."""

import pickle
import time

import lance

from ci_benchmarks.distributed_scan import resources
from ci_benchmarks.distributed_scan.environment import lance_settings
from ci_benchmarks.distributed_scan.worker import io_record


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
            "settings": lance_settings(),
        }

    def begin_measurement(self):
        if self.dataset is not None:
            self.dataset.io_stats_incremental()
        self.peak_reset = resources.reset_peak_rss()
        return resources.snapshot(self.peak_reset)

    def usage(self):
        io = (
            io_record(self.dataset.io_stats_incremental())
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
            uri, version, ids, columns, predicate, mask, batch_size = pickle.loads(
                payload
            )
            dataset = lance.dataset(uri, version=version, session=self.session)
            self.dataset = dataset
            stats = []
            reader = dataset.scanner(
                fragments=[dataset.get_fragment(fid) for fid in ids],
                columns=columns,
                filter=predicate,
                row_addr_allowlist=mask,
                batch_size=batch_size,
                scan_stats_callback=stats.append,
            ).to_reader()
            self.readers[query_id] = (reader, stats, 0.0)

        reader, stats, active = self.readers[query_id]
        try:
            batch = reader.read_next_batch()
        except StopIteration:
            schema = reader.schema
            self.close(query_id)
            if len(stats) != 1:
                raise RuntimeError(f"Expected scan statistics, received {len(stats)}")
            return None, {
                "schema": schema,
                "active_s": active + time.perf_counter() - started,
                "index_searches": stats[0].all_counts.get(
                    "scalar_index_evaluations", 0
                ),
                "scan_bytes": stats[0].bytes_read,
            }
        self.readers[query_id] = (reader, stats, active + time.perf_counter() - started)
        return batch, None
