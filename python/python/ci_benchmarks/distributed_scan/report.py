# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Write one CSV row per Ray benchmark case from the published raw observations."""

import argparse
import csv
import gzip
import json
import statistics
import sys

from ci_benchmarks.distributed_scan.harness import percentile


def summarize_case(case):
    waves = case["waves"]
    queries = [q for wave in waves for q in wave["queries"]]
    count = len(queries)

    def latency(field, rank):
        samples = [q[field] for q in queries if q[field] is not None]
        value = percentile(samples, rank)
        return None if value is None else round(value * 1000, 3)

    def median(field):
        return percentile([q[field] for q in queries], 0.5)

    skew = [
        max(q["task_active_s"]) / statistics.mean(q["task_active_s"])
        for q in queries
        if q["task_active_s"] and sum(q["task_active_s"])
    ]
    return {
        "layout": case["fixture"]["layout"],
        "key_index": case["fixture"]["index_coverage"],
        "scan": case["scan"],
        "concurrent": case["concurrent"],
        "arm": case["arm"],
        "queries": count,
        "rows": case["verified_rows"],
        "tasks": median("tasks"),
        "p50_ms": latency("latency_s", 0.5),
        "p95_ms": latency("latency_s", 0.95),
        "first_p50_ms": latency("first_batch_s", 0.5),
        "first_p95_ms": latency("first_batch_s", 0.95),
        "plan_p50_ms": latency("planning_s", 0.5),
        "driver_cpu_ms_per_query": round(
            sum(w["driver_cpu_s"] for w in waves) * 1000 / count, 3
        ),
        "driver_peak_mib": round(
            max(w["driver_peak_rss_bytes"] for w in waves) / 2**20, 2
        ),
        "actor_peak_mib": round(max(case["actor_peak_rss_bytes"]) / 2**20, 2),
        "payload_bytes": median("payload_bytes"),
        "selection_bytes": median("selection_bytes"),
        "driver_index_searches": median("driver_index_searches"),
        "worker_index_searches": median("worker_index_searches"),
        "task_skew_p50": round(statistics.median(skew), 2) if skew else None,
        "driver_read_bytes_per_query": round(
            case["driver_storage_io"]["read_bytes"] / count
        ),
        "worker_read_bytes_per_query": round(
            sum(s["read_bytes"] for s in case["actor_storage_io"]) / count
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", help="raw .json.gz file from ray_benchmark")
    args = parser.parse_args()
    with gzip.open(args.results, "rt") as file:
        record = json.load(file)
    rows = [summarize_case(case) for case in record["cases"]]
    rows.sort(
        key=lambda r: (
            r["layout"],
            r["key_index"],
            r["scan"],
            r["concurrent"],
            r["arm"],
        )
    )
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
