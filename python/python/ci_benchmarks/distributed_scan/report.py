# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Write one CSV row per Ray benchmark case from the published raw observations."""

import argparse
import csv
import gzip
import json
import statistics
import sys
from collections import defaultdict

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
        return percentile([q[field] for q in queries if q[field] is not None], 0.5)

    skew = [
        max(q["task_active_s"]) / statistics.mean(q["task_active_s"])
        for q in queries
        if q["task_active_s"] and sum(q["task_active_s"])
    ]
    result = {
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
    if "cache_state" in case:
        # A lifetime HWM, or a platform without a starting RSS, cannot measure growth.
        growth = [
            wave["driver_peak_rss_bytes"] - wave["driver_rss_bytes_start"]
            for wave in waves
            if wave["driver_peak_rss_scope"] == "phase"
            and wave["driver_rss_bytes_start"] is not None
        ]
        elapsed = sum(w["elapsed_s"] for w in waves)
        starts = [
            w["driver_rss_bytes_start"]
            for w in waves
            if w["driver_rss_bytes_start"] is not None
        ]
        result.update(
            cache_state=case["cache_state"],
            candidate_fragments=median("candidate_fragments"),
            residual_fragments=median("residual_fragments"),
            worker_rows_scanned=median("worker_rows_scanned"),
            driver_rss_start_p50_mib=round(statistics.median(starts) / 2**20, 3)
            if starts
            else None,
            driver_peak_growth_mib=round(max(growth) / 2**20, 3)
            if len(growth) == len(waves)
            else None,
            driver_cpu_cores=round(sum(w["driver_cpu_s"] for w in waves) / elapsed, 3),
            actor_cpu_cores=round(
                sum(sum(w["actor_cpu_s"]) for w in waves) / elapsed, 3
            ),
        )
    return result


WORKLOAD = ("layout", "key_index", "scan", "concurrent", "cache_state")
PAIRED_METRICS = (
    "p95_ms",
    "first_p50_ms",
    "driver_cpu_ms_per_query",
    "driver_peak_mib",
)


def paired_rows(rows):
    """Compare each arm to its own workload's baseline within each repetition."""
    groups = defaultdict(dict)
    for row in rows:
        key = tuple(row[k] for k in WORKLOAD)
        group = groups[(row["repetition"], key)]
        if row["arm"] in group:
            raise ValueError(f"duplicate {row['arm']} result for {key}")
        group[row["arm"]] = row
    ratios = defaultdict(lambda: defaultdict(list))
    for (_, key), arms in groups.items():
        if "baseline" not in arms or "baseline-repeat" not in arms:
            raise ValueError(f"missing paired baseline control for {key}")
        baseline = arms["baseline"]
        for arm, row in arms.items():
            if arm == "baseline":
                continue
            for metric in PAIRED_METRICS:
                # Empty results have no first batch. Keep such comparisons missing.
                value = (
                    row[metric] / baseline[metric]
                    if row[metric] is not None and baseline[metric]
                    else None
                )
                ratios[(key, arm)][metric].append(value)
    repeats = len({r["repetition"] for r in rows})
    for (key, arm), metrics in sorted(ratios.items()):
        summary = {**dict(zip(WORKLOAD, key)), "arm": arm, "repetitions": repeats}
        for metric, samples in metrics.items():
            if len(samples) != repeats:
                raise ValueError(f"incomplete repetitions for {key} {arm}")
            present = all(s is not None for s in samples)
            for name, statistic in (
                ("min", min),
                ("median", statistics.median),
                ("max", max),
            ):
                summary[f"{metric}_ratio_{name}"] = (
                    round(statistic(samples), 4) if present else None
                )
        yield summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "results", nargs="+", help="raw .json.gz files from one campaign"
    )
    parser.add_argument(
        "--paired",
        action="store_true",
        help="spread of matched ratios across independent runs",
    )
    args = parser.parse_args(argv)
    rows = []
    repetitions = set()
    identity = None
    for path in args.results:
        with gzip.open(path, "rt") as file:
            record = json.load(file)
        if not record.get("complete", True):
            parser.error(f"incomplete run: {path}")
        tag = (record.get("series"), record["build"], record.get("repetitions"))
        if identity is not None and (identity != tag or "series" not in record):
            parser.error("input files must come from the same series and build")
        identity = tag
        repeat = record.get("repetition")
        if repeat in repetitions:
            parser.error(f"duplicate repetition {repeat}")
        repetitions.add(repeat)
        for case in record["cases"]:
            row = summarize_case(case)
            if repeat is not None:
                row["repetition"] = repeat
            rows.append(row)
    if args.paired:
        if len(repetitions) < 2 or repetitions != set(
            range(1, (record.get("repetitions") or 0) + 1)
        ):
            parser.error(
                "paired reporting needs all repetitions of a repeated campaign"
            )
        rows = list(paired_rows(rows))
    else:
        rows.sort(
            key=lambda r: tuple(r.get(k, "") for k in (*WORKLOAD, "arm", "repetition"))
        )
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
