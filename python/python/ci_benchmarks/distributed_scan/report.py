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
from ci_benchmarks.distributed_scan.planning import strategy


def summarize_case(case):
    waves = case["waves"]
    queries = [q for wave in waves for q in wave["queries"]]
    count = len(queries)

    def latency(field, rank):
        if field.startswith("task_"):
            samples = [
                sample for q in queries for sample in q[field] if sample is not None
            ]
        else:
            samples = [q[field] for q in queries if q[field] is not None]
        value = percentile(samples, rank)
        return None if value is None else value * 1000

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
        "driver_cpu_ms_per_query": sum(w["driver_cpu_s"] for w in waves) * 1000 / count,
        "actor_cpu_ms_per_query": sum(sum(w["actor_cpu_s"]) for w in waves)
        * 1000
        / count,
        "driver_peak_mib": max(w["driver_peak_rss_bytes"] for w in waves) / 2**20,
        "actor_peak_mib": max(case["actor_peak_rss_bytes"]) / 2**20,
        "payload_bytes": median("payload_bytes"),
        "state_bytes": median("state_bytes"),
        # Concurrent queries can share the first open of a pinned handle.
        "worker_opens": sum(q["worker_opens"] for q in queries) / count,
        "worker_scan_bytes": median("worker_scan_bytes"),
        "worker_index_searches": median("worker_index_searches"),
        "task_skew_p50": round(statistics.median(skew), 2) if skew else None,
    }
    # Partial scans expose no storage counters, which leaves these blank.
    actor_io = case["actor_storage_io"]
    for counter in ("read_bytes", "read_iops"):
        result[f"driver_{counter}_per_query"] = (
            case["driver_storage_io"][counter] / count
        )
        result[f"worker_{counter}_per_query"] = (
            None if None in actor_io else sum(s[counter] for s in actor_io) / count
        )
    for field in ("open", "split", "state", "pickle", "task_init", "task_first_batch"):
        for rank in (50, 95):
            result[f"{field}_p{rank}_ms"] = latency(f"{field}_s", rank / 100)
    for cache, stages in case["accounting"].items():
        for stage, counters in stages.items():
            for counter in ("read_iops", "read_bytes"):
                result[f"{cache}_{stage}_{counter}"] = (
                    None if counters is None else counters[counter]
                )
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
        worker_rows_scanned=median("worker_rows_scanned"),
        driver_rss_start_p50_mib=round(statistics.median(starts) / 2**20, 3)
        if starts
        else None,
        driver_peak_growth_mib=round(max(growth) / 2**20, 3)
        if len(growth) == len(waves)
        else None,
        driver_cpu_cores=round(sum(w["driver_cpu_s"] for w in waves) / elapsed, 3),
        actor_cpu_cores=round(sum(sum(w["actor_cpu_s"]) for w in waves) / elapsed, 3),
    )
    return result


WORKLOAD = ("layout", "key_index", "scan", "concurrent", "cache_state")
PAIRED_METRICS = (
    "p50_ms",
    "p95_ms",
    "first_p50_ms",
    "first_p95_ms",
    "driver_cpu_ms_per_query",
    "actor_cpu_ms_per_query",
    "driver_peak_mib",
    "actor_peak_mib",
    "plan_p50_ms",
    "open_p50_ms",
    "split_p50_ms",
    "state_p50_ms",
    "pickle_p50_ms",
    "task_init_p50_ms",
    "task_init_p95_ms",
    "task_first_batch_p50_ms",
    "task_first_batch_p95_ms",
    "payload_bytes",
    "tasks",
    "worker_opens",
    "worker_index_searches",
    "worker_rows_scanned",
    "driver_read_iops_per_query",
    "driver_read_bytes_per_query",
    "worker_read_iops_per_query",
    "worker_read_bytes_per_query",
    *(
        f"{cache}_{stage}_read_{unit}"
        for cache in ("fresh", "warm")
        for stage in ("open", "plan", "scan")
        for unit in ("iops", "bytes")
    ),
)


def paired_rows(rows):
    """Match baseline and strategy-specific references within each repetition."""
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
        for arm, row in arms.items():
            if arm == "baseline":
                continue
            references = {"baseline"}
            if arm != "baseline-repeat":
                references.update(strategy(arm).references)
            for reference in references.intersection(arms):
                for metric in PAIRED_METRICS:
                    # An empty result has no first batch. Zero denominators also
                    # leave the ratio undefined, even for zero over zero.
                    denominator = arms[reference][metric]
                    value = row[metric]
                    ratio = (
                        value / denominator
                        if value is not None and denominator
                        else None
                    )
                    ratios[key, arm, reference][metric].append(ratio)
    repeats = len({r["repetition"] for r in rows})
    for (key, arm, reference), metrics in sorted(ratios.items()):
        summary = {
            **dict(zip(WORKLOAD, key, strict=True)),
            "arm": arm,
            "reference": reference,
            "repetitions": repeats,
        }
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
    fixtures = {}
    for path in args.results:
        with gzip.open(path, "rt") as file:
            record = json.load(file)
        if not record.get("complete", True):
            parser.error(f"incomplete run: {path}")
        if not record["cases"]:
            parser.error(f"no cases: {path}")
        tag = tuple(
            record[key]
            for key in (
                "series",
                "build",
                "repetitions",
                "campaign",
                "arms",
                "actors",
                "batch_size",
                "target_rows",
                "measured_queries_per_case",
                "driver_settings",
                "ray_version",
                "fixture_revision",
            )
        )
        if identity is not None and identity != tag:
            parser.error("input files must come from the same series and build")
        identity = tag
        repeat = record["repetition"]
        if repeat in repetitions:
            parser.error(f"duplicate repetition {repeat}")
        repetitions.add(repeat)
        for case in record["cases"]:
            key = (case["fixture"]["layout"], case["fixture"]["index_coverage"])
            signature = tuple(
                case[field]
                for field in (
                    "fixture",
                    "snapshot",
                    "data_sha256",
                    "index_files_sha256",
                )
            )
            if fixtures.setdefault(key, signature) != signature:
                parser.error(f"fixture changed for {key} in {path}")
            row = summarize_case(case)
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
