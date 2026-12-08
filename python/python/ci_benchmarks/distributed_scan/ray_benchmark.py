# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Single-host Ray campaign for https://github.com/lance-format/lance/issues/11499."""

from __future__ import annotations

import argparse
import gc
import gzip
import json
import os
import random
import shutil
import tempfile
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict, replace
from datetime import datetime, timezone
from itertools import product
from pathlib import Path

import lance
import pyarrow as pa

from ci_benchmarks.distributed_scan import resources
from ci_benchmarks.distributed_scan.config import FixtureSpec, QuerySpec
from ci_benchmarks.distributed_scan.environment import (
    build_identity,
    hardware,
    lance_settings,
)
from ci_benchmarks.distributed_scan.fixtures import (
    DATA_FINGERPRINT_KEY,
    FIXTURE_REVISION,
    INDEX_FINGERPRINT_KEY,
    get_fixture,
)
from ci_benchmarks.distributed_scan.harness import assert_same_multiset
from ci_benchmarks.distributed_scan.planning import ARMS, plan_tasks
from ci_benchmarks.distributed_scan.ray_worker import ScanActor
from ci_benchmarks.distributed_scan.worker import io_record


def run_query(
    actors,
    session,
    fixture,
    columns,
    predicate,
    batch_size,
    target_rows,
    arm,
    query_id,
    *,
    verify=False,
    early_close=False,
):
    import ray

    started = time.perf_counter()
    dataset = lance.dataset(fixture.uri, version=fixture.version, session=session)
    payloads, counters = plan_tasks(
        dataset, arm, columns, predicate, batch_size, target_rows
    )
    plan_s = time.perf_counter() - started
    queues = [deque(payloads[i :: len(actors)]) for i in range(len(actors))]
    pending = {}
    batches = []
    schema = None
    task_times = []
    searches = scan_bytes = rows = arrow_bytes = 0
    first_batch_s = close_s = None

    def submit(actor_id, payload):
        ref = actors[actor_id].pull.remote(query_id, payload)
        pending[ref] = actor_id

    exhausted = False
    try:
        for i, queue in enumerate(queues):
            if queue:
                submit(i, queue.popleft())
        while pending:
            ready, _ = ray.wait(list(pending), num_returns=1)
            ref = ready[0]
            i = pending.pop(ref)
            batch, end = ray.get(ref)
            if batch is not None:
                rows += batch.num_rows
                arrow_bytes += batch.nbytes
                if first_batch_s is None:
                    first_batch_s = time.perf_counter() - started
                if verify:
                    batches.append(batch)
                if early_close:
                    close_s = time.perf_counter()
                    break
                submit(i, None)
            else:
                if schema is not None and not end["schema"].equals(
                    schema, check_metadata=True
                ):
                    raise AssertionError("Tasks returned different schemas")
                schema = end["schema"]
                task_times.append(end["active_s"])
                searches += end["index_searches"]
                scan_bytes += end["scan_bytes"]
                if queues[i]:
                    submit(i, queues[i].popleft())
        else:
            exhausted = True
    finally:
        if not exhausted:
            # At most one pull per actor and query can already be in flight.
            # Close only after that pull, including on an actor whose first
            # batch prompted the early close.
            try:
                ray.get(list(pending))
            finally:
                ray.get([actor.close.remote(query_id) for actor in actors])
    finished = time.perf_counter()
    result = {
        **counters,
        "latency_s": finished - started,
        "first_batch_s": first_batch_s,
        "planning_s": plan_s,
        "close_s": None if close_s is None else finished - close_s,
        "tasks": len(payloads),
        "task_active_s": task_times,
        "payload_bytes": sum(map(len, payloads)),
        "worker_index_searches": searches,
        "worker_scan_bytes": scan_bytes,
        "rows": rows,
        "arrow_bytes": arrow_bytes,
    }
    output = None
    if verify:
        if schema is None:
            schema = dataset.scanner(columns=columns).projected_schema
        output = pa.Table.from_batches(batches, schema)
    return result, output


def measure(actors, fixture, columns, predicate, args, arm, concurrent, reference):
    import ray

    ray.get([actor.reset.remote() for actor in actors])
    session = lance.Session()
    dataset = lance.dataset(fixture.uri, version=fixture.version, session=session)

    def query(query_id, **kwargs):
        return run_query(
            actors,
            session,
            fixture,
            columns,
            predicate,
            args.batch_size,
            args.target_rows,
            arm,
            query_id,
            **kwargs,
        )

    _, output = query(0, verify=True)
    assert_same_multiset(output, reference)
    del output
    waves = []
    with ThreadPoolExecutor(max_workers=concurrent) as pool:

        def wave():
            start = threading.Barrier(concurrent)

            def simultaneous(slot):
                start.wait()
                return query(slot)

            futures = [pool.submit(simultaneous, slot) for slot in range(concurrent)]
            queries = [future.result()[0] for future in futures]
            if any(q["rows"] != reference.num_rows for q in queries):
                raise AssertionError("Timed query row count differs from reference")
            return queries

        wave()  # Warm the same number of simultaneous queries as the timed waves.
        gc.collect()
        ray.get([actor.begin_measurement.remote() for actor in actors])
        dataset.io_stats_incremental()
        for _ in range(args.queries // concurrent):
            peak_reset = resources.reset_peak_rss()
            before = resources.snapshot(peak_reset)
            queries = wave()
            driver = resources.phase_delta(before, resources.snapshot(peak_reset))
            waves.append(
                {
                    "queries": queries,
                    "driver_cpu_s": driver["cpu_user_s"] + driver["cpu_system_s"],
                    "driver_peak_rss_bytes": driver["peak_rss_bytes"],
                    "driver_peak_rss_scope": driver["peak_rss_scope"],
                }
            )
    actor_usage = ray.get([actor.usage.remote() for actor in actors])
    return {
        "arm": arm,
        "concurrent": concurrent,
        "verified_rows": reference.num_rows,
        "actor_peak_rss_bytes": [item["peak_rss_bytes"] for item in actor_usage],
        "actor_storage_io": [item["storage_io"] for item in actor_usage],
        "driver_storage_io": io_record(dataset.io_stats_incremental()),
        "waves": waves,
    }


def zonemap_fixture(data_dir, destination):
    base = get_fixture(data_dir, FixtureSpec(262144, "tiny", "absent", "none"))
    # The generator validates the original index definitions on every reuse.
    path = Path(destination) / "range.lance"
    shutil.copytree(base.uri, path)
    dataset = lance.dataset(path)
    dataset.create_scalar_index("id", "ZONEMAP")
    return replace(base, uri=str(path), version=dataset.version)


def write_results(path, record):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".partial")
    with gzip.open(tmp, "wt", encoding="utf-8") as stream:
        json.dump(record, stream, separators=(",", ":"), allow_nan=False)
    tmp.replace(path)


def campaign(args):
    # All actors share the driver's installed checkout and interpreter. Ray's
    # uv hook otherwise packages the source tree, including the native library.
    os.environ["RAY_ENABLE_UV_RUN_RUNTIME_ENV"] = "0"
    import ray

    build = build_identity()
    build.pop("lance_package")
    for artifact in build["native_artifacts"]:
        artifact["path"] = Path(artifact["path"]).name
    record = {
        "campaign": args.campaign,
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "build": build,
        "hardware": hardware(),
        "ray_version": ray.__version__,
        "driver_settings": lance_settings(),
        "actors": args.actors,
        "batch_size": args.batch_size,
        "target_rows": args.target_rows,
        "measured_queries_per_case": args.queries,
        "mode_order_seed": 11499,
        "fixture_revision": FIXTURE_REVISION,
        "cases": [],
    }
    ordering = random.Random(record["mode_order_seed"])
    started = time.perf_counter()
    # A local instance makes a filesystem fixture and process metrics comparable.
    ray.init(
        address="local",
        num_cpus=args.actors,
        include_dashboard=False,
        log_to_driver=False,
    )
    with ExitStack() as stack:
        stack.callback(ray.shutdown)
        remote_actor = ray.remote(num_cpus=1)(ScanActor)
        actors = [remote_actor.remote() for _ in range(args.actors)]
        identities = ray.get([a.reset.remote() for a in actors])
        if len({a["pid"] for a in identities} | {os.getpid()}) != args.actors + 1:
            raise RuntimeError("Expected distinct driver and actor processes")
        if any(
            a["settings"] != record["driver_settings"]
            or a["lance_version"] != build["lance_version"]
            for a in identities
        ):
            raise RuntimeError(
                f"Actor environment differs from the driver: {identities}"
            )
        record["actor_processes"] = identities
        record["ray_and_actor_startup_s"] = time.perf_counter() - started
        if args.campaign == "smoke":
            grid = [("tiny", "partial")]
        else:
            grid = product(("tiny", "large"), ("complete", "partial", "absent"))

        def compare(fixture, label, columns, predicate, modes, concurrency):
            ds = lance.dataset(fixture.uri, version=fixture.version)
            reference = ds.to_table(columns=columns, filter=predicate)
            if label == "id-range" and (
                reference.num_rows != 8192
                or list(ds.fragment_ids(filter=predicate)) != [2, 3]
            ):
                raise AssertionError(
                    "Expected 8,192 rows in ZoneMap candidates 2 and 3"
                )
            if "early_close_s" not in record:
                early, _ = run_query(
                    actors,
                    lance.Session(),
                    fixture,
                    columns,
                    None,
                    args.batch_size,
                    args.target_rows,
                    "baseline",
                    -1,
                    early_close=True,
                )
                if early["close_s"] is None:
                    raise AssertionError("Early-close check produced no batch")
                record["early_close_s"] = early["close_s"]
            for concurrent in concurrency:
                order = list(modes)
                ordering.shuffle(order)
                for arm in order:
                    case = measure(
                        actors,
                        fixture,
                        columns,
                        predicate,
                        args,
                        arm,
                        concurrent,
                        reference,
                    )
                    case.update(
                        fixture=asdict(fixture.spec),
                        snapshot=fixture.version,
                        live_fragments=len(fixture.fragment_ids),
                        scan=label,
                        columns=columns,
                        predicate=predicate,
                        live_rows=fixture.live_rows,
                        indexed_key_fragments=len(fixture.indexed_fragment_ids),
                        data_sha256=ds.config()[DATA_FINGERPRINT_KEY],
                        key_index_sha256=ds.config()[INDEX_FINGERPRINT_KEY],
                    )
                    record["cases"].append(case)
                    print(
                        fixture.spec.layout,
                        fixture.spec.index_coverage,
                        label,
                        arm,
                        f"concurrency={concurrent}",
                        f"rows={reference.num_rows}",
                        flush=True,
                    )
                write_results(args.output, record)

        for layout, coverage in grid:
            fixture = get_fixture(
                args.data_dir, FixtureSpec(args.rows, layout, coverage, "sparse")
            )
            for scan in ("selective", "broad"):
                query = QuerySpec(scan, "variable_width", args.batch_size)
                compare(fixture, scan, query.columns, query.filter, ARMS, [1, 2])

        with tempfile.TemporaryDirectory(dir=args.data_dir) as temporary:
            fixture = zonemap_fixture(args.data_dir, temporary)
            compare(
                fixture,
                "id-range",
                ["id"],
                "id >= 8192 AND id < 16384",
                ["baseline", "worker-fragment"],
                [1],
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", choices=["smoke", "matrix"], default="smoke")
    parser.add_argument("--data-dir", type=Path, default=Path.home() / "dscan-fixtures")
    parser.add_argument("--output", type=Path, default=Path("ray-results.json.gz"))
    parser.add_argument("--rows", type=int, default=262144)
    parser.add_argument("--target-rows", type=int, default=32768)
    parser.add_argument("--batch-size", type=int, default=8192)
    parser.add_argument("--actors", type=int, default=2)
    parser.add_argument("--queries", type=int, help="even number of timed queries/case")
    args = parser.parse_args()
    if args.queries is None:
        args.queries = 2 if args.campaign == "smoke" else 20
    if args.queries < 2 or args.queries % 2:
        parser.error("--queries must be a positive multiple of two (query concurrency)")
    if min(args.target_rows, args.batch_size, args.actors) <= 0 or args.rows < 64:
        parser.error("target rows, batch size and actors must be positive; rows >= 64")
    campaign(args)


if __name__ == "__main__":
    main()
