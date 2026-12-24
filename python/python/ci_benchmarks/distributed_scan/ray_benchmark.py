# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Single-host Ray campaign for https://github.com/lance-format/lance/issues/11499."""

from __future__ import annotations

import argparse
import gc
import gzip
import json
import multiprocessing
import os
import random
import threading
import time
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from itertools import product
from pathlib import Path
from typing import List, Optional
from uuid import uuid4

import lance
import pyarrow as pa

from ci_benchmarks.distributed_scan import resources
from ci_benchmarks.distributed_scan.config import BATCH_SIZE_MAX, FixtureSpec, QuerySpec
from ci_benchmarks.distributed_scan.environment import (
    build_identity,
    hardware,
    import_paths,
    lance_settings,
)
from ci_benchmarks.distributed_scan.fixtures import (
    DATA_FINGERPRINT_KEY,
    FIXTURE_REVISION,
    INDEX_FINGERPRINT_KEY,
    fragment_sizes,
    get_fixture,
)
from ci_benchmarks.distributed_scan.harness import assert_same_multiset
from ci_benchmarks.distributed_scan.planning import (
    INDEXED_MAX_FRAGMENTS,
    default_strategies,
    plan,
    require_build_support,
    strategy,
)
from ci_benchmarks.distributed_scan.ray_worker import ScanActor


@dataclass(frozen=True)
class Scan:
    """The read every strategy must answer on one pinned snapshot."""

    uri: str
    version: int
    columns: List[str]
    predicate: Optional[str]
    batch_size: int
    # Physical rows per sized split.
    target_rows: int


def run_query(
    actors,
    session,
    scan,
    name,
    query_id,
    *,
    verify=False,
    account=False,
    io_sources=None,
    early_close=False,
):
    """Open, plan, dispatch and consume one query.

    `verify` also returns the rows. `account` adds the store requests of
    every stage, which are exact only when no other query runs.
    """
    import ray

    started = time.perf_counter()
    dataset = lance.dataset(scan.uri, version=scan.version, session=session)
    opened = time.perf_counter()
    if io_sources is not None:
        # Keep one handle per wave for counters without pre-opening a fresh session.
        io_sources.append(dataset)
    planned = plan(
        dataset, name, scan.columns, scan.predicate, scan.batch_size, scan.target_rows
    )
    metrics = planned.metrics()
    candidates = planned.candidate_fragment_ids
    payloads = planned.payloads
    # Release the unpickled copies of the assignment states before dispatch.
    del planned
    dispatching = time.perf_counter()
    driver_io = resources.io_record(dataset.io_stats_incremental()) if account else None
    queues = [deque(payloads[i :: len(actors)]) for i in range(len(actors))]
    pending = {}
    batches = []
    schema = None
    ends = []
    rows = arrow_bytes = 0
    first_batch_s = close_s = None

    def submit(actor_id, payload):
        ref = actors[actor_id].pull.remote(query_id, payload, name)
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
                    raise AssertionError("Assignments returned different schemas")
                schema = end.pop("schema")
                ends.append(end)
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
        "latency_s": finished - started,
        "first_batch_s": first_batch_s,
        # Driver stages before the first assignment leaves.
        "open_s": opened - started,
        **metrics,
        "planning_s": dispatching - started,
        "close_s": None if close_s is None else finished - close_s,
        "task_active_s": [end["active_s"] for end in ends],
        # From the assignment in hand to a reader, and to its first batch.
        "task_init_s": [end["init_s"] for end in ends],
        "task_first_batch_s": [end["first_batch_s"] for end in ends],
        "task_opened": [end["opened"] for end in ends],
        "worker_opens": sum(end["opened"] for end in ends),
        "worker_index_searches": sum(end["index_searches"] for end in ends),
        "worker_scan_bytes": sum(end["scan_bytes"] for end in ends),
        "worker_rows_scanned": sum(end["rows_scanned"] for end in ends),
        "rows": rows,
        "arrow_bytes": arrow_bytes,
    }
    if account:
        stages = {"driver": driver_io}
        for stage in ("open", "plan", "scan"):
            records = [end[f"{stage}_io"] for end in ends]
            # A partial scan exposes no storage counters.
            if None in records:
                stages[stage] = None
                continue
            total = Counter()
            for record in records:
                total.update(record)
            stages[stage] = {"read_iops": 0, "read_bytes": 0, **total}
        result["store_io"] = stages
    output = None
    if verify:
        # The fragments actually dispatched, including those that span more
        # than one sized split.
        result["planned_fragment_ids"] = candidates
        if schema is None:
            schema = dataset.scanner(columns=scan.columns).projected_schema
        output = pa.Table.from_batches(batches, schema)
    return result, output


def measure(actors, scan, args, arm, concurrent, reference, cache_state):
    import ray

    ray.get([actor.reset.remote() for actor in actors])
    session = lance.Session()

    name = "baseline" if arm == "baseline-repeat" else arm
    chosen = strategy(name)

    def query(query_id, **kwargs):
        result, table = run_query(actors, session, scan, name, query_id, **kwargs)
        if not chosen.use_scalar_index and result["worker_index_searches"]:
            raise AssertionError(f"{name} unexpectedly searched a worker index")
        return result, table

    # Two untimed queries, each alone: the first finds new sessions on the
    # driver and the actors, the second the sessions the first one filled.
    fresh, output = query(0, verify=True, account=True)
    assert_same_multiset(output, reference)
    del output
    warm, _ = query(0, account=True)
    if warm["rows"] != reference.num_rows:
        raise AssertionError("Warm accounting query row count differs from reference")
    waves = []
    driver_io = Counter()
    actor_io = [Counter() for _ in actors]
    actor_peaks = [0] * len(actors)
    with ThreadPoolExecutor(max_workers=concurrent) as pool:

        def wave():
            start = threading.Barrier(concurrent)
            sources = []

            def simultaneous(slot):
                start.wait()
                return query(slot, io_sources=sources if slot == 0 else None)

            futures = [pool.submit(simultaneous, slot) for slot in range(concurrent)]
            queries = [future.result()[0] for future in futures]
            if any(q["rows"] != reference.num_rows for q in queries):
                raise AssertionError("Timed query row count differs from reference")
            if chosen.reader == "reused":
                expected = (
                    min(len(actors), fresh["tasks"]) if cache_state == "fresh" else 0
                )
                opens = sum(q["worker_opens"] for q in queries)
                if opens != expected:
                    raise AssertionError(
                        f"Opened {opens} worker handles, expected {expected}"
                    )
            return queries, sources[0]

        if cache_state == "warm":
            _, source = wave()
            source.io_stats_incremental()
        gc.collect()
        for _ in range(args.queries // concurrent):
            if cache_state == "fresh":
                ray.get([actor.reset.remote() for actor in actors])
                session = lance.Session()
            actor_before = ray.get(
                [actor.begin_measurement.remote() for actor in actors]
            )
            peak_reset = resources.reset_peak_rss()
            before = resources.snapshot(peak_reset)
            start = time.perf_counter()
            queries, source = wave()
            elapsed = time.perf_counter() - start
            driver = resources.phase_delta(before, resources.snapshot(peak_reset))
            driver_io.update(resources.io_record(source.io_stats_incremental()))
            actor_after = ray.get([actor.usage.remote() for actor in actors])
            actor_cpu = []
            for i, (begin, end) in enumerate(zip(actor_before, actor_after)):
                delta = resources.phase_delta(begin, end)
                actor_cpu.append(delta["cpu_user_s"] + delta["cpu_system_s"])
                if end["storage_io"] is None:
                    actor_io[i] = None
                elif actor_io[i] is not None:
                    actor_io[i].update(end["storage_io"])
                actor_peaks[i] = max(actor_peaks[i], end["peak_rss_bytes"])
            waves.append(
                {
                    "queries": queries,
                    "elapsed_s": elapsed,
                    "actor_cpu_s": actor_cpu,
                    "driver_cpu_s": driver["cpu_user_s"] + driver["cpu_system_s"],
                    "driver_rss_bytes_start": driver["rss_bytes_start"],
                    "driver_peak_rss_bytes": driver["peak_rss_bytes"],
                    "driver_peak_rss_scope": driver["peak_rss_scope"],
                }
            )
    return {
        "arm": arm,
        "concurrent": concurrent,
        "cache_state": cache_state,
        "verified_rows": reference.num_rows,
        "planned_fragment_ids": fresh["planned_fragment_ids"],
        "accounting": {"fresh": fresh["store_io"], "warm": warm["store_io"]},
        "actor_peak_rss_bytes": actor_peaks,
        "actor_storage_io": actor_io,
        "driver_storage_io": driver_io,
        "waves": waves,
    }


def pruned_range(fixture):
    live = fixture.fragment_ids
    boundary = (
        len(fixture.indexed_fragment_ids)
        if fixture.spec.index_coverage == "partial"
        else len(live) // 2
    )
    # Cross the BTree boundary whenever two retained fragments still allow pruning.
    # With two large fragments choose the second, uncovered fragment in a partial index.
    candidates = (
        live[boundary - 1 : boundary + 1]
        if len(live) > 2
        else live[boundary : boundary + 1]
    )
    sizes = fragment_sizes(fixture.spec)
    start = sum(sizes[: candidates[0]])
    stop = sum(sizes[: candidates[-1] + 1])
    return f"id >= {start} AND id < {stop} AND key >= 50", candidates


def write_results(path, record):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".partial")
    with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=1) as stream:
        json.dump(record, stream, separators=(",", ":"), allow_nan=False)
    tmp.replace(path)


def campaign(args, repetition, series, output):
    # All actors share the driver's installed checkout and interpreter. Ray's
    # uv hook otherwise packages the source tree, including the native library.
    os.environ["RAY_ENABLE_UV_RUN_RUNTIME_ENV"] = "0"
    import ray

    for arm in args.arms:
        require_build_support(arm)
    build = build_identity()
    record = {
        "campaign": args.campaign,
        "series": series,
        "repetition": repetition,
        "repetitions": args.repetitions,
        "complete": False,
        "baseline_only": args.baseline_only,
        "arms": args.arms,
        "driver_pid": os.getpid(),
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "build": build,
        "hardware": hardware(),
        "ray_version": ray.__version__,
        "driver_settings": lance_settings(),
        "actors": args.actors,
        "batch_size": args.batch_size,
        "target_rows": args.target_rows,
        "measured_queries_per_case": args.queries,
        "mode_order_seed": args.seed + repetition - 1,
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
        driver_paths = import_paths()
        if len({a["pid"] for a in identities} | {os.getpid()}) != args.actors + 1:
            raise RuntimeError("Expected distinct driver and actor processes")
        if any(
            a["settings"] != record["driver_settings"]
            or a["lance_version"] != build["lance_version"]
            or a["imports"] != driver_paths
            for a in identities
        ):
            raise RuntimeError(
                f"Actor environment differs from the driver: {identities}"
            )
        record["actor_processes"] = identities
        record["ray_and_actor_startup_s"] = time.perf_counter() - started

        def compare(fixture, label, columns, predicate, expected_candidates=None):
            ds = lance.dataset(fixture.uri, version=fixture.version)
            reference = ds.to_table(columns=columns, filter=predicate)
            scan = Scan(
                fixture.uri,
                fixture.version,
                columns,
                predicate,
                args.batch_size,
                args.target_rows,
            )
            if "early_close_s" not in record:
                early, _ = run_query(
                    actors,
                    lance.Session(),
                    Scan(
                        fixture.uri,
                        fixture.version,
                        columns,
                        None,
                        args.batch_size,
                        args.target_rows,
                    ),
                    "baseline",
                    -1,
                    early_close=True,
                )
                if early["close_s"] is None:
                    raise AssertionError("Early-close check produced no batch")
                record["early_close_s"] = early["close_s"]
            for concurrent, cache_state in product(args.concurrency, args.cache_states):
                order = [*args.arms, "baseline-repeat"]
                ordering.shuffle(order)
                for arm in order:
                    case = measure(
                        actors, scan, args, arm, concurrent, reference, cache_state
                    )
                    if (
                        expected_candidates is not None
                        and arm not in ("baseline", "baseline-repeat")
                        and case["planned_fragment_ids"] != expected_candidates
                    ):
                        raise AssertionError(
                            f"{arm} planned fragments {case['planned_fragment_ids']}, "
                            f"expected {expected_candidates}"
                        )
                    case.update(
                        fixture=asdict(fixture.spec),
                        snapshot=fixture.version,
                        live_fragments=len(fixture.fragment_ids),
                        manifest_bytes=len(ds._ds.serialized_manifest()),
                        scan=label,
                        columns=columns,
                        predicate=predicate,
                        live_rows=fixture.live_rows,
                        indexed_key_fragments=len(fixture.indexed_fragment_ids),
                        expected_candidate_ids=expected_candidates,
                        data_sha256=ds.config()[DATA_FINGERPRINT_KEY],
                        index_files_sha256=ds.config()[INDEX_FINGERPRINT_KEY],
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
                write_results(output, record)

        if args.campaign == "stress":
            fixture = get_fixture(
                args.data_dir,
                FixtureSpec(args.rows, "tiny", "complete", "sparse", fragments=256),
            )
            query = QuerySpec("selective", "variable_width", args.batch_size)
            compare(fixture, "selective", query.columns, query.filter)
        else:
            grid = (
                [("tiny", "partial")]
                if args.campaign == "smoke"
                else product(
                    ("tiny", "large", "skewed"), ("complete", "partial", "absent")
                )
            )
            for layout, coverage in grid:
                fixture = get_fixture(
                    args.data_dir,
                    FixtureSpec(args.rows, layout, coverage, "sparse", id_zonemap=True),
                )
                for scan in ("selective", "broad"):
                    query = QuerySpec(scan, "variable_width", args.batch_size)
                    compare(fixture, scan, query.columns, query.filter)
                predicate, candidates = pruned_range(fixture)
                compare(fixture, "pruned-broad", ["id"], predicate, candidates)
    record["complete"] = True
    write_results(output, record)


def _strategy_name(name):
    try:
        strategy(name)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from None
    return name


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--campaign", choices=["smoke", "matrix", "stress"], default="smoke"
    )
    parser.add_argument("--data-dir", type=Path, default=Path.home() / "dscan-fixtures")
    parser.add_argument("--output", type=Path, default=Path("ray-results.json.gz"))
    parser.add_argument("--rows", type=int)
    parser.add_argument("--target-rows", type=int)
    parser.add_argument("--batch-size", type=int, default=8192)
    parser.add_argument("--actors", type=int)
    parser.add_argument(
        "--queries", type=int, help="timed queries per case and repetition"
    )
    parser.add_argument("--concurrency", nargs="+", type=int)
    parser.add_argument("--cache-states", nargs="+", choices=["warm", "fresh"])
    parser.add_argument("--repetitions", type=int)
    parser.add_argument("--seed", type=int, default=11499)
    parser.add_argument(
        "--indexed-max-fragments",
        nargs="+",
        type=int,
        help="caps for worker-index-aware (stress defaults to 8, others to 2 8 32)",
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument(
        "--baseline-only",
        action="store_true",
        help="calibrate with two identical baseline arms",
    )
    modes.add_argument(
        "--arms",
        nargs="+",
        type=_strategy_name,
        help="strategies to compare with baseline, by default all of them",
    )
    args = parser.parse_args(argv)
    if args.indexed_max_fragments is not None and (args.arms or args.baseline_only):
        parser.error("--indexed-max-fragments applies only to the default strategies")
    if args.indexed_max_fragments is None:
        args.indexed_max_fragments = (
            (8,) if args.campaign == "stress" else INDEXED_MAX_FRAGMENTS
        )
    if any(not 0 < cap < 2**64 for cap in args.indexed_max_fragments):
        parser.error("--indexed-max-fragments must be positive and fit u64")
    if args.baseline_only:
        args.arms = ["baseline"]
    else:
        chosen = args.arms or default_strategies(args.indexed_max_fragments)
        args.arms = list(dict.fromkeys(["baseline", *chosen]))
    defaults = {
        "smoke": dict(
            rows=4096,
            target_rows=512,
            actors=2,
            concurrency=[1, 2],
            cache_states=["warm"],
            repetitions=1,
            queries=2,
        ),
        "matrix": dict(
            rows=262_144,
            target_rows=32_768,
            actors=4,
            concurrency=[1, 4],
            cache_states=["warm"],
            repetitions=5,
            queries=96,
        ),
        "stress": dict(
            rows=16_777_216,
            target_rows=262_144,
            actors=8,
            concurrency=[1, 8, 32],
            cache_states=["warm", "fresh"],
            repetitions=5,
            queries=96,
        ),
    }[args.campaign]
    for name, value in defaults.items():
        if getattr(args, name) is None:
            setattr(args, name, value)
    if args.queries <= 0 or any(c <= 0 or args.queries % c for c in args.concurrency):
        parser.error("--queries must be a positive multiple of every concurrency")
    if len(set(args.concurrency)) != len(args.concurrency) or len(
        set(args.cache_states)
    ) != len(args.cache_states):
        parser.error("each concurrency and cache state must appear only once")
    if (
        min(args.target_rows, args.batch_size, args.repetitions, args.actors) <= 0
        or args.target_rows >= 2**64
        or args.batch_size > BATCH_SIZE_MAX
    ):
        parser.error(
            "target rows, batch size, repetitions and actors must be positive. "
            "Target rows must fit u64 and batch size must fit u32"
        )
    if args.rows < (256 if args.campaign == "stress" else 64):
        parser.error(
            "each fragment needs at least one row (256 for stress, 64 otherwise)"
        )
    series = str(uuid4())
    if args.repetitions == 1:
        campaign(args, 1, series, args.output)
        return
    spawn = multiprocessing.get_context("spawn")
    stem = args.output.name.removesuffix(".json.gz")
    for repetition in range(1, args.repetitions + 1):
        output = args.output.with_name(f"{stem}.r{repetition:02}.json.gz")
        process = spawn.Process(
            target=campaign, args=(args, repetition, series, output)
        )
        process.start()
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(
                f"repetition {repetition} exited with code {process.exitcode}"
            )


if __name__ == "__main__":
    main()
