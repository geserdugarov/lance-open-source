# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Run a matrix of distributed scan benchmark cases and write raw results.

See README.md in this directory for example commands and metric definitions.
"""

from __future__ import annotations

import argparse
import itertools
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from ci_benchmarks.distributed_scan.config import (
    CACHE_STATES,
    DELETIONS,
    INDEX_COVERAGES,
    LAYOUTS,
    PROJECTIONS,
    SCANS,
    FixtureSpec,
    PoolConfig,
    QuerySpec,
    RunConfig,
)
from ci_benchmarks.distributed_scan.environment import (
    build_identity,
    hardware,
    lance_settings,
)
from ci_benchmarks.distributed_scan.fixtures import check_coverage, get_fixture
from ci_benchmarks.distributed_scan.harness import WorkerPool, run_case
from ci_benchmarks.distributed_scan.planning import (
    STRATEGIES,
    require_build_support,
    strategy,
)

RESULT_FORMAT = "lance-distributed-scan-benchmark"
RESULT_FORMAT_VERSION = 2
DEFAULT_DATA_DIR = Path.home() / "lance-benchmarks-ci-datasets" / "distributed_scan"


def _list(parse: Callable[[str], Any]) -> Callable[[str], List[Any]]:
    def parse_list(text: str) -> List[Any]:
        values = [item.strip() for item in text.split(",") if item.strip()]
        if not values:
            raise argparse.ArgumentTypeError("expected a comma-separated list")
        try:
            return [parse(value) for value in values]
        except ValueError as error:
            raise argparse.ArgumentTypeError(str(error)) from error

    return parse_list


def _threads(text: str) -> Optional[int]:
    return None if text == "default" else int(text)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ci_benchmarks.distributed_scan",
        description=__doc__,
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    names = _list(str)
    ints = _list(int)
    fixture = parser.add_argument_group("fixture")
    fixture.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    fixture.add_argument("--rows", type=int, default=1_000_000)
    fixture.add_argument(
        "--fragments",
        type=int,
        default=None,
        help="Fragments per fixture; the default depends on the layout",
    )
    fixture.add_argument("--layout", type=names, default=list(LAYOUTS))
    fixture.add_argument("--index-coverage", type=names, default=list(INDEX_COVERAGES))
    fixture.add_argument("--deletions", type=names, default=["none"])
    fixture.add_argument(
        "--id-zonemap",
        action="store_true",
        help="use the matrix fixture with a ZoneMap on id",
    )
    query = parser.add_argument_group("query")
    query.add_argument("--scan", type=names, default=["full", "selective", "broad"])
    query.add_argument("--projection", type=names, default=["narrow"])
    query.add_argument("--batch-size", type=int, default=8192)
    pool = parser.add_argument_group("worker pool")
    pool.add_argument("--workers", type=ints, default=[2])
    pool.add_argument("--local-concurrency", type=ints, default=[1])
    pool.add_argument(
        "--lance-cpu-threads",
        type=_list(_threads),
        default=[None],
        help="LANCE_CPU_THREADS per worker, or 'default'",
    )
    pool.add_argument(
        "--lance-io-threads",
        type=_list(_threads),
        default=[None],
        help="LANCE_IO_THREADS per worker, or 'default'",
    )
    pool.add_argument("--transport-capacity", type=int, default=16)
    run = parser.add_argument_group("run")
    run.add_argument("--arm", type=names, default=["baseline"])
    run.add_argument("--target-rows", type=int, default=32768)
    run.add_argument("--cache-state", type=names, default=["warm"])
    run.add_argument("--concurrent-queries", type=ints, default=[1])
    run.add_argument("--queries", type=int, default=10)
    run.add_argument("--warmup-queries", type=int, default=1)
    run.add_argument("--close-after-batches", type=int, default=None)
    run.add_argument("--idle-timeout-s", type=float, default=300.0)
    run.add_argument(
        "--verify",
        action="store_true",
        help="Compare one unmeasured query per case with an unsplit native scan",
    )
    output = parser.add_argument_group("output")
    output.add_argument(
        "--output", type=Path, default=Path("distributed_scan_results.json")
    )
    output.add_argument(
        "--no-artifact-hash",
        action="store_true",
        help="Skip hashing the native extension (faster, weaker build identity)",
    )
    parser.epilog = (
        f"Choices: layout {list(LAYOUTS)}, index coverage {list(INDEX_COVERAGES)}, "
        f"deletions {list(DELETIONS)}, scan {list(SCANS)}, projection "
        f"{list(PROJECTIONS)}, arm {list(STRATEGIES)} or worker-index-aware-N, "
        f"cache state {list(CACHE_STATES)}."
    )
    return parser


def _case_id(
    fixture: FixtureSpec, query: QuerySpec, pool: PoolConfig, run: RunConfig
) -> str:
    cpu_threads = pool.lance_cpu_threads or "default"
    io_threads = pool.lance_io_threads or "default"
    return "/".join(
        [
            f"{run.arm}-{run.target_rows}rows"
            if strategy(run.strategy_name).sizing in ("rows", "index-aware")
            else run.arm,
            f"{fixture.layout}{fixture.fragment_count}",
            f"index-{fixture.index_coverage}"
            + ("-id-zonemap" if fixture.id_zonemap else ""),
            f"deletions-{fixture.deletions}",
            query.scan,
            query.projection,
            f"workers{pool.workers}x{pool.local_concurrency}",
            f"cpu{cpu_threads}-io{io_threads}",
            f"queries{run.concurrent_queries}",
            run.cache_state,
        ]
    )


def _ms(value: Optional[float]) -> str:
    return "-" if value is None else f"{value * 1000:.1f}"


def main(argv: Optional[List[str]] = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    # Build every configuration first so an invalid matrix fails before any
    # fixture is written or worker is started.
    try:
        fixture_specs = [
            FixtureSpec(
                args.rows,
                layout,
                coverage,
                deletions,
                args.fragments,
                id_zonemap=args.id_zonemap,
            )
            for layout, coverage, deletions in itertools.product(
                args.layout, args.index_coverage, args.deletions
            )
        ]
        for spec in fixture_specs:
            check_coverage(spec)
        query_specs = [
            QuerySpec(scan, projection, args.batch_size)
            for scan, projection in itertools.product(args.scan, args.projection)
        ]
        pool_configs = [
            PoolConfig(
                workers=workers,
                local_concurrency=local,
                lance_cpu_threads=cpu,
                lance_io_threads=io,
                transport_capacity=args.transport_capacity,
            )
            for workers, local, cpu, io in itertools.product(
                args.workers,
                args.local_concurrency,
                args.lance_cpu_threads,
                args.lance_io_threads,
            )
        ]
        run_configs = [
            RunConfig(
                arm=arm,
                target_rows=args.target_rows,
                cache_state=cache_state,
                concurrent_queries=concurrent,
                queries=args.queries,
                warmup_queries=args.warmup_queries,
                close_after_batches=args.close_after_batches,
                verify=args.verify,
                idle_timeout_s=args.idle_timeout_s,
            )
            for arm, cache_state, concurrent in itertools.product(
                args.arm, args.cache_state, args.concurrent_queries
            )
        ]
        for run in run_configs:
            require_build_support(run.strategy_name)
    except (ValueError, RuntimeError) as error:
        parser.error(str(error))

    record: Dict[str, Any] = {
        "format": RESULT_FORMAT,
        "format_version": RESULT_FORMAT_VERSION,
        "thresholds": "proposed only; no pass/fail threshold is applied",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "argv": sys.argv[1:] if argv is None else argv,
        "build": build_identity(hash_artifacts=not args.no_artifact_hash),
        "hardware": hardware(),
        "coordinator_lance_env": lance_settings(),
        "cases": [],
    }
    fixtures = {spec: get_fixture(args.data_dir, spec) for spec in fixture_specs}
    for pool_config in pool_configs:
        with WorkerPool(pool_config) as pool:
            for spec, query, run in itertools.product(
                fixture_specs, query_specs, run_configs
            ):
                case = run_case(pool, fixtures[spec], query, run)
                case["case_id"] = _case_id(spec, query, pool_config, run)
                record["cases"].append(case)
                # Rewritten after every case so a later failure keeps results,
                # and replaced in one step so an interrupted write keeps them too.
                partial = args.output.with_name(args.output.name + ".partial")
                partial.write_text(json.dumps(record, indent=1))
                partial.replace(args.output)
                summary = case["summary"]
                print(
                    f"{case['case_id']}: latency p50 "
                    f"{_ms(summary['latency_s']['p50'])} ms, p95 "
                    f"{_ms(summary['latency_s']['p95'])} ms, first batch p50 "
                    f"{_ms(summary['first_batch_s']['p50'])} ms, rows "
                    f"{summary['rows']['p50']}, tasks/query "
                    f"{case['queries'][-1]['tasks']}",
                    flush=True,
                )
    print(f"Wrote {len(record['cases'])} cases to {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
