# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Measure split metadata and worker I/O without Ray scheduling or transport."""

import argparse
import json
import statistics
import time
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import lance
import numpy as np
import pyarrow as pa

from ci_benchmarks.distributed_scan.config import FixtureSpec, QuerySpec
from ci_benchmarks.distributed_scan.environment import build_identity
from ci_benchmarks.distributed_scan.fixtures import get_fixture
from ci_benchmarks.distributed_scan.planning import plan, require_build_support
from ci_benchmarks.distributed_scan.ray_worker import ScanActor


def _profile_serialization(dataset, rounds, splits=128):
    """Time one-slice states with equal work per split as the inventory grows."""
    fragments = dataset.get_fragments()
    # Disjoint one-row slices of a single fragment keep state size independent
    # of the total fragment count. Construct inputs outside the timed loop.
    middle = fragments[len(fragments) // 2]
    slices = [[(middle.fragment_id, offset, 1)] for offset in range(splits)]
    encode = dataset._ds.serialize_partial_state
    state_bytes = sum(len(encode(split)) for split in slices)
    samples = []
    for _ in range(rounds):
        start = time.perf_counter_ns()
        for split in slices:
            encode(split)
        samples.append(time.perf_counter_ns() - start)
    return {
        "fragments": len(fragments),
        "splits": splits,
        "state_bytes": state_bytes,
        "elapsed_ns": samples,
        "median_ns_per_split": statistics.median(samples) / splits,
    }


def _read(actor, arm, tasks):
    actor.begin_measurement()
    rows = searches = 0
    stages = {name: Counter() for name in ("open", "plan", "scan")}
    start = time.perf_counter()
    for payload in tasks:
        while True:
            batch, end = actor.pull(0, payload, arm)
            if end is not None:
                searches += end["index_searches"]
                for name, total in stages.items():
                    total.update(end[f"{name}_io"])
                break
            rows += batch.num_rows
            payload = None
    elapsed = time.perf_counter() - start
    return {
        "elapsed_s": elapsed,
        "rows": rows,
        "searches": searches,
        "store_io": stages,
        **actor.usage()["storage_io"],
    }


def _probe(dataset, columns, predicate, rounds, *, single_split):
    arms = ["baseline", "worker-fragment", "partial-fragment"]
    plans = {arm: plan(dataset, arm, columns, predicate, 8192, None) for arm in arms}
    tasks = {arm: planned.payloads for arm, planned in plans.items()}
    if len({len(group) for group in tasks.values()}) != 1:
        raise ValueError("The probe requires a predicate that retains every fragment")
    states = [len(task["partial_state"]) for task in plans["partial-fragment"].tasks]
    if single_split:
        # Keep worker data volume fixed as the full manifest grows.
        middle = len(states) // 2
        tasks = {arm: [group[middle]] for arm, group in tasks.items()}
        expected = dataset.get_fragments()[middle].count_rows(filter=predicate)
    else:
        expected = dataset.count_rows(filter=predicate)

    observations = []
    for cache in ("fresh", "warm") if single_split else ("warm",):
        actors = {arm: ScanActor() for arm in arms}
        for actor in actors.values():
            actor.reset()
        # Warm the page cache and rotate the starting arm on every pass.
        for i in range(-2, rounds):
            shift = i % len(arms)
            for arm in arms[shift:] + arms[:shift]:
                actor = actors[arm]
                if cache == "fresh":
                    actor.reset()
                sample = _read(actor, arm, tasks[arm])
                if arm == "partial-fragment" and any(
                    sample["store_io"]["open"].values()
                ):
                    raise AssertionError(f"Unexpected partial open I/O: {sample}")
                if sample["rows"] != expected:
                    raise AssertionError(
                        f"{arm} read {sample['rows']} rows, expected {expected}"
                    )
                if i >= 0:
                    observations.append(dict(arm=arm, cache=cache, round=i, **sample))
    return {
        "fragments": len(states),
        "tasks_per_pass": len(tasks["partial-fragment"]),
        "manifest_bytes": len(dataset._ds.serialized_manifest()),
        "state_bytes_per_split": states,
        "observations": observations,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--driver-only", action="store_true")
    args = parser.parse_args(argv)
    require_build_support("partial-fragment")
    profiles = []
    results = {}
    with TemporaryDirectory() as work:
        for count in (10, 100, 1000, 4096):
            ids = np.arange(count * 1000, dtype=np.int32)
            dataset = lance.write_dataset(
                pa.table({"id": ids, "score": ids % 100}),
                Path(work) / f"{count}.lance",
                max_rows_per_file=1000,
                max_rows_per_group=1000,
            )
            profiles.append(_profile_serialization(dataset, rounds=25))
            if not args.driver_only and count in (10, 1000):
                results[f"manifest-{count}"] = _probe(
                    dataset, ["id"], "score >= 70", 100, single_split=True
                )

    if not args.driver_only:
        results.update(_fixture_probes(args.data_dir))
    args.output.write_text(
        json.dumps(
            {"build": build_identity(), "serialization": profiles, "results": results}
        )
    )


def _fixture_probes(data_dir):
    for count, coverage, scans in [
        (64, "complete", ("selective", "broad")),
        (64, "partial", ("selective", "broad")),
        (64, "absent", ("selective", "broad")),
        (256, "complete", ("selective",)),
    ]:
        stress = count == 256
        spec = FixtureSpec(
            16777216 if stress else 262144,
            "tiny",
            coverage,
            "sparse",
            fragments=count,
            id_zonemap=not stress,
        )
        fixture = get_fixture(data_dir, spec)
        dataset = lance.dataset(fixture.uri, version=fixture.version)
        for scan in scans:
            query = QuerySpec(scan, "variable_width", 8192)
            yield (
                f"{count}-{coverage}-{scan}",
                _probe(
                    dataset,
                    query.columns,
                    query.filter,
                    15 if stress else 40,
                    single_split=False,
                ),
            )


if __name__ == "__main__":
    main()
