# Snapshot replay and whole-fragment scans

These two checks ran on `blue-vova` before the Ray campaign. Both builds
use the [same base and runner](README.md#builds-and-verification).

## Replaying a planned read

Both readers returned the planned rows when the branch advanced. Reusing
the same URI and version for a different table or branch gave a different
result. A full open read the replacement's data. The partial reader tried
the file paths recorded in its state. It failed when those files were gone
and returned the original rows when the files were still accessible.

| Change after planning | Full snapshot open | Partial state |
| --- | --- | --- |
| Append to `dev` while main has different rows at the pinned version | Planned rows | Planned rows |
| Delete `dev`, recreate it and append different rows at the same version | Replacement rows | Missing original data file |
| Replace the table at the same URI and version | Replacement rows | Missing original data file |
| Replace the table and restore the old data files alongside the new files | Replacement rows | Planned rows |

Each cell held for both split sizes, fresh and reused worker sessions, and
tables with persistent UUIDs enabled and disabled. This gives eight replays
per reader per scenario. The stock build ran 32 full reads. The build with
the binding ran the same 32 full reads and 32 partial reads. All 16 errors
were missing data files. No reader reported an identity mismatch.

The full reader opens by URI and numeric version. The partial reader needs
the caller to route its bytes to the original table. Neither path here
checks that the URI still refers to the same table or branch incarnation.
A missing file can surface after output has started. Consumers should
discard the results of a failed scan. The benchmark uses immutable fixtures
and checks their fingerprints outside timing.

## Cost of a slice covering an entire fragment

The [December 15 probe](../2026-12-15-pr12666/slice-probe.md) found an
especially large penalty on indexed reads. This run found the clearest
difference on the two workloads **without a BTree**. On stock the median
penalty there was 9.3–9.7%, and every paired pass on both builds exceeded
5%. With complete or partial coverage the stock medians ranged from 0.995
to 1.026 times the regular fragment scan. A useful follow-up would focus
on the unindexed whole-fragment path.

The two measurements in each pair use the same open dataset. The second
build also uses ordinary scanners in this check. Neither measurement
decodes partial state, reopens a dataset, serializes assignments or uses
Ray. Both apply the same filter, projection, batch size and materialization
settings. The probe checks all physical bounds and counts every output row.

Times are median milliseconds to read all fragments in sequence. Ratios
divide slice time by fragment time within each pass. Parentheses give the
range across 40 measured passes for 64 fragments or 15 for 256. The probe
alternates execution order after two warm-ups. These are elapsed times on
one handle and use a different clock interval from the distributed p95.

| Fragments | BTree | Query | Stock fragment / slice (ms) | Slice/fragment | Binding build fragment / slice (ms) | Slice/fragment |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 64 | complete | broad | 276.01 / 274.60 | 0.995 (0.986–1.002) | 272.36 / 270.84 | 0.994 (0.980–1.004) |
| 64 | complete | selective | 36.26 / 37.37 | 1.026 (0.969–1.086) | 36.78 / 37.59 | 1.024 (0.971–1.114) |
| 64 | partial | broad | 105.88 / 105.94 | 1.000 (0.994–1.008) | 105.27 / 105.19 | 0.999 (0.990–1.013) |
| 64 | partial | selective | 41.12 / 41.79 | 1.021 (0.980–1.060) | 40.90 / 41.28 | 1.010 (0.974–1.079) |
| 64 | absent | broad | 47.86 / 52.43 | 1.097 (1.067–1.117) | 48.39 / 52.80 | 1.089 (1.074–1.124) |
| 64 | absent | selective | 46.92 / 51.54 | 1.093 (1.065–1.131) | 47.67 / 51.97 | 1.089 (1.070–1.110) |
| 256 | complete | selective | 297.32 / 302.94 | 1.017 (1.004–1.025) | 287.97 / 292.29 | 1.015 (1.003–1.042) |

## Reproduce the checks

Use the [build and import setup](README.md#reproduce) for each build.
Run each block from the target build's `python/` directory, with
`fixture_root` set to the shared fixture directory. Redirect standard
output to a separate file for each build and check.

### Snapshot replay

```sh
uv run --no-sync python - <<'PYTHON'
"""Replay the same bytes across a new version, table replacement and branch reuse."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import lance
import pyarrow as pa
from ci_benchmarks.distributed_scan.planning import plan_tasks
from ci_benchmarks.distributed_scan.ray_worker import ScanActor


def table(start):
    return pa.table({"id": range(start, start + 4)})


def read(actor, tasks):
    rows = []
    for payload in tasks:
        while True:
            batch, end = actor.pull(0, payload)
            if end is not None:
                break
            rows.extend(batch.column("id").to_pylist())
            payload = None
    return sorted(rows)


def probe(root, case, uuid, arms):
    uri = root / "table"
    main = lance.write_dataset(
        table(0), uri, max_rows_per_file=2, enable_table_uuid=uuid
    )
    if case.startswith("branch"):
        branch = main.create_branch("dev")
        planned = lance.write_dataset(table(10), branch, mode="append")
    else:
        planned = main

    def reference(ds):
        return sorted(
            ds.to_table(columns=["id"], filter="id % 2 = 1")["id"].to_pylist()
        )

    expected = reference(planned)
    assignments = {}
    actors = {}
    for arm in arms:
        tasks, stats = plan_tasks(planned, arm, ["id"], "id % 2 = 1", 2, 3)
        assert stats["candidate_fragments"] == len(planned.get_fragments())
        assignments[arm] = tasks
        actor = actors[arm] = ScanActor()
        actor.reset()
        assert read(actor, tasks) == expected

    if case == "branch-advance":
        # A different main snapshot shares the branch's numeric version.
        main = lance.write_dataset(table(20), main, mode="append")
        assert main.version == planned.version and reference(main) != expected
        current = lance.write_dataset(table(30), planned, mode="append")
        assert current.version > planned.version
    elif case == "branch-recreate":
        main.branches.delete("dev")
        current = lance.write_dataset(
            table(20), main.create_branch("dev"), mode="append"
        )
        assert current.version == planned.version
    else:
        uri.rename(root / "old")
        current = lance.write_dataset(
            table(20), uri, max_rows_per_file=2, enable_table_uuid=uuid
        )
        assert current.version == planned.version
        if uuid:
            assert current.uuid != planned.uuid
        if case == "table-retain-files":
            for path in (root / "old" / "data").glob("*.lance"):
                path.rename(uri / "data" / path.name)
    assert current.uri == planned.uri
    replacement = reference(current)
    assert replacement != expected
    for arm, tasks in assignments.items():
        actor = actors[arm]
        for cache in ("warm", "fresh"):
            if cache == "fresh":
                actor = ScanActor()
                actor.reset()
            try:
                rows = read(actor, tasks)
            except (OSError, ValueError, RuntimeError) as error:
                assert case != "branch-advance"
                outcome = {"error": type(error).__name__, "detail": str(error)}
            else:
                assert rows in (expected, replacement), (
                    case,
                    rows,
                    expected,
                    replacement,
                )
                if case == "branch-advance":
                    assert rows == expected
                outcome = {
                    "rows": rows,
                    "source": "planned" if rows == expected else "replacement",
                }
            print(
                json.dumps(dict(case=case, uuid=uuid, arm=arm, cache=cache, **outcome))
            )


arms = ["worker-fragment", "worker-sized"]
if hasattr(lance.lance._Dataset, "serialize_partial_state"):
    arms.extend(["partial-fragment", "partial-sized"])
for case in (
    "branch-advance",
    "branch-recreate",
    "table-replace",
    "table-retain-files",
):
    for uuid in (False, True):
        with TemporaryDirectory() as work:
            probe(Path(work), case, uuid, arms)
PYTHON
```

### Whole-fragment scan

```sh
uv run --no-sync python - "$fixture_root" <<'PYTHON'
"""Measure full-fragment slices and regular fragment scans on one open handle."""

import json
import sys
import time

import lance
from ci_benchmarks.distributed_scan.config import FixtureSpec, QuerySpec
from ci_benchmarks.distributed_scan.fixtures import get_fixture
from ci_benchmarks.distributed_scan.planning import open_task_reader, plan_assignments


def read(dataset, tasks):
    readers = (open_task_reader(dataset, task, lambda stats: None) for task in tasks)
    return sum(batch.num_rows for reader in readers for batch in reader)


def probe(spec, scan, rounds):
    fixture = get_fixture(sys.argv[1], spec)
    dataset = lance.dataset(
        fixture.uri, version=fixture.version, session=lance.Session()
    )
    query = QuerySpec(scan, "variable_width", 8192)
    arms = [
        plan_assignments(
            dataset, arm, query.columns, query.filter, query.batch_size, None
        )[0]
        for arm in ("baseline", "worker-fragment")
    ]
    fragments = dataset.get_fragments()
    for fragment, plain, sliced in zip(fragments, *arms, strict=True):
        fid = fragment.fragment_id
        assert plain["fragment_ids"] == [fid] and plain["slices"] is None
        assert sliced["slices"] == [(fid, 0, fragment.physical_rows)]
    expected = dataset.count_rows(filter=query.filter)
    samples = []
    for i in range(-2, rounds):
        times = [0.0, 0.0]
        for j in (i % 2, 1 - i % 2):
            start = time.perf_counter()
            rows = read(dataset, arms[j])
            times[j] = time.perf_counter() - start
            assert rows == expected
        if i >= 0:
            samples.append(times)
    print(
        json.dumps(
            dict(
                fragments=len(fragments),
                index=spec.index_coverage,
                scan=scan,
                rows=expected,
                fragment_slice_seconds=samples,
            )
        ),
        flush=True,
    )


for coverage in ("complete", "partial", "absent"):
    for scan in ("broad", "selective"):
        probe(
            FixtureSpec(262144, "tiny", coverage, "sparse", id_zonemap=True), scan, 40
        )
probe(
    FixtureSpec(16777216, "tiny", "complete", "sparse", fragments=256), "selective", 15
)
PYTHON
```
