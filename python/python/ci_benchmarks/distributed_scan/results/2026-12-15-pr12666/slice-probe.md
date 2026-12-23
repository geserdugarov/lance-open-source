# Whole-fragment slices, December 15, 2026

A per-fragment scan task reads its fragment through `with_fragment_slices`.
This probe reads every fragment of a fixture once per pass in three ways:
as a fragment scan like `worker-fragment`, as one slice over all physical
rows of the fragment, and as a `task-fragment` scan task on the PR build.
[Summary and build revisions](README.md)

**On the stock build, the slice took 1.106–1.825 times as long as the
fragment scan on fixtures with a BTree and 1.036–1.039 times without one.
On the PR build, running the slice as a scan task added at most 0.07 ms
per task.**

Times are milliseconds for the median pass. Each ratio pairs the two arms
pass by pass and gives the median, with the minimum and maximum in parentheses.

| Fragments | BTree | Query | Stock fragment / slice (ms) | Slice/fragment | PR slice / task (ms) | Task/slice |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 64 | complete | broad | 272.6 / 333.6 | 1.224 (1.214–1.238) | 337.5 / 338.3 | 1.002 (0.996–1.019) |
| 64 | complete | selective | 35.8 / 40.5 | 1.130 (1.054–1.153) | 42.3 / 46.4 | 1.096 (1.013–1.154) |
| 64 | partial | broad | 103.9 / 189.6 | 1.825 (1.818–1.850) | 192.7 / 193.6 | 1.004 (0.971–1.013) |
| 64 | partial | selective | 40.4 / 44.6 | 1.106 (1.068–1.148) | 45.1 / 47.1 | 1.044 (1.017–1.079) |
| 64 | absent | broad | 49.3 / 51.1 | 1.036 (1.024–1.058) | 50.1 / 52.6 | 1.046 (0.982–1.070) |
| 64 | absent | selective | 45.4 / 46.9 | 1.039 (1.013–1.071) | 48.5 / 50.7 | 1.045 (1.027–1.078) |
| 256 | complete | selective | 295.0 / 368.4 | 1.248 (1.243–1.256) | 369.5 / 378.8 | 1.025 (1.015–1.035) |

On the PR build, the slice/fragment medians for the same seven cases were
1.026–1.828. Both sized strategies read slices on both builds.

## Conditions

The probe ran on the idle timing host after the campaign, with the same two
builds, fixtures and harness. It plans with `plan_assignments` and reads with
`open_task_reader`, as the Ray actors do, using the campaign's projection,
batch size and thread limits. One process reads the tasks one after another,
without Ray, on a warm session and page cache. The arms rotate their order
each pass. The 64-fragment fixtures ran 40 passes and the 256-fragment
fixture 15. Two untimed passes first check that the arms return the same
number of rows.

A slice restricts the scan with a physical row-address prefilter. The probe
does not show where that path spends the additional time.

## Reproduce the probe

Use the [archived runner](README.md#reproduce-the-comparison).
Complete the [import setup](https://github.com/geserdugarov/lance-open-source/blob/01db4730e3c67f8f56c3ebc94f80b9cee79840a5/python/python/ci_benchmarks/distributed_scan/README.md#reproduce) for a build and run
this from its `python/` directory. The script prints one line per case.

```sh
uv run --no-sync python - "$fixture_root" 40 15 <<'PY'
import statistics
import sys
import time

import lance
from ci_benchmarks.distributed_scan.config import FixtureSpec, QuerySpec
from ci_benchmarks.distributed_scan.fixtures import get_fixture
from ci_benchmarks.distributed_scan.planning import open_task_reader, plan_assignments

data_dir, matrix_rounds, stress_rounds = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])


def read(dataset, tasks):
    readers = (open_task_reader(dataset, task, lambda stats: None) for task in tasks)
    return sum(batch.num_rows for reader in readers for batch in reader)


def probe(spec, scan, rounds):
    fixture = get_fixture(data_dir, spec)
    dataset = lance.dataset(fixture.uri, version=fixture.version)
    query = QuerySpec(scan, "variable_width", 8192)

    def plan(arm):
        return plan_assignments(
            dataset, arm, query.columns, query.filter, query.batch_size, None
        )[0]

    arms = {"fragment": plan("worker-fragment")}
    # The same fragments, each as one slice over all of its physical rows.
    arms["slice"] = [
        {**task, "slices": [(fid, 0, dataset.get_fragment(fid).physical_rows)]}
        for task in arms["fragment"]
        for fid in task["fragment_ids"]
    ]
    if hasattr(lance.LanceDataset, "_plan_scan_tasks"):
        arms["task"] = plan("task-fragment")
    names = list(arms)
    assert len({len(tasks) for tasks in arms.values()}) == 1
    # Two untimed passes warm the session and check that the arms agree.
    assert len({read(dataset, arms[name]) for name in names * 2}) == 1
    elapsed = {name: [] for name in names}
    for shift in range(rounds):
        for name in names[shift % len(names) :] + names[: shift % len(names)]:
            start = time.perf_counter()
            read(dataset, arms[name])
            elapsed[name].append(time.perf_counter() - start)
    cells = [spec.fragment_count, spec.index_coverage, scan]
    cells += [
        f"{name} {1e3 * statistics.median(elapsed[name]):.1f} ms" for name in names
    ]
    for arm, base in (("slice", "fragment"), ("task", "slice")):
        if arm in elapsed:
            ratios = [a / b for a, b in zip(elapsed[arm], elapsed[base], strict=True)]
            cells.append(
                f"{arm}/{base} {statistics.median(ratios):.3f} "
                f"({min(ratios):.3f}-{max(ratios):.3f})"
            )
    print(*cells, sep=" | ", flush=True)


for coverage in ("complete", "partial", "absent"):
    for scan in ("broad", "selective"):
        spec = FixtureSpec(262144, "tiny", coverage, "sparse", id_zonemap=True)
        probe(spec, scan, matrix_rounds)
if stress_rounds:
    spec = FixtureSpec(16777216, "tiny", "complete", "sparse", fragments=256)
    probe(spec, "selective", stress_rounds)
PY
```
