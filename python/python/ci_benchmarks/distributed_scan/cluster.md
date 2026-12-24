# Checking a scan across Ray nodes

The timed runner starts a local Ray instance. To exercise the same strategies
on an existing cluster, start the driver on the Ray head and reserve one CPU
on each of two nodes. They can be logical nodes on one machine or nodes on
different machines. Install the patched build and Ray on each host and make
the same fixture visible at the same absolute path. A shared mount works.
For local replicas, generate the fixture once and copy the entire dataset,
including its manifest, deletion files and indices.
[Benchmark setup](README.md#reproduce) · [Ray cluster setup](https://docs.ray.io/en/latest/cluster/vms/user-guides/launching-clusters/on-premises.html)

From `python/`, set `DSCAN_DATA_DIR` to the fixture root. On a shared mount,
`get_fixture` generates the fixture there on the first run. The example pins
one actor to each selected node and prints where each ran. For a two-machine
check, verify that the two hostnames belong to different hosts.

```sh
export RAY_ENABLE_UV_RUN_RUNTIME_ENV=0
uv run --no-sync --with 'ray==2.61.0' python - <<'PY'
import os
import socket

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

# Start the Ray processes before loading the native scanner.
ray.init(address="auto")

import lance
from ci_benchmarks.distributed_scan.config import FixtureSpec, QuerySpec
from ci_benchmarks.distributed_scan.fixtures import get_fixture
from ci_benchmarks.distributed_scan.harness import assert_same_multiset
from ci_benchmarks.distributed_scan.planning import default_strategies
from ci_benchmarks.distributed_scan.ray_benchmark import Scan, run_query
from ci_benchmarks.distributed_scan.ray_worker import ScanActor

@ray.remote(num_cpus=1)
class LocatedScan(ScanActor):
    def location(self):
        return ray.get_runtime_context().get_node_id(), socket.gethostname()

node_ids = [
    node["NodeID"] for node in ray.nodes()
    if node["Alive"] and node["Resources"].get("CPU", 0) >= 1
][:2]
if len(node_ids) < 2:
    raise RuntimeError("The check needs two Ray nodes with a CPU each")
actors = []
for node_id in node_ids:
    placement = NodeAffinitySchedulingStrategy(node_id, soft=False)
    actors.append(LocatedScan.options(scheduling_strategy=placement).remote())
locations = ray.get([actor.location.remote() for actor in actors])
assert [node_id for node_id, host in locations] == node_ids
print("Worker locations", locations)

spec = FixtureSpec(262144, "tiny", "partial", "sparse")
fixture = get_fixture(os.environ["DSCAN_DATA_DIR"], spec)
dataset = lance.dataset(fixture.uri, version=fixture.version)
for scan in ("selective", "broad"):
    query = QuerySpec(scan, "variable_width", 8192)
    expected = dataset.to_table(columns=query.columns, filter=query.filter)
    request = Scan(
        fixture.uri, fixture.version, query.columns, query.filter, query.batch_size, 32768
    )
    for arm in default_strategies():
        ray.get([actor.reset.remote() for actor in actors])
        metrics, actual = run_query(
            actors, lance.Session(), request, arm, 0, verify=True,
        )
        assert_same_multiset(actual, expected)
        print(scan, arm, metrics["tasks"], actual.num_rows)
ray.shutdown()
PY
```

To simulate three Ray nodes on one Linux host, replace `ray.init(address="auto")`
in the example with the following and call `cluster.shutdown()` after
`ray.shutdown()`. All three nodes share the host's CPUs, memory and page cache.

```python
from ray.cluster_utils import Cluster

cluster = Cluster()
cluster.add_node(num_cpus=0, include_dashboard=False)
cluster.connect()
for _ in range(2):
    cluster.add_node(num_cpus=1)
cluster.wait_for_nodes()
```

## Comparing full and partial scans

Run the full and partial scans on the same Lance build and cluster. Use the same pinned
data, projection, thread budgets, cache state, consumer and concurrency.
Check each output against the unsplit scan before timing. Compare full
snapshot opens with partial state at a fixed task size, then vary the
size for each strategy.

For cluster timings, place the driver on its own host and actors on two
worker hosts reading the same storage backend. Repeat the workload matrix,
vary strategy order and report ratios against the baseline from each run.
Show the variation across runs before applying a p95 threshold. Measure time
to first batch and end-to-end p50/p95 alongside driver CPU and peak RSS.
Record task skew, worker index searches and serialized task sizes. Measure network traffic
separately to distinguish assignment size from bytes transferred. These
comparisons inform the choice of planning strategy. Once a strategy is
selected, the same workloads can track regressions across revisions.
