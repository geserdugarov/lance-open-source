# Proposed qualification protocol for #11499

**Status: awaiting agreement in the issue.** Record the reviewers, agreement
link, clean source revision, build command, target host and any changes to the
matrix or decision rule here before collecting qualification data. The December
pilot is a separate measurement series. [Issue and proposed thresholds](https://github.com/lance-format/lance/issues/11499#issuecomment-7263823485)

## Workloads and controls

Compare the five planning strategies on the same snapshot, projection, target
rows, batch size, actor count, thread limits, cache state and concurrency.
Use the matrix and stress defaults in the runner. The matrix includes the
skewed layout, physical splitting with four actors for two large fragments,
and pruning across a BTree coverage boundary. Stress uses a larger index and
eight workers at 1, 8 and 32 concurrent queries so repeated lookups and
coordinator contention can be measured.
Record host capacity, storage and other load. Inspect observed driver and
actor CPU utilization before drawing a conclusion about contention.
[Campaign settings and measurements](README.md#timed-protocol)

Use five fresh process runs with 96 measured queries per arm per workload
and repetition. Each workload includes a second, independently scheduled
invocation of the identical baseline. The seed sequence starts at 11499.
For each arm, pair its result with the baseline in that workload and run.
Report the median, minimum and maximum paired ratios across runs. Keep the
individual p50/p95 times and raw query observations available.

## Calibration and comparison

After agreement, reserve the agreed host and use the build and thread settings
in the setup instructions. Run the baseline controls first. If their spread
cannot resolve the proposed margin, revisit the sample size or environment
with the reviewers before collecting the comparison series. Use distinct
output prefixes for calibration and comparison. [Build instructions](README.md#reproduce)

```sh
for campaign in matrix stress; do
    uv run --no-sync --with 'ray==2.61.0' python -m ci_benchmarks.distributed_scan.ray_benchmark \
        --campaign "$campaign" --baseline-only --output "/tmp/$campaign-calibration.json.gz"
    uv run --no-sync python -m ci_benchmarks.distributed_scan.report --paired \
        /tmp/"$campaign"-calibration.r*.json.gz > "/tmp/$campaign-calibration.csv"
done
```

```sh
for campaign in matrix stress; do
    uv run --no-sync --with 'ray==2.61.0' python -m ci_benchmarks.distributed_scan.ray_benchmark \
        --campaign "$campaign" --output "/tmp/$campaign-comparison.json.gz"
    uv run --no-sync python -m ci_benchmarks.distributed_scan.report \
        /tmp/"$campaign"-comparison.r*.json.gz > "/tmp/$campaign-cases.csv"
    uv run --no-sync python -m ci_benchmarks.distributed_scan.report --paired \
        /tmp/"$campaign"-comparison.r*.json.gz > "/tmp/$campaign-paired.csv"
done
```

## Proposed decision rule

- Require exact schema and unordered row equality during verification and
  correct row counts for every measured query.
- For each workload, check that the entire baseline-repeat p95 ratio range
  falls within 0.95–1.05. Mark the 5% comparison inconclusive wherever the
  control exceeds this band.
- For qualification, require the upper end of each arm's observed p95 ratio
  range to be at most 1.05 on every workload. A range crossing the limit is
  inconclusive. A range wholly above the limit establishes a regression in
  that workload under the agreed conditions.
- On the selective workloads designated in advance, require at least one of
  median first-batch time, driver CPU per query, or absolute driver peak RSS
  to have an upper paired ratio of at most 0.80. Use the same metric across
  the designated cases. Inspect phase-local peak growth and starting RSS
  before attributing an absolute RSS difference to planning. Proposed target:
  the fully indexed selective workloads at each agreed concurrency level.
- Publish unresolved cases and any deviations. The observed range describes
  repeatability on the measured host. Choosing further repetitions after
  reviewing comparison results requires a newly agreed measurement series.
