# Proposed qualification protocol for #11499

**Awaiting agreement in the issue.** Record the reviewers, agreement link,
clean source revision, build command, target host and any changes here before
collecting qualification data. Treat exploratory runs separately.
[Issue and proposed thresholds](https://github.com/lance-format/lance/issues/11499#issuecomment-7263823485)

## Workloads and controls

Use the [pinned patched build](README.md#reproduce) for every timed strategy
and both baseline controls. Use the stock build only to check equivalent
full reads. Verify both builds, run smoke and inspect the serialization probe
before starting the campaign. Record storage, host capacity, thread limits
and other load. Check observed driver and actor CPU use before attributing
differences to contention.

| Campaign | Workloads | Index-aware caps | Arms including both controls |
| --- | --- | --- | ---: |
| Matrix | 3 layouts × 3 BTree coverages × 3 predicates × concurrency 1 or 4, warm sessions | 2, 8, 32 | 11 |
| Stress | 256 indexed fragments × selective filter × concurrency 1, 8 or 32 × fresh or warm sessions | 8 | 9 |

The [fixture and session settings](README.md#timed-protocol) include sparse
deletions, a skewed layout, two large fragments for four actors and pruning
across a partial BTree boundary. Keep snapshot, projection, target rows,
batch size, actor count, thread limits and consumer identical within a workload.

Run five independent repetitions of each series with 96 measured queries per
arm and workload per repetition. Seeds 11499–11503 randomize placement of
each strategy and the independent `baseline-repeat` control in the run order.
The comparison covers 54 matrix and 6 stress workloads, totaling 311,040
timed queries. Two-arm calibration adds 57,600 queries.

## Calibration and comparison

Follow the [setup and smoke checks](README.md#reproduce). Use a new output
directory for each campaign series. Run the following in Bash from the
patched build's `python/` directory with the same shared fixtures.
Keep compressed observations and generated CSV files outside the checkout.
Record revisions and commands in any published summary.

```bash
run_series() {
    local campaign=$1 series=$2
    shift 2
    local prefix="$run_dir/$campaign-$series"
    uv run --no-sync --with 'ray==2.61.0' python -m ci_benchmarks.distributed_scan.ray_benchmark \
        --data-dir "$fixture_root" --campaign "$campaign" "$@" --output "$prefix.json.gz"
    uv run --no-sync python -m ci_benchmarks.distributed_scan.report \
        "$prefix".r??.json.gz > "$prefix-cases.csv"
    uv run --no-sync python -m ci_benchmarks.distributed_scan.report --paired \
        "$prefix".r??.json.gz > "$prefix-paired.csv"
}
for campaign in matrix stress; do
    run_series "$campaign" calibration --baseline-only
done
```

For formal qualification, review baseline repeatability before collecting
comparisons. If controls cannot resolve the proposed margin, revisit the
sample size or host with reviewers. An exploratory series can continue with
unresolved workloads clearly marked.

```bash
for campaign in matrix stress; do
    run_series "$campaign" comparison
done
```

## Reading the reports

Check that the planned fragments match the pruning control and the fixture
versions and fingerprints agree. Every partial-state open in these
main-branch fixtures should report zero storage requests and bytes. Check
that `worker-no-index` and both partial strategies report zero worker scalar
index searches. The driver can still use indices when planning those splits.

The paired report divides each `arm` by its `reference` within the same
workload and repetition before taking the minimum, median and maximum across
repetitions. Each arm has a baseline row and, when available, the
[direct comparisons](README.md#strategies). A missing observation or zero
denominator in any repetition leaves the ratio blank. Use the case CSV for
absolute stage times, counts and bytes, including zero open I/O.

Use `worker-sized` as the reference for handle reuse, disabling worker
indices and index-aware sizing. Compare partial state with the full reader
at matching split size. Comparing `partial-sized` with `worker-no-index`
holds index use constant while changing state transport and cache behavior.
Report each index-aware cap separately and keep the stress cap fixed.

## Proposed decision rule

- Require exact schema and unordered row equality during verification and
  correct row counts for every measured query.
- Check the entire `baseline-repeat` / `baseline` p95 range against 0.95–1.05
  per workload in both series. Mark the 5% comparison inconclusive wherever
  either control falls outside the band.
- Use the `baseline` reference for qualification. Require the upper end of
  the candidate's p95 range to be at most 1.05 on every workload. A range
  crossing the limit is inconclusive. A range wholly above the limit with
  resolved controls establishes a regression under the agreed conditions.
- On the fully indexed selective workloads at each agreed concurrency,
  require the same metric across cases to have an upper paired ratio at
  most 0.80. Eligible metrics are median first-batch latency, driver CPU
  per query and absolute driver peak RSS. Inspect starting RSS and phase-local
  growth before attributing an absolute RSS difference to planning.
- Publish unresolved workloads and deviations. The observed range describes
  repeatability on the measured host. Choosing further repetitions after
  seeing comparisons requires a new agreed series.
