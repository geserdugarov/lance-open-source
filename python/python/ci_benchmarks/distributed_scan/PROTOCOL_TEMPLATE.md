# Distributed scan benchmark protocol (template)

Copy this file for each benchmark campaign and fill in every field before the
first timed run. Thresholds below are **proposed**: they have no effect until
they are agreed for timed qualification, and they must be fixed before any
candidate arm is compared with the baseline.

The [proposed #11499 campaign](PROTOCOL.md) records the current matrix, A/A
control, independent repetitions and decision rule for agreement.

## 1. Question and scope

- Question being answered:
- Arms compared (baseline first): `baseline`, `baseline-repeat`, ...
- Out of scope:
- Owner and reviewers:

## 2. Build identity

- Lance source revision and dirty state (`build.source_revision`, `build.source_dirty`):
- Harness path, revision and dirty state (`build.harness`):
- Candidate adapter module (`build.planning_adapter`):
- Build profile and command (for example `uv run maturin develop --profile release-with-debug`):
- Native artifact SHA-256 (`build.native_artifacts[].sha256`):
- PyArrow / NumPy / Python versions:
- Patches or local changes not in the revision:

## 3. Hardware and isolation

- CPU model, logical and usable CPUs, memory (`hardware`):
- Storage (local disk type, or object store and region):
- Other load on the host; CPU pinning or frequency settings:
- One host for coordinator and workers, or several:

## 4. Fixtures

- Rows per fixture (`--rows`):
- Layouts and fragment counts:
- Index coverage:
- Deletions:
- Fixture revision (`fixture.revision`) and pinned versions:

## 5. Matrix

| Knob | Values | Reason |
| --- | --- | --- |
| Scans | | |
| Projections | | |
| Workers | | |
| Local concurrency | | |
| Lance CPU / IO threads | | |
| Concurrent queries | | |
| Cache state | | |
| Transport capacity | | |
| Batch size | | |
| Measured / warmup queries per case | | |
| Early close | | |

Exact command lines:

```shell
```

## 6. Procedure

1. Agree on the matrix, thresholds in section 7, number of independent repetitions and treatment of A/A noise. Record the agreement link.
2. Verify each case against an unsplit native scan using exact schema and unordered row equality.
3. Calibrate with two identical baseline arms across independent repetitions. Record any protocol amendment with the reviewers before qualification.
4. Run all arms using the agreed settings. Keep raw observations and CSV reports outside Git. Publish the paired ratios, their spread and the commands to reproduce them in Markdown.

## 7. Proposed thresholds (not agreed)

Status: proposed / agreed on ____ by ____.

| Metric | Workload | Proposed limit | Agreed limit |
| --- | --- | --- | --- |
| Latency p50 / p95 benefit on the target workload | | | |
| Latency p95 regression on broad and full scans | | | |
| Latency p95 regression with concurrent queries | | | |
| First-batch latency regression | | | |
| Coordinator peak RSS | | | |
| Coordinator CPU per query | | | |
| Planning latency | | | |
| Payload bytes per query | | | |
| Scalar index searches per query (`scalar_index_evaluations` on builds with #12111) | | | |
| Task skew (`task_exec_skew` p95) | | | |
| Early close (`early_close_s` p95) | | | |

## 8. Results

- Commands to regenerate the observations and reports:
- Summary table per case (baseline and candidates):
- Cases that failed verification or timed out:
- Deviations from this protocol:

## 9. Conclusion

- Which arms met the agreed thresholds:
- Decision and follow-ups:
