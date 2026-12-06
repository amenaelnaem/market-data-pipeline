# Pipeline Benchmark Results

## Post-review benchmark

These measurements were taken after the auditability, decimal-schema, volume
bound, and rollback changes. The pipeline code revision under test is
`c0082b92730ad0de4e0353caab8680e874a2fb22`. No performance optimization was
applied.

| Input records | Median | Min–max | Calculated per-minute rate* | Peak worker RSS | Accepted | Rejected | Duplicate rows |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 0.095388 s | 0.094045–0.096528 s | 6,290,077 | 119 MiB | 9,021 | 979 | 179 |
| 100,000 | 1.083845 s | 1.078206–1.167953 s | 5,535,849 | 456 MiB | 90,168 | 9,832 | 1,835 |

*The per-minute rate is records divided by median elapsed seconds, multiplied
by 60. It is a throughput-equivalent calculation from short runs, not a
sustained one-minute measurement.

Individual pipeline times in seconds:

| Input records | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 0.094357 | 0.096400 | 0.094045 | 0.095388 | 0.096528 |
| 100,000 | 1.082641 | 1.111237 | 1.078206 | 1.167953 | 1.083845 |

The fixed seed was `20261206`; each size used one warm-up and five measured
runs. Both completed sizes reconciled on every run: accepted plus rejected
equals input, and duplicate rows are included in rejections. Accepted/rejected
counts and duplicate counts were stable across runs.

The updated measurements were slower than the archived pre-review results on
the same machine and methodology:

| Input records | Pre-review median | Post-review median | Change |
|---:|---:|---:|---:|
| 10,000 | 0.086630 s | 0.095388 s | +10.1% elapsed time |
| 100,000 | 0.975306 s | 1.083845 s | +11.1% elapsed time |

The new timed workload includes expanded rejected-output audit columns and
the fixed financial output schema. This comparison does not isolate the cause
of the slowdown. No optimization or performance improvement is claimed.

Synthetic dataset generation plus writing the CSV fixture was timed
separately and excluded from pipeline timing: 0.151438 seconds for 10,000
records and 1.554003 seconds for 100,000 records.

## Historical baseline and larger sizes

The original pre-review results and profiles are preserved in
[`results/benchmark_results_pre_review.json`](results/benchmark_results_pre_review.json),
[`results/profile_10000_pre_review.txt`](results/profile_10000_pre_review.txt),
and [`results/profile_100000_pre_review.txt`](results/profile_100000_pre_review.txt).
That baseline records pipeline source revision
`5a6e8735a1e8c36432519d023270a8db018013cd`.

The 500,000- and 1,000,000-record cases were **not rerun** after these changes.
The historical run skipped them before generation or processing because
projected peak RSS (2.03 GiB and 3.94 GiB) exceeded the then-available safe
budget (about 0.91 GiB). Their performance remains unverified.

## Environment

- Processor: Apple M3
- OS: macOS 15.6.1, arm64
- Python: 3.13.5
- Physical RAM: 8 GiB
- Available RAM at the start of the post-review benchmark: 1,409,253,376 bytes
  (about 1.31 GiB)
- NumPy 2.5.5, Polars 1.44.2, Pydantic 2.14.4
- Pipeline source revision: `c0082b92730ad0de4e0353caab8680e874a2fb22`

The machine data intentionally omits hostnames, usernames, and absolute
filesystem paths. Exact measurements, per-run memory, reconciliation counts,
and environment metadata are in
[`results/benchmark_results.json`](results/benchmark_results.json). The
current 10k profile is in [`results/profile_10000.txt`](results/profile_10000.txt).

## Commit identity rewrite provenance

The repository's six-commit `main` history was rewritten to replace author and
committer identities only. Commit trees, messages, dates, ordering, and parent
relationships were verified unchanged. Benchmark files intentionally retain
the exact commit identifiers recorded when each measurement was produced.
Those source commits have identity-only rewritten counterparts:

| Benchmark artifact | Recorded source commit before identity rewrite | Corresponding rewritten commit |
|---|---|---|
| Historical pre-review baseline | `5a6e8735a1e8c36432519d023270a8db018013cd` | `68b845bbdec3923a507adba7df6a2dc7d87952c3` |
| Post-review pipeline benchmark run | `c0082b92730ad0de4e0353caab8680e874a2fb22` | `4e3f0f8f0d3a1f4546db8cab2500de056a3a6d19` |

The original hashes identify the historical recorded provenance; they do not
claim that the benchmark data was collected after the rewrite. The
corresponding rewritten commits have identical source trees. No timing data
was altered or regenerated as part of the identity correction.

## Method

The harness uses seed `20261206` and generates one 10%-corrupted synthetic
CSV per size. Approximate corruption categories are 2% each missing fields,
negative prices, invalid volumes, and duplicate identifiers, plus 1% each
invalid timestamps and malformed symbols. Finite-size allocation makes the
observed mix approximate. Dataset generation and CSV fixture creation are
timed separately.

Every warm-up and measured run executes `run_pipeline` in a fresh subprocess.
Timing starts immediately before the pipeline call and stops after accepted
and rejected outputs are written. It includes CSV ingestion, Polars cleanup,
Pydantic validation, duplicate classification, result construction, and
transactional output writes. Python startup, imports, and input generation
are excluded. Peak worker RSS comes from
`resource.getrusage(RUSAGE_SELF)` and includes worker imports and allocations.
Reported values are medians, not fastest-run selections.

The benchmark script was run as:

```bash
python benchmarks/benchmark_pipeline.py \
  --sizes 10000 100000 \
  --runs 5 \
  --seed 20261206 \
  --profile-size 10000
```

The harness writes current machine-readable results to
`benchmarks/results/benchmark_results.json` and a 10,000-record cProfile
summary to `benchmarks/results/profile_10000.txt`. Generated benchmark input
files are removed after the runs.

## Limitations

- The pipeline remains in-memory. Only 10k and 100k were measured after the
  review changes.
- 500k and 1M remain unverified; the prior run skipped them for memory safety.
- Per-minute rates are calculated from sub-second/second-scale runs, not
  sustained one-minute measurements.
- Results are from synthetic CSVs on one local machine, not live feeds or
  production infrastructure.
- `resource`-based peak RSS collection is intended for Unix-like systems.
- Storage, thermal state, background load, and filesystem caching can affect
  wall-clock results.
