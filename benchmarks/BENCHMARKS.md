# Pipeline Benchmark Results

## Baseline

The measurements below are the unoptimized Phase 4 pipeline baseline, using
revision `589ec3e3b803b1022db925c4eee23fa8f9d004bd`. No pipeline optimization
was applied after collecting it. The benchmark harness was developed as part of
Phase 5; the pipeline implementation at the recorded revision was unchanged.

| Input records | Status | Median | Min–max | Calculated per-minute rate* | Peak worker RSS | Accepted | Rejected | Duplicate rows |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | Completed | 0.087 s | 0.086–0.087 s | 6,926,017 records/min | 112 MiB | 9,021 | 979 | 179 |
| 100,000 | Completed | 0.975 s | 0.953–1.014 s | 6,151,914 records/min | 381 MiB | 90,168 | 9,832 | 1,835 |
| 500,000 | Skipped | — | — | — | — | — | — | — |
| 1,000,000 | Skipped | — | — | — | — | — | — | — |

Duplicate counts are a subset of rejected records. All completed runs
reconciled: total input equals accepted plus rejected, and duplicate rows were
included in rejected. The generated inputs contained approximately 10%
deliberately corrupted rows: about 2% each missing fields, negative prices,
invalid volumes, and duplicate identifiers; about 1% each invalid timestamps
and malformed symbols. Mix percentages are approximate because the seeded
generator distributes a finite count across corruption types.

*The per-minute rate is records divided by median elapsed seconds, multiplied
by 60. It is a throughput-equivalent calculation from short runs, not a
sustained one-minute measurement.

Each completed size used one warm-up and five measured runs. Individual
pipeline times (seconds):

| Input records | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 0.086673 | 0.086630 | 0.087250 | 0.085845 | 0.086152 |
| 100,000 | 1.008715 | 0.963154 | 1.013659 | 0.953224 | 0.975306 |

Synthetic generation plus writing the CSV fixture was timed separately: 0.160
seconds for 10,000 records and 1.572 seconds for 100,000 records. Those times
are excluded from pipeline throughput. The exact per-run values, accepted and
rejected counts, environment, seed, and skipped-size reasons are in
[`results/benchmark_results.json`](results/benchmark_results.json).

## Environment and resource limits

- Processor: Apple M3
- OS: macOS 15.6.1, arm64
- Python: 3.13.5
- Physical RAM: 8 GiB
- Available RAM at the start of the final baseline run: about 1.30 GiB
- NumPy 2.5.5, Polars 1.44.2, Pydantic 2.14.4
- Pipeline source revision: `589ec3e3b803b1022db925c4eee23fa8f9d004bd`

The 500,000- and 1,000,000-record runs were not started. A conservative
projection based on observed 10,000/100,000-record worker RSS, with a safety
margin, estimated about 2.03 GiB and 3.94 GiB respectively, while the benchmark
limited projected usage to 70% of the 1.30 GiB available at start (about 0.91
GiB). The benchmark did not generate those larger files or risk memory
pressure. Disk space was available; memory was the limiting resource.

## Method

The harness uses seed `20261206` and generates one 10%-corrupted synthetic CSV
per completed size. It creates missing fields, non-positive prices, invalid
timestamps, fractional volumes, malformed symbols, and duplicate trade IDs.
The fixture-generation duration is reported but excluded from the timed
measurement.

Every warm-up and measured run executes `run_pipeline` in a fresh subprocess.
The timer starts immediately before the pipeline call and stops after accepted
and rejected outputs are written. It includes CSV ingestion, Polars-based text
cleanup, Pydantic validation, duplicate classification, result construction,
and transactional output writes. Python startup, imports, and input generation
are excluded from elapsed time. Each process's peak resident set size is read
using `resource.getrusage(RUSAGE_SELF)`; this includes its imported runtime and
pipeline working set. Results are medians, not fastest-run selections.

The harness saves generated files only under ignored `data/generated/`, then
removes each input fixture after its runs. It writes the benchmark report and
profile summaries under `benchmarks/results/`; the profile binary stays in
`/tmp`.

## Profiling and optimization decision

`cProfile` was used on the 10,000-record baseline. The largest cumulative
pipeline stages were Polars cleanup (`clean_records`, about 0.047 s), per-row
Pydantic validation (about 0.028 s), CSV ingestion (about 0.027 s), and output
construction/writing (about 0.027 s). The full summary is
[`results/profile_10000.txt`](results/profile_10000.txt); a 100,000-record
profile is also available in [`results/profile_100000.txt`](results/profile_100000.txt).

The verified 100,000-record baseline's calculated rate was about 6.15 million
records per minute, well above the project's 50,000-record/minute target for
this workload and machine. This is not a sustained one-minute test. No
optimization was made: the memory budget prevented testing larger sizes, and
the profiled stages did not justify adding implementation complexity when the
measured target was already exceeded. Therefore there is no claimed
before/after improvement; baseline is the only measured revision.

## Reproduce

From the repository root with the development environment installed:

```bash
python benchmarks/benchmark_pipeline.py
```

This defaults to the four requested sizes, one warm-up, five measured runs,
fixed seed, JSON results, and a 10,000-record `cProfile` summary. Larger runs
are skipped before generation when their conservatively projected peak RSS
exceeds 70% of currently available RAM. To choose another set of sizes or
paths, use `--help`. Do not interpret runs from different machines or
dependency versions as directly comparable.

## Limitations

- 500,000 and 1,000,000 records were not run on this machine due to available
  memory. The target is verified only for completed sizes and this environment.
- In-memory parsing and accepted/rejected result materialization remain
  proportional to input size.
- Peak RSS includes worker startup/import allocations and is per worker; it is
  not a system-wide memory measurement.
- Storage, thermal state, background activity, and filesystem caching can
  affect wall-clock results. There was no statistically controlled host.
- Results do not imply performance on live or external market data.
