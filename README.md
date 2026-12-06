# Market Data Pipeline

![Python 3.13](https://img.shields.io/badge/python-3.13-3776AB?logo=python&logoColor=white)
![Tests: 118 passed](https://img.shields.io/badge/tests-118%20passed-brightgreen)
![Statement coverage: 98.9%](https://img.shields.io/badge/statement%20coverage-98.9%25-brightgreen)
![Branch coverage: 95.6%](https://img.shields.io/badge/branch%20coverage-95.6%25-brightgreen)

A Python 3.13 reference project for validating, normalizing, and reconciling
financial trade records. **All included and benchmarked records are synthetic**;
the project does not connect to a market data provider or use real trading data.

> The tests and coverage badges reflect the latest local verification of this
> revision. A live GitHub Actions status badge will be added after this
> repository has a GitHub URL and the workflow has run there.

## Problem statement

Market-data feeds can contain missing fields, malformed values, invalid prices
or timestamps, and repeated trade identifiers. Silently filling missing
financial prices or volumes can produce misleading downstream analytics. This
project instead defines explicit record rules, retains source-row traceability,
rejects invalid records with reasons, distinguishes exact from conflicting
duplicates, and verifies that every parsed row is accounted for once.

## Features

- Pydantic trade schema with required fields, finite positive decimal prices,
  positive integer volumes, and timezone-aware timestamps normalized to UTC.
- CSV ingestion with header validation, malformed-row rejection, and original
  source line numbers.
- Polars-based whitespace trimming and uppercase normalization of symbols,
  exchanges, and currency codes.
- Deterministic duplicate handling: first valid ID wins; later exact or
  conflicting duplicates are rejected and counted within rejections.
- Accepted and rejected CSV or Parquet exports, plus structured JSON logs.
- Output staging and rollback for handled errors and `KeyboardInterrupt`.
- Seeded NumPy synthetic-data generator and an end-to-end benchmark harness.

## Architecture

```mermaid
flowchart LR
    S[Synthetic CSV] --> I[CSV ingestion<br/>header and row checks]
    I --> C[Polars cleanup<br/>trim and normalize]
    C --> V[Pydantic validation<br/>UTC and financial rules]
    V --> D[Deterministic duplicate detection]
    D --> A[Accepted CSV or Parquet]
    D --> R[Rejected rows<br/>source line and reason]
    D --> Q[Summary and JSON logs<br/>reconciliation]
```

`ingestion.py` uses Python's CSV reader to preserve physical source line
numbers. `cleaning.py` applies column-oriented text normalization in Polars.
Each cleaned row then passes through the Pydantic model once; Pydantic remains
the canonical validation layer and normalizes timestamps. `pipeline.py`
orchestrates these stages and `cli.py` exposes them as a command.

### Technology choices

| Technology | Purpose |
|---|---|
| Python 3.13 | Typed, maintainable pipeline and CLI implementation. |
| Pydantic 2 | Explicit record schema, decimal/range checks, and useful validation errors. |
| Polars | Columnar string normalization and CSV/Parquet output without a pandas dependency. |
| NumPy | Seeded synthetic values for repeatable test and benchmark workloads. |
| pytest and Hypothesis | Example-based, integration, and property-based tests. |
| Ruff and mypy | Consistent formatting/linting and strict static type checking. |
| uv | Cross-platform lockfile and reproducible development/CI dependency resolution. |

Polars handles batch text operations and output construction; Pydantic validates
each record. This avoids maintaining duplicate schema rules in the dataframe
layer. The current pipeline is intentionally in-memory, not a streaming
service.

## Repository structure

```text
.
├── .github/workflows/ci.yml
├── benchmarks/
│   ├── BENCHMARKS.md
│   ├── benchmark_pipeline.py
│   └── results/
│       ├── benchmark_results.json
│       ├── profile_10000.txt
│       └── profile_100000.txt
├── data/samples/sample_trades.csv
├── scripts/generate_synthetic_data.py
├── src/market_data_pipeline/
│   ├── cleaning.py
│   ├── cli.py
│   ├── config.py
│   ├── ingestion.py
│   ├── logging_config.py
│   ├── models.py
│   ├── pipeline.py
│   ├── synthetic.py
│   └── validation.py
├── tests/
│   ├── integration/
│   └── unit/
├── pyproject.toml
└── uv.lock
```

Generated datasets and processed outputs are written under ignored
`data/generated/` and `data/processed/`; they are not committed.

## Installation

Requires Python 3.13 and Git. The committed `uv.lock` pins the resolved
dependency graph across supported platforms.

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install uv
uv sync --locked --extra dev
```

On Windows, activate with `.venv\Scripts\activate` before running project
commands. Alternatively, `python -m pip install -e ".[dev]"` installs the
compatible dependency ranges in `pyproject.toml`, but `uv sync --locked` is
preferred when exact reproducibility matters.

## Quick start

Process the included 20-row synthetic sample:

```bash
market-data-pipeline
```

The CLI prints a summary and writes accepted and rejected rows under
`data/processed/`. Choose CSV or Parquet independently for either output:

```bash
market-data-pipeline \
  --input data/samples/sample_trades.csv \
  --accepted-output data/processed/accepted.parquet \
  --rejected-output data/processed/rejected.csv \
  --log-level INFO
```

Generate a reproducible 100,000-row dataset without overwriting the checked-in
sample:

```bash
python scripts/generate_synthetic_data.py \
  --records 100000 \
  --seed 42 \
  --corruption-rate 0.1 \
  --output data/generated/trades.csv
```

### Example input and output

The checked-in CSV is synthetic. A representative input row:

```csv
trade_id,timestamp,symbol,exchange,price,volume,currency
trade-00000000,2025-02-02T13:50:18+00:00,AMZN,NYSE,858.7393,43888,USD
```

Running the CLI on the full sample currently reports:

```text
Processed 20 records: 12 accepted, 8 rejected, 2 duplicates.
Accepted output: data/processed/accepted.csv
Rejected output: data/processed/rejected.csv
```

Accepted output contains normalized UTC timestamps and market codes. A rejected
row retains its source line and explanation. The trade columns show the cleaned
values and each `raw_<field>` column preserves the exact source cell, including
whitespace. For example:

```csv
row_number,rejection_reason,trade_id,timestamp,symbol,exchange,price,volume,currency,raw_trade_id,raw_timestamp,raw_symbol,raw_exchange,raw_price,raw_volume,raw_currency,extra_values
5,Conflicting duplicate trade_id first accepted on row 4,trade-00000003,2025-05-16T08:11:26+00:00,AAPL,NYSE,644.2213,40242,GBP,trade-00000003,2025-05-16T08:11:26+00:00,AAPL,NYSE,644.2213,40242,GBP,
```

## Validation and reliability

- `trade_id`, `symbol`, `exchange`, `currency`, `timestamp`, `price`, and
  `volume` are required. Empty strings and unexpected fields are rejected.
- Prices use `DECIMAL(18, 4)`: finite, positive, at most 14 integer digits
  and 4 fractional digits. The maximum is `99,999,999,999,999.9999`; excess
  precision, zero, negatives, `NaN`, and infinities are rejected. Missing
  prices are never imputed. CSV retains exact decimal text (insignificant
  trailing zeroes may be omitted); Parquet uses a `Decimal(18, 4)` column.
- Volumes must be positive integers no greater than `9,223,372,036,854,775,807`
  (`Int64` maximum). Missing, zero, negative, fractional, oversized, and
  malformed values are rejected, never filled.
- Timestamps must include a timezone. Valid timestamps are normalized to UTC;
  naive or malformed timestamps are rejected.
- Symbols are uppercased and must match the ticker character pattern.
  Exchange names are trimmed and uppercased; currency codes are trimmed,
  uppercased, and required to contain three letters.
- Incorrect headers and unrecoverable CSV syntax fail the input explicitly.
  Rows with recoverable column-count errors are rejected with source line
  numbers.
- Duplicate classification is deterministic: the first valid trade ID is
  accepted. Each later duplicate is rejected and classified as exact or
  conflicting. Invalid records do not reserve an ID.
- Rejected outputs include normalized columns and parallel `raw_<field>`
  columns. The latter preserve source CSV cell values before trimming,
  uppercasing, or integer parsing.
- For a completed input, `total_input_records = accepted_records +
  rejected_records`; duplicates are a subset of rejections. The header and
  physically blank CSV lines (zero-field lines) are excluded from this parsed
  record count; a row containing delimiters or whitespace is not blank. An
  unrecoverable parser error aborts before a successful summary is produced.
- Outputs are staged and rollback is attempted on handled errors or
  `KeyboardInterrupt`. If restoring an existing output fails, an
  `OutputRollbackError` reports the location of any retained backup instead
  of deleting it. Separate filesystem replacements are not atomic across hard
  process termination or power loss.
- CSV and Parquet accepted outputs share the same validated values; Parquet
  has explicit `Decimal(18, 4)` price and `Int64` volume schemas, including
  empty outputs. Empty Parquet rejected outputs retain the rejection schema.
- The CLI returns status `0` for completed processing (even if some rows are
  rejected) and `2` for fatal input, configuration, or output errors.

## Testing and code quality

Latest local verification: **118 tests passed**. Application modules and the
synthetic-data script have **98.9% statement coverage** (465/470 statements),
**95.6% branch coverage** (109/114 branch outcomes), and **98.3% combined
statement-and-branch coverage** (574/584 outcomes). The benchmark driver's
memory-skip and configuration validation have dedicated tests; these coverage
figures refer to the application and generator, not the benchmark driver.

```bash
python -m pytest --cov=market_data_pipeline --cov=scripts --cov-branch --cov-report=term-missing
ruff check .
ruff format --check .
mypy src/market_data_pipeline scripts benchmarks
```

GitHub Actions runs the same test, Ruff, and mypy checks on pushes and pull
requests.

## Benchmark methodology and measured results

The baseline uses fixed seed `20261206`, a 10% approximate corruption mix,
one warm-up, and five measured runs per completed size. Synthetic data
generation is timed separately. Each pipeline run uses a fresh subprocess;
timing starts immediately before `run_pipeline` and ends after both output
files are written. It includes CSV ingestion, Polars cleanup, Pydantic
validation, duplicate detection, result generation, and transactional writes.
Peak worker RSS is recorded using `resource.getrusage`.

| Records | Result | Median pipeline time | Min–max | Throughput-equivalent rate | Peak worker RSS | Accepted / rejected | Duplicates |
|---:|---|---:|---:|---:|---:|---:|---:|
| 10,000 | Measured | 0.0954 s | 0.0940–0.0965 s | 6,290,077 records/min | 119 MiB | 9,021 / 979 | 179 |
| 100,000 | Measured | 1.0838 s | 1.0782–1.1680 s | 5,535,849 records/min | 456 MiB | 90,168 / 9,832 | 1,835 |
| 500,000 | Not rerun; unverified | — | — | — | — | — | — |
| 1,000,000 | Not rerun; unverified | — | — | — | — | — | — |

The per-minute figures are **rates calculated from records divided by median
elapsed time and multiplied by 60**. They are not sustained 60-second
measurements, nor evidence that the larger skipped workloads will complete.
Both rerun sizes reconciled exactly; duplicate counts are included in rejected
counts. The 100k case's calculated rate is about 111 times the
50,000-records/minute project target for this synthetic workload and machine.
No optimization was applied. Compared with the archived pre-review medians,
the new runs were slower (10k: 0.0866 to 0.0954 seconds; 100k: 0.9753 to
1.0838 seconds); the expanded rejected-output audit columns and revised
serialization were included in the new timed workload, and no isolated causal
performance claim is made.

The post-review benchmark used pipeline revision
`c0082b92730ad0de4e0353caab8680e874a2fb22` on Apple M3, macOS 15.6.1 arm64,
Python 3.13.5, with 8 GiB physical RAM and about 1.31 GiB available at start.
Dependencies were NumPy 2.5.5, Polars 1.44.2, and Pydantic 2.14.4. Synthetic
generation (excluded from pipeline timing) took 0.151 seconds for 10k and
1.554 seconds for 100k. The 500k and 1M workloads were not rerun; the archived
pre-review benchmark documents their prior memory-based skips. See
[`benchmarks/BENCHMARKS.md`](benchmarks/BENCHMARKS.md) and
[`benchmarks/results/benchmark_results.json`](benchmarks/results/benchmark_results.json)
for updated run times and environment, and
[`benchmarks/results/benchmark_results_pre_review.json`](benchmarks/results/benchmark_results_pre_review.json)
for the prior baseline, profiles, and skipped-run reasons.

Reproduce the benchmark from the repository root:

```bash
python benchmarks/benchmark_pipeline.py
```

It defaults to 10k, 100k, 500k, and 1M records, one warm-up, and five
measurements, skipping large cases when projected memory exceeds 70% of
available RAM. The harness requires a Unix-like platform with the Python
`resource` module for peak RSS measurement.

## Limitations and future work

- Current ingestion, cleaning, validation, and output materialization are
  in-memory. Only 100,000 records were benchmarked on this machine.
- Larger benchmark cases were skipped; no claim is made for 500k or 1M records.
- Performance is measured on synthetic CSVs and one local machine, not live
  market feeds or production infrastructure.
- Two output files cannot be committed atomically as one filesystem
  transaction across power loss or hard process termination.
- Future work could add streaming/chunked processing, larger-memory benchmark
  runs, storage adapters, richer exchange/currency reference data, and
  production observability.

## AI-assisted development disclosure

This project was developed with AI-assisted coding tools during interactive
implementation. The repository history is preserved as recorded; this
disclosure makes no claim of sole human or AI authorship. Tests and benchmark
results are reported as measured, with limitations documented above.
