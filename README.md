# Market Data Pipeline

A Python project for exploring reliable market-data handling with synthetic
financial trade records. The portfolio goal is to demonstrate validation,
reproducible data generation, data-quality testing, and eventually measurable
pipeline performance without using real or proprietary market data.

## Status

**Completed in Phase 2**

- Pydantic trade-record model with required fields, positive prices and
  positive integer volumes.
- Timezone-aware timestamps normalized to UTC; naive timestamps are rejected.
- Seeded NumPy generator for valid and deliberately corrupted synthetic records.
- CSV generation for manual inspection.

**Completed in Phase 3**

- CSV ingestion with header checks, row-level malformed-width rejection, and
  original source-line traceability.
- Polars-based text normalization followed by one canonical Pydantic
  validation per record.
- Deterministic first-valid duplicate handling that distinguishes exact from
  conflicting duplicate records.
- Separate accepted/rejected CSV or Parquet output, JSON logs, a processing
  summary, and a command-line interface.

**Completed in Phase 4**

- 98 passing pytest cases, including Hypothesis checks for seeded generation,
  repeatability, and record-accounting invariants.
- Branch-aware coverage: 98.7% combined coverage and 96.2% branch coverage.
- Staged output writes with rollback for handled failures and
  `KeyboardInterrupt`.
- Ruff and mypy checks pass.

**Planned for later phases**

- Expand the tests as later pipeline stages and integrations are added.
- End-to-end throughput benchmark against the target of 50,000 records/minute.
- Any performance claim will be based on an actual, documented benchmark run.
- Streaming or chunked processing for inputs too large to hold in memory.

## Architecture

```text
CSV -> ingestion.py -> cleaning.py -> validation.py -> duplicate handling
                                                  |-> accepted CSV / Parquet
                                                  |-> rejected CSV / Parquet
```

`models.py` defines the validated trade-record contract. `synthetic.py`
generates repeatable test data and injects selected defects. The script under
`scripts/` writes generated rows to CSV. The pipeline uses Python's CSV reader
to retain source row numbers and isolate malformed row widths. Polars performs
vectorized whitespace and code normalization and writes the columnar outputs.
Pydantic validates each cleaned row once and normalizes its timestamp to UTC;
there is no parallel schema-validation layer in Polars.

Duplicate resolution is deterministic: the first valid record for a trade ID
is accepted. Later records with the same ID are rejected and marked as exact
duplicates or conflicting duplicates. Invalid records do not reserve an ID.
CSV syntax errors that cannot be safely resynchronized (for example an
unterminated quoted field) fail the input file explicitly rather than
misreporting record counts.
The two output files are staged and rolled back for handled failures, but two
separate filesystem replacements cannot be made atomic across a hard process
termination or power loss.

## Setup

Requires Python 3.13 and Git.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

On Windows, activate the environment with
`.venv\Scripts\activate` instead.

## Generate synthetic data

Generate the included 20-record sample:

```bash
python scripts/generate_synthetic_data.py
```

Generate 100,000 records with a fixed seed and save them outside the tracked
sample directory:

```bash
python scripts/generate_synthetic_data.py \
  --records 100000 \
  --seed 42 \
  --corruption-rate 0.1 \
  --output data/generated/trades.csv
```

The generator can create missing fields, duplicate trade identifiers, negative
prices, invalid timestamps, invalid volumes, and malformed values. Use
`--corruption-rate 0` to produce records intended to validate against the
trade model. Generated output under `data/generated/` is ignored by Git; the
small sample under `data/samples/` is retained for review.

## Run the pipeline

The default command processes the 20-record sample and writes accepted and
rejected outputs under the ignored `data/processed/` directory:

```bash
market-data-pipeline
```

Or specify input/output paths:

```bash
market-data-pipeline \
  --input data/samples/sample_trades.csv \
  --accepted-output data/processed/accepted.parquet \
  --rejected-output data/processed/rejected.csv \
  --log-level INFO
```

The CLI exits with status `0` when processing completes, including when rows
are rejected, and status `2` for fatal input, configuration, or output errors.

## Run tests

```bash
pytest --cov=market_data_pipeline --cov=scripts --cov-branch --cov-report=term-missing
```

Ruff and mypy can be run with:

```bash
ruff check .
ruff format --check .
mypy src/market_data_pipeline scripts
```

Latest verified coverage by module:

| Module | Combined coverage | Branch coverage |
|---|---:|---:|
| `scripts/generate_synthetic_data.py` | 100.0% | 100.0% |
| `__init__.py` | 100.0% | 100.0% |
| `cleaning.py` | 100.0% | 100.0% |
| `cli.py` | 100.0% | 100.0% |
| `config.py` | 100.0% | 100.0% |
| `ingestion.py` | 100.0% | 100.0% |
| `logging_config.py` | 100.0% | 100.0% |
| `models.py` | 100.0% | 100.0% |
| `pipeline.py` | 96.8% | 92.5% |
| `synthetic.py` | 99.0% | 96.7% |
| `validation.py` | 100.0% | 100.0% |

Overall branch coverage is 96.2% (102 of 106 branches). The remaining uncovered
pipeline branches are defensive accounting-invariant failures and an
unsupported-extension guard; normal configuration rejects unsupported output
extensions before writing. The one uncovered synthetic-generator branch is the
fallthrough for an unknown corruption type, which configuration validation
rejects.
