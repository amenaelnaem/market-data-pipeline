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
- Initial pytest coverage for model validation and generator behavior.

**Planned for later phases**

- Ingestion, cleaning, normalization, validation workflow, and structured
  pipeline logging.
- At least 50 automated test scenarios across the complete pipeline.
- End-to-end throughput benchmark against the target of 50,000 records/minute.
- Any performance claim will be based on an actual, documented benchmark run.

## Architecture

```text
CSV / synthetic source
        |
synthetic.py ---> models.py
        |
CSV sample generator
```

`models.py` defines the validated trade-record contract. `synthetic.py`
generates repeatable test data and injects selected defects. The script under
`scripts/` writes generated rows to CSV. Later phases will add the ingestion,
cleaning, validation, orchestration, logging, and benchmark components.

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

## Run tests

```bash
pytest
```
