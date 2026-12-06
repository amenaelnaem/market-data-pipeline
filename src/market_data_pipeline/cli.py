"""Command-line entry point for running the market data pipeline."""

import argparse
from collections.abc import Sequence
from pathlib import Path

import polars as pl

from market_data_pipeline.config import PipelineConfig
from market_data_pipeline.pipeline import run_pipeline


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line argument parser."""
    parser = argparse.ArgumentParser(
        description="Validate and export synthetic market trade data from CSV."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("data/samples/sample_trades.csv"),
        help="source CSV file (default: data/samples/sample_trades.csv)",
    )
    parser.add_argument(
        "--accepted-output",
        type=Path,
        default=Path("data/processed/accepted.csv"),
        help="accepted output (.csv or .parquet)",
    )
    parser.add_argument(
        "--rejected-output",
        type=Path,
        default=Path("data/processed/rejected.csv"),
        help="rejected output (.csv or .parquet)",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"),
        default="INFO",
        help="structured log verbosity",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the pipeline, returning 0 on completion and 2 on input/runtime errors."""
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = PipelineConfig(
            input_path=args.input,
            accepted_output_path=args.accepted_output,
            rejected_output_path=args.rejected_output,
            log_level=args.log_level,
        )
        result = run_pipeline(config)
    except (OSError, ValueError, RuntimeError, pl.exceptions.PolarsError) as exc:
        parser.exit(2, f"market-data-pipeline: error: {exc}\n")

    summary = result.summary
    print(
        f"Processed {summary.total_input_records} records: "
        f"{summary.accepted_records} accepted, {summary.rejected_records} rejected, "
        f"{summary.duplicates} duplicates."
    )
    print(f"Accepted output: {result.accepted_output_path}")
    print(f"Rejected output: {result.rejected_output_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
