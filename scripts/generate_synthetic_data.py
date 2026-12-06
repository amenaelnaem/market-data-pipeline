"""Generate a CSV dataset of synthetic trades for inspection or testing."""

import argparse
import csv
from pathlib import Path

from market_data_pipeline.synthetic import SyntheticDataConfig, generate_synthetic_records

CSV_FIELDS = ("trade_id", "timestamp", "symbol", "exchange", "price", "volume", "currency")


def main() -> None:
    """Parse command-line options and write generated records to CSV."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--records", type=int, default=20, help="number of records to generate")
    parser.add_argument("--seed", type=int, default=42, help="NumPy random seed")
    parser.add_argument(
        "--corruption-rate",
        type=float,
        default=0.4,
        help="fraction of records to corrupt (from 0 to 1)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/samples/sample_trades.csv"),
        help="path for the output CSV",
    )
    args = parser.parse_args()

    records = generate_synthetic_records(
        SyntheticDataConfig(
            record_count=args.records,
            seed=args.seed,
            corruption_rate=args.corruption_rate,
        )
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=CSV_FIELDS,
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        writer.writerows(records)

    print(f"Wrote {len(records)} synthetic records to {args.output}")


if __name__ == "__main__":
    main()
