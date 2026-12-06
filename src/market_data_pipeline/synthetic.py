"""Reproducible synthetic trade data generation for development and tests."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

import numpy as np


class CorruptionType(StrEnum):
    """Kinds of deliberate data quality defects to inject."""

    MISSING_FIELD = "missing_field"
    DUPLICATE_TRADE_ID = "duplicate_trade_id"
    NEGATIVE_PRICE = "negative_price"
    INVALID_TIMESTAMP = "invalid_timestamp"
    INVALID_VOLUME = "invalid_volume"
    MALFORMED_VALUE = "malformed_value"


@dataclass(frozen=True, slots=True)
class SyntheticDataConfig:
    """Options for generating a deterministic collection of synthetic trades."""

    record_count: int = 100_000
    seed: int = 42
    corruption_rate: float = 0.1
    corruption_types: tuple[CorruptionType, ...] = tuple(CorruptionType)

    def __post_init__(self) -> None:
        if self.record_count < 0:
            raise ValueError("record_count must be non-negative")
        if not 0 <= self.corruption_rate <= 1:
            raise ValueError("corruption_rate must be between 0 and 1")
        if any(not isinstance(item, CorruptionType) for item in self.corruption_types):
            raise ValueError("corruption_types must contain CorruptionType values")
        if self.corruption_rate > 0 and not self.corruption_types:
            raise ValueError("corruption_types cannot be empty when corruption is enabled")
        if (
            self.record_count == 1
            and self.corruption_rate > 0
            and self.corruption_types[0] is CorruptionType.DUPLICATE_TRADE_ID
        ):
            raise ValueError("at least two records are needed to inject a duplicate trade ID")


def generate_synthetic_records(
    config: SyntheticDataConfig = SyntheticDataConfig(),
) -> list[dict[str, object]]:
    """Generate synthetic trades and optionally inject configured data quality defects."""
    rng = np.random.default_rng(config.seed)
    records = [_create_valid_record(index, rng) for index in range(config.record_count)]

    corruption_count = min(
        config.record_count,
        int(np.ceil(config.record_count * config.corruption_rate)),
    )
    if corruption_count == 0:
        return records

    selected_indices = rng.permutation(config.record_count)[:corruption_count]
    for position, raw_index in enumerate(selected_indices):
        corruption = config.corruption_types[position % len(config.corruption_types)]
        _apply_corruption(records, int(raw_index), corruption, rng)

    return records


def _create_valid_record(index: int, rng: np.random.Generator) -> dict[str, object]:
    """Create one otherwise valid trade record."""
    symbols = ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL")
    exchanges = ("NASDAQ", "NYSE")
    currencies = ("USD", "EUR", "GBP")
    timestamp = datetime(2025, 1, 1, tzinfo=UTC) + timedelta(
        seconds=int(rng.integers(0, 365 * 24 * 60 * 60))
    )

    return {
        "trade_id": f"trade-{index:08d}",
        "timestamp": timestamp.isoformat(),
        "symbol": str(rng.choice(symbols)),
        "exchange": str(rng.choice(exchanges)),
        "price": f"{rng.uniform(1, 1_000):.4f}",
        "volume": int(rng.integers(1, 100_001)),
        "currency": str(rng.choice(currencies)),
    }


def _apply_corruption(
    records: list[dict[str, object]],
    index: int,
    corruption: CorruptionType,
    rng: np.random.Generator,
) -> None:
    """Apply one deliberate defect to a generated trade."""
    record = records[index]

    if corruption is CorruptionType.MISSING_FIELD:
        field = str(
            rng.choice(
                ("trade_id", "timestamp", "symbol", "exchange", "price", "volume", "currency")
            )
        )
        del record[field]
    elif corruption is CorruptionType.DUPLICATE_TRADE_ID:
        if len(records) < 2:
            raise ValueError("at least two records are needed to inject a duplicate trade ID")
        other_index = (index + 1) % len(records)
        other_id = records[other_index].get("trade_id")
        if other_id is None:
            other_id = next(
                (
                    candidate.get("trade_id")
                    for candidate_index, candidate in enumerate(records)
                    if candidate_index != index and candidate.get("trade_id") is not None
                ),
                f"trade-duplicate-{index}",
            )
            records[other_index]["trade_id"] = other_id
        record["trade_id"] = other_id
    elif corruption is CorruptionType.NEGATIVE_PRICE:
        record["price"] = f"-{record['price']}"
    elif corruption is CorruptionType.INVALID_TIMESTAMP:
        record["timestamp"] = "not-a-timestamp"
    elif corruption is CorruptionType.INVALID_VOLUME:
        record["volume"] = 1.5
    elif corruption is CorruptionType.MALFORMED_VALUE:
        record["symbol"] = {"unexpected": "object"}
