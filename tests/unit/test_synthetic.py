import numpy as np
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from market_data_pipeline.models import TradeRecord
from market_data_pipeline.synthetic import (
    CorruptionType,
    SyntheticDataConfig,
    _apply_corruption,
    generate_synthetic_records,
)


def test_generator_is_reproducible_for_same_seed() -> None:
    config = SyntheticDataConfig(record_count=50, seed=7, corruption_rate=0.2)

    assert generate_synthetic_records(config) == generate_synthetic_records(config)


@settings(max_examples=20)
@given(
    record_count=st.integers(min_value=0, max_value=100),
    seed=st.integers(min_value=0, max_value=100_000),
    corruption_rate=st.floats(
        min_value=0,
        max_value=1,
        allow_nan=False,
        allow_infinity=False,
    ),
)
def test_generator_is_reproducible_across_seeded_configurations(
    record_count: int, seed: int, corruption_rate: float
) -> None:
    config = SyntheticDataConfig(
        record_count=record_count,
        seed=seed,
        corruption_rate=corruption_rate,
    )

    assert generate_synthetic_records(config) == generate_synthetic_records(config)


def test_generator_creates_requested_record_count() -> None:
    records = generate_synthetic_records(SyntheticDataConfig(record_count=125, corruption_rate=0))

    assert len(records) == 125


def test_generator_can_create_only_model_valid_records() -> None:
    records = generate_synthetic_records(
        SyntheticDataConfig(record_count=100, seed=9, corruption_rate=0)
    )

    assert all(TradeRecord.model_validate(record) for record in records)


def test_generator_can_create_large_dataset() -> None:
    records = generate_synthetic_records(
        SyntheticDataConfig(record_count=100_000, seed=11, corruption_rate=0)
    )

    assert len(records) == 100_000


def test_generator_injects_each_corruption_type_when_requested() -> None:
    corruption_types = tuple(CorruptionType)
    records = generate_synthetic_records(
        SyntheticDataConfig(
            record_count=len(corruption_types),
            seed=13,
            corruption_rate=1,
            corruption_types=corruption_types,
        )
    )

    assert len(records) == len(corruption_types)
    invalid_count = 0
    for record in records:
        try:
            TradeRecord.model_validate(record)
        except ValidationError:
            invalid_count += 1

    trade_ids = [record["trade_id"] for record in records if "trade_id" in record]
    assert invalid_count == len(corruption_types) - 1
    assert len(trade_ids) > len(set(trade_ids))


@pytest.mark.parametrize(
    ("record_count", "corruption_rate"),
    [(-1, 0), (1, -0.1), (1, 1.1)],
)
def test_generator_rejects_invalid_configuration(record_count: int, corruption_rate: float) -> None:
    with pytest.raises(ValueError):
        SyntheticDataConfig(record_count=record_count, corruption_rate=corruption_rate)


def test_generator_requires_corruption_types_when_corrupting() -> None:
    with pytest.raises(ValueError, match="corruption_types"):
        SyntheticDataConfig(record_count=5, corruption_rate=0.5, corruption_types=())


def test_generator_rejects_duplicate_corruption_for_single_record() -> None:
    with pytest.raises(ValueError, match="at least two records"):
        SyntheticDataConfig(
            record_count=1,
            corruption_rate=1,
            corruption_types=(CorruptionType.DUPLICATE_TRADE_ID,),
        )


def test_generator_rejects_unknown_corruption_type() -> None:
    with pytest.raises(ValueError, match="CorruptionType"):
        SyntheticDataConfig(corruption_types=("invalid",))  # type: ignore[arg-type]


def test_duplicate_corruption_uses_a_stable_fallback_when_ids_are_missing() -> None:
    records: list[dict[str, object]] = [{}, {}]

    _apply_corruption(
        records,
        index=0,
        corruption=CorruptionType.DUPLICATE_TRADE_ID,
        rng=np.random.default_rng(42),
    )

    assert records[0]["trade_id"] == records[1]["trade_id"] == "trade-duplicate-0"


def test_duplicate_corruption_guard_rejects_single_record() -> None:
    with pytest.raises(ValueError, match="at least two records"):
        _apply_corruption(
            [{}],
            index=0,
            corruption=CorruptionType.DUPLICATE_TRADE_ID,
            rng=np.random.default_rng(42),
        )
