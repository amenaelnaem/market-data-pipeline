from decimal import Decimal

import pytest

from market_data_pipeline.validation import validate_trade_record


def valid_record() -> dict[str, object]:
    return {
        "trade_id": "T-1",
        "timestamp": "2025-01-01T12:00:00+00:00",
        "symbol": "AAPL",
        "exchange": "NASDAQ",
        "price": "10.50",
        "volume": 12,
        "currency": "USD",
    }


def test_validation_returns_canonical_trade_record() -> None:
    result = validate_trade_record(valid_record())

    assert result.record is not None
    assert result.record.volume == 12
    assert not result.rejection_reasons


@pytest.mark.parametrize("price", ["0", "-2", "NaN", "Infinity", "-Infinity"])
def test_validation_rejects_invalid_prices(price: str) -> None:
    data = valid_record()
    data["price"] = price

    result = validate_trade_record(data)

    assert result.record is None
    assert any("price" in reason for reason in result.rejection_reasons)


@pytest.mark.parametrize("volume", ["", "0", "-1", "1.5", "invalid"])
def test_validation_rejects_invalid_volumes(volume: str) -> None:
    data = valid_record()
    data["volume"] = volume

    result = validate_trade_record(data)

    assert result.record is None
    assert any("volume" in reason for reason in result.rejection_reasons)


def test_validation_rejects_missing_price_and_volume_without_defaults() -> None:
    data = valid_record()
    del data["price"]
    del data["volume"]

    result = validate_trade_record(data)

    assert result.record is None
    assert any("price" in reason for reason in result.rejection_reasons)
    assert any("volume" in reason for reason in result.rejection_reasons)


def test_validation_does_not_log_or_echo_raw_malformed_values() -> None:
    data = valid_record()
    data["price"] = Decimal("NaN")

    result = validate_trade_record(data)

    assert result.record is None
    assert all("NaN" not in reason for reason in result.rejection_reasons)
