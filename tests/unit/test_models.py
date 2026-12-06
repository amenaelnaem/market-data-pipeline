from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from market_data_pipeline.models import (
    MAX_TRADE_VOLUME,
    PRICE_INTEGER_DIGITS,
    PRICE_PRECISION,
    PRICE_SCALE,
    TradeRecord,
)


def valid_trade_data() -> dict[str, object]:
    return {
        "trade_id": "trade-00000001",
        "timestamp": "2025-01-01T12:00:00+00:00",
        "symbol": "AAPL",
        "exchange": "NASDAQ",
        "price": "192.3400",
        "volume": 100,
        "currency": "USD",
    }


def test_trade_record_parses_price_as_decimal() -> None:
    trade = TradeRecord.model_validate(valid_trade_data())

    assert trade.price == Decimal("192.3400")
    assert isinstance(trade.price, Decimal)


def test_trade_record_enforces_documented_price_precision_and_scale() -> None:
    data = valid_trade_data()
    data["price"] = "99999999999999.9999"

    trade = TradeRecord.model_validate(data)

    assert trade.price == Decimal("99999999999999.9999")
    assert PRICE_PRECISION == 18
    assert PRICE_SCALE == 4
    assert PRICE_INTEGER_DIGITS == 14


@pytest.mark.parametrize(
    "price",
    [
        "100000000000000",
        "100000000000000.0000",
        "1.00001",
        "1e100",
        "1e-100",
    ],
)
def test_trade_record_rejects_price_outside_decimal_18_4(price: str) -> None:
    data = valid_trade_data()
    data["price"] = price

    with pytest.raises(ValidationError):
        TradeRecord.model_validate(data)


def test_trade_record_accepts_extra_trailing_zeroes_without_rounding() -> None:
    data = valid_trade_data()
    data["price"] = "1.23000"

    trade = TradeRecord.model_validate(data)

    assert trade.price == Decimal("1.23000")


def test_trade_record_normalizes_timestamp_to_utc() -> None:
    data = valid_trade_data()
    data["timestamp"] = "2025-01-01T14:00:00+02:00"

    trade = TradeRecord.model_validate(data)

    assert trade.timestamp == datetime(2025, 1, 1, 12, 0, tzinfo=UTC)
    assert trade.timestamp.utcoffset().total_seconds() == 0


def test_trade_record_rejects_naive_timestamp() -> None:
    data = valid_trade_data()
    data["timestamp"] = "2025-01-01T12:00:00"

    with pytest.raises(ValidationError):
        TradeRecord.model_validate(data)


@pytest.mark.parametrize("price", ["0", "-1", "not-a-price"])
def test_trade_record_rejects_non_positive_or_malformed_price(price: str) -> None:
    data = valid_trade_data()
    data["price"] = price

    with pytest.raises(ValidationError):
        TradeRecord.model_validate(data)


@pytest.mark.parametrize("volume", [0, -1, 1.5, "invalid"])
def test_trade_record_rejects_invalid_volume(volume: object) -> None:
    data = valid_trade_data()
    data["volume"] = volume

    with pytest.raises(ValidationError):
        TradeRecord.model_validate(data)


@pytest.mark.parametrize("volume", [MAX_TRADE_VOLUME + 1, 10**100])
def test_trade_record_rejects_volume_outside_int64(volume: int) -> None:
    data = valid_trade_data()
    data["volume"] = volume

    with pytest.raises(ValidationError):
        TradeRecord.model_validate(data)


def test_trade_record_accepts_maximum_int64_volume() -> None:
    data = valid_trade_data()
    data["volume"] = MAX_TRADE_VOLUME

    trade = TradeRecord.model_validate(data)

    assert trade.volume == MAX_TRADE_VOLUME


@pytest.mark.parametrize(
    "field",
    ["trade_id", "timestamp", "symbol", "exchange", "price", "volume", "currency"],
)
def test_trade_record_requires_every_field(field: str) -> None:
    data = valid_trade_data()
    del data[field]

    with pytest.raises(ValidationError):
        TradeRecord.model_validate(data)


def test_trade_record_rejects_unexpected_fields() -> None:
    data = valid_trade_data()
    data["unexpected"] = "value"

    with pytest.raises(ValidationError):
        TradeRecord.model_validate(data)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("symbol", "{'unexpected': 'object'}"),
        ("currency", "USDD"),
        ("currency", "1$D"),
    ],
)
def test_trade_record_rejects_malformed_market_codes(field: str, value: str) -> None:
    data = valid_trade_data()
    data[field] = value

    with pytest.raises(ValidationError):
        TradeRecord.model_validate(data)
