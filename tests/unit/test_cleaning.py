from market_data_pipeline.cleaning import clean_records
from market_data_pipeline.ingestion import IngestedRow


def test_cleaning_strips_text_and_normalizes_market_codes() -> None:
    row = IngestedRow(
        row_number=8,
        values={
            "trade_id": " T-8 ",
            "timestamp": " 2025-01-01T12:00:00+00:00 ",
            "symbol": " aapl ",
            "exchange": " nasdaq ",
            "price": " 10.50 ",
            "volume": " 12 ",
            "currency": " usd ",
        },
    )

    cleaned = clean_records([row])[0]

    assert cleaned.row_number == 8
    assert cleaned.values == {
        "trade_id": "T-8",
        "timestamp": "2025-01-01T12:00:00+00:00",
        "symbol": "AAPL",
        "exchange": "NASDAQ",
        "price": "10.50",
        "volume": 12,
        "currency": "USD",
    }


def test_cleaning_preserves_rows_with_ingestion_errors() -> None:
    row = IngestedRow(row_number=3, values={"trade_id": " T-3 "}, error="malformed")

    assert clean_records([row]) == [row]


def test_cleaning_preserves_row_order() -> None:
    rows = [
        IngestedRow(row_number=4, values={"symbol": " msft "}),
        IngestedRow(row_number=2, values={"symbol": " aapl "}),
    ]

    cleaned = clean_records(rows)

    assert [row.row_number for row in cleaned] == [4, 2]
    assert [row.values["symbol"] for row in cleaned] == ["MSFT", "AAPL"]


def test_cleaning_removes_unicode_whitespace() -> None:
    row = IngestedRow(
        row_number=2,
        values={
            "trade_id": "\u2003T-2\u00a0",
            "timestamp": "\u20032025-01-01T12:00:00+00:00\u00a0",
            "symbol": "\u2003aapl\u00a0",
            "exchange": "\u2003nasdaq\u00a0",
            "price": "\u200310.50\u00a0",
            "volume": "\u200312\u00a0",
            "currency": "\u2003usd\u00a0",
        },
    )

    cleaned = clean_records([row])[0]

    assert cleaned.values == {
        "trade_id": "T-2",
        "timestamp": "2025-01-01T12:00:00+00:00",
        "symbol": "AAPL",
        "exchange": "NASDAQ",
        "price": "10.50",
        "volume": 12,
        "currency": "USD",
    }
