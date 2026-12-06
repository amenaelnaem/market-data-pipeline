import csv
from pathlib import Path

import pytest

from market_data_pipeline.ingestion import InputFileError, ingest_csv
from market_data_pipeline.models import TRADE_FIELDS

TRADE_HEADERS = TRADE_FIELDS


def write_rows(path, rows: list[list[str]], headers: tuple[str, ...] = TRADE_HEADERS) -> None:
    with path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.writer(csv_file, lineterminator="\n")
        writer.writerow(headers)
        writer.writerows(rows)


def test_ingestion_preserves_source_row_numbers_and_header_order(tmp_path) -> None:
    path = tmp_path / "trades.csv"
    headers = ("symbol", "timestamp", "exchange", "price", "volume", "currency", "trade_id")
    values = ["AAPL", "2025-01-01T12:00:00+00:00", "NASDAQ", "190", "10", "USD", "T-1"]
    write_rows(path, [values], headers)

    rows = ingest_csv(path)

    assert len(rows) == 1
    assert rows[0].row_number == 2
    assert rows[0].values["trade_id"] == "T-1"
    assert rows[0].values["symbol"] == "AAPL"


def test_ingestion_handles_utf8_bom_and_multiline_record_numbers(tmp_path) -> None:
    path = tmp_path / "unicode.csv"
    first = ["T-1", "2025-01-01T12:00:00+00:00", "AAPL", '"Tokyo\nExchange"', "10", "1", "USD"]
    second = ["T-2", "2025-01-01T12:00:00+00:00", "MSFT", "NYSE", "10", "1", "USD"]
    path.write_text(
        "\ufeff"
        + ",".join(TRADE_HEADERS)
        + "\n"
        + ",".join(first)
        + "\n"
        + ",".join(second)
        + "\n",
        encoding="utf-8",
    )

    rows = ingest_csv(path)

    assert [row.row_number for row in rows] == [2, 4]
    assert rows[0].values["exchange"] == "Tokyo\nExchange"
    assert rows[1].values["trade_id"] == "T-2"


def test_ingestion_captures_short_and_long_rows(tmp_path) -> None:
    path = tmp_path / "trades.csv"
    write_rows(path, [["T-1"], ["T-2", "ts", "AAPL", "NYSE", "10", "1", "USD", "extra"]])

    rows = ingest_csv(path)

    assert [row.row_number for row in rows] == [2, 3]
    assert "expected 7 columns, found 1" in rows[0].error
    assert rows[0].values["timestamp"] is None
    assert rows[1].extra_values == ("extra",)
    assert "expected 7 columns, found 8" in rows[1].error


@pytest.mark.parametrize(
    "headers",
    [
        ("trade_id", "timestamp"),
        (*TRADE_HEADERS[:-1], "extra"),
        (*TRADE_HEADERS[:-1], "volume"),
    ],
)
def test_ingestion_rejects_incorrect_headers(tmp_path, headers) -> None:
    path = tmp_path / "trades.csv"
    write_rows(path, [], headers)

    with pytest.raises(InputFileError, match="Incorrect CSV headers"):
        ingest_csv(path)


def test_ingestion_rejects_empty_file(tmp_path) -> None:
    path = tmp_path / "empty.csv"
    path.write_text("", encoding="utf-8")

    with pytest.raises(InputFileError, match="empty"):
        ingest_csv(path)


def test_ingestion_rejects_unrecoverable_csv_syntax(tmp_path) -> None:
    path = tmp_path / "malformed.csv"
    path.write_text(
        ",".join(TRADE_HEADERS) + '\nT-1,"unterminated\n',
        encoding="utf-8",
    )

    with pytest.raises(InputFileError, match="Malformed CSV syntax"):
        ingest_csv(path)


def test_ingestion_rejects_malformed_csv_header_syntax(tmp_path) -> None:
    path = tmp_path / "bad-header.csv"
    path.write_text(
        '"trade_id"unexpected,timestamp,symbol,exchange,price,volume,currency\n',
        encoding="utf-8",
    )

    with pytest.raises(InputFileError, match="Malformed CSV header"):
        ingest_csv(path)


def test_ingestion_reports_corrupted_utf8_header(tmp_path) -> None:
    path = tmp_path / "corrupted.csv"
    path.write_bytes(b"\xff")

    with pytest.raises(InputFileError, match="decode input CSV"):
        ingest_csv(path)


def test_ingestion_reports_corrupted_utf8_data(tmp_path) -> None:
    path = tmp_path / "corrupted.csv"
    valid_row = b"T-1,2025-01-01T12:00:00+00:00,AAPL,NYSE,10,1,USD"
    content = b"\xef\xbb\xbf" + ",".join(TRADE_HEADERS).encode() + b"\n"
    content += (valid_row + b"\n") * 300 + b"\xff\n"
    path.write_bytes(content)

    with pytest.raises(InputFileError, match="decode input CSV"):
        ingest_csv(path)


def test_ingestion_reports_permission_error(tmp_path, monkeypatch) -> None:
    path = tmp_path / "unreadable.csv"
    original_open = Path.open

    def deny_open(candidate, *args, **kwargs):
        if candidate == path:
            raise PermissionError("permission denied")
        return original_open(candidate, *args, **kwargs)

    monkeypatch.setattr(Path, "open", deny_open)

    with pytest.raises(InputFileError, match="Unable to open"):
        ingest_csv(path)


def test_ingestion_reports_missing_file(tmp_path) -> None:
    with pytest.raises(InputFileError, match="not found"):
        ingest_csv(tmp_path / "missing.csv")


def test_ingestion_flags_malformed_column_count_without_losing_rows(tmp_path) -> None:
    path = tmp_path / "trades.csv"
    valid = ["T-1", "2025-01-01T12:00:00+00:00", "AAPL", "NYSE", "10", "1", "USD"]
    write_rows(path, [valid, [*valid[:-1]], valid])

    rows = ingest_csv(path)

    assert [row.row_number for row in rows] == [2, 3, 4]
    assert rows[0].error is None
    assert rows[1].error is not None
    assert rows[2].error is None


def test_ingestion_skips_blank_lines_without_renumbering_later_rows(tmp_path) -> None:
    path = tmp_path / "trades.csv"
    valid = ["T-1", "2025-01-01T12:00:00+00:00", "AAPL", "NYSE", "10", "1", "USD"]
    path.write_text(",".join(TRADE_HEADERS) + "\n\n" + ",".join(valid) + "\n", encoding="utf-8")

    rows = ingest_csv(path)

    assert len(rows) == 1
    assert rows[0].row_number == 3
