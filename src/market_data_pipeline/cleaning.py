"""Vectorized normalization of the textual fields in ingested trade rows."""

import re
from collections.abc import Sequence
from typing import Any

import polars as pl

from market_data_pipeline.ingestion import IngestedRow
from market_data_pipeline.models import TRADE_FIELDS

UPPERCASE_FIELDS = ("symbol", "exchange", "currency")


def clean_records(rows: Sequence[IngestedRow]) -> list[IngestedRow]:
    """Trim text and uppercase ticker, exchange, and currency fields with Polars.

    Timestamp parsing and timezone conversion are performed by the Pydantic
    model during validation, avoiding a second parser with different rules.
    Rows with ingestion errors are preserved unchanged for rejection reporting.
    """
    cleanable_rows = [row for row in rows if row.error is None]
    if not cleanable_rows:
        return list(rows)

    schema: dict[str, Any] = {"row_number": pl.UInt64}
    schema.update({field: pl.String for field in TRADE_FIELDS})
    frame = pl.DataFrame(
        [
            {
                "row_number": row.row_number,
                **{field: row.values.get(field) for field in TRADE_FIELDS},
            }
            for row in cleanable_rows
        ],
        schema=schema,
        strict=False,
    )
    source_by_number = {row.row_number: row for row in cleanable_rows}
    frame = frame.with_columns(
        pl.col(field).str.strip_chars().alias(field) for field in TRADE_FIELDS
    )
    frame = frame.with_columns(
        pl.col(field).str.to_uppercase().alias(field) for field in UPPERCASE_FIELDS
    )

    cleaned_by_number: dict[int, IngestedRow] = {}
    for row in frame.iter_rows(named=True):
        row_number = int(row.pop("row_number"))
        source_row = source_by_number[row_number]
        volume = row["volume"]
        if isinstance(volume, str) and re.fullmatch(r"[+-]?[0-9]+", volume):
            row["volume"] = int(volume)
        cleaned_by_number[row_number] = IngestedRow(
            row_number=row_number,
            values={field: row[field] for field in TRADE_FIELDS},
            original_values=source_row.original_values or source_row.values,
        )

    return [cleaned_by_number.get(row.row_number, row) for row in rows]
