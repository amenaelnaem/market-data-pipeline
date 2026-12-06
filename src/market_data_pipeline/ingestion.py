"""CSV ingestion with row-level error capture and source row traceability."""

import csv
from dataclasses import dataclass, field
from pathlib import Path

from market_data_pipeline.models import TRADE_FIELDS


class InputFileError(ValueError):
    """Raised when an input CSV cannot be read or its header is invalid."""


@dataclass(frozen=True, slots=True)
class IngestedRow:
    """One CSV data row, retaining its source line and any ingestion error."""

    row_number: int
    values: dict[str, object]
    error: str | None = None
    extra_values: tuple[str, ...] = ()
    original_values: dict[str, object] = field(default_factory=dict)


def ingest_csv(path: Path) -> list[IngestedRow]:
    """Read trade rows from CSV and preserve physical source line numbers."""
    try:
        csv_file = path.open("r", newline="", encoding="utf-8-sig")
    except FileNotFoundError as exc:
        raise InputFileError(f"Input CSV file not found: {path}") from exc
    except (OSError, UnicodeError) as exc:
        raise InputFileError(f"Unable to open input CSV file {path}: {exc}") from exc

    with csv_file:
        reader = csv.reader(csv_file, strict=True)
        try:
            raw_headers = next(reader)
        except StopIteration as exc:
            raise InputFileError(f"Input CSV file is empty: {path}") from exc
        except csv.Error as exc:
            raise InputFileError(f"Malformed CSV header in {path}: {exc}") from exc
        except UnicodeError as exc:
            raise InputFileError(f"Unable to decode input CSV {path}: {exc}") from exc

        headers = [header.strip() for header in raw_headers]
        if (
            len(headers) != len(TRADE_FIELDS)
            or len(set(headers)) != len(headers)
            or set(headers) != set(TRADE_FIELDS)
        ):
            expected = ", ".join(TRADE_FIELDS)
            raise InputFileError(f"Incorrect CSV headers in {path}; expected exactly: {expected}")

        rows: list[IngestedRow] = []
        while True:
            source_line = reader.line_num + 1
            try:
                values = next(reader)
            except StopIteration:
                break
            except csv.Error as exc:
                raise InputFileError(
                    f"Malformed CSV syntax at line {source_line} in {path}: {exc}"
                ) from exc
            except UnicodeError as exc:
                raise InputFileError(
                    f"Unable to decode input CSV at line {source_line} in {path}: {exc}"
                ) from exc

            if not values:
                continue

            row_values: dict[str, object] = {
                field: values[index] if index < len(values) else None
                for index, field in enumerate(headers)
            }
            extra_values = tuple(values[len(headers) :])
            error = None
            if len(values) != len(headers):
                error = f"Malformed row: expected {len(headers)} columns, found {len(values)}"
            rows.append(
                IngestedRow(
                    row_number=source_line,
                    values=row_values,
                    error=error,
                    extra_values=extra_values,
                    original_values=row_values.copy(),
                )
            )

    return rows
