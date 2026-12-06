"""End-to-end CSV market data pipeline orchestration and exports."""

import logging
import os
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from market_data_pipeline.cleaning import clean_records
from market_data_pipeline.config import PipelineConfig
from market_data_pipeline.ingestion import IngestedRow, ingest_csv
from market_data_pipeline.logging_config import configure_json_logging
from market_data_pipeline.models import (
    PRICE_PRECISION,
    PRICE_SCALE,
    TRADE_FIELDS,
    TradeRecord,
)
from market_data_pipeline.validation import validate_trade_record

logger = logging.getLogger("market_data_pipeline")


@dataclass(frozen=True, slots=True)
class RejectedRecord:
    """A rejected source row with original/normalized values and explanation."""

    row_number: int
    raw_record: dict[str, object]
    normalized_record: dict[str, object]
    rejection_reasons: tuple[str, ...]
    extra_values: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ProcessingSummary:
    """Counts for one complete input-file run."""

    total_input_records: int
    accepted_records: int
    rejected_records: int
    duplicates: int
    exact_duplicates: int
    conflicting_duplicates: int


@dataclass(frozen=True, slots=True)
class PipelineResult:
    """Accepted/rejected rows, summary, and output locations."""

    accepted: tuple[TradeRecord, ...]
    rejected: tuple[RejectedRecord, ...]
    summary: ProcessingSummary
    accepted_output_path: Path
    rejected_output_path: Path


@dataclass(frozen=True, slots=True)
class _SeenTrade:
    record: TradeRecord
    row_number: int


class OutputRollbackError(RuntimeError):
    """Raised when an output rollback fails; recoverable backups are retained."""

    def __init__(
        self,
        failures: tuple[tuple[Path, Path | None, OSError], ...],
    ) -> None:
        self.failures = failures
        details = "; ".join(
            f"{output_path}: {error}"
            + (f" (backup retained at {backup_path})" if backup_path else "")
            for output_path, backup_path, error in failures
        )
        super().__init__(f"Output rollback failed: {details}")


def run_pipeline(config: PipelineConfig | None = None) -> PipelineResult:
    """Read, normalize, validate, deduplicate, summarize, and export one CSV."""
    config = config or PipelineConfig()
    configure_json_logging(config.log_level)
    logger.info(
        "Pipeline started",
        extra={"event": "pipeline_started", "input_path": str(config.input_path)},
    )
    try:
        result = _process_rows(config)
        _write_outputs(result.accepted, result.rejected, config)
    except KeyboardInterrupt:
        logger.warning(
            "Pipeline interrupted",
            extra={"event": "pipeline_interrupted", "input_path": str(config.input_path)},
        )
        raise
    except Exception:
        logger.exception(
            "Pipeline failed",
            extra={"event": "pipeline_failed", "input_path": str(config.input_path)},
        )
        raise

    logger.info(
        "Pipeline completed",
        extra={
            "event": "pipeline_completed",
            "input_path": str(config.input_path),
            "accepted_output_path": str(config.accepted_output_path),
            "rejected_output_path": str(config.rejected_output_path),
            "total_input_records": result.summary.total_input_records,
            "accepted_records": result.summary.accepted_records,
            "rejected_records": result.summary.rejected_records,
            "duplicates": result.summary.duplicates,
            "exact_duplicates": result.summary.exact_duplicates,
            "conflicting_duplicates": result.summary.conflicting_duplicates,
        },
    )
    return result


def _process_rows(config: PipelineConfig) -> PipelineResult:
    rows = clean_records(ingest_csv(config.input_path))
    accepted: list[TradeRecord] = []
    rejected: list[RejectedRecord] = []
    seen_by_id: dict[str, _SeenTrade] = {}
    duplicates = 0
    exact_duplicates = 0
    conflicting_duplicates = 0

    for row in rows:
        if row.error is not None:
            rejected.append(_reject(row, (row.error,)))
            continue

        validation = validate_trade_record(row.values)
        record = validation.record
        if record is None:
            rejected.append(_reject(row, validation.rejection_reasons))
            continue

        previous = seen_by_id.get(record.trade_id)
        if previous is None:
            seen_by_id[record.trade_id] = _SeenTrade(record, row.row_number)
            accepted.append(record)
            continue

        duplicates += 1
        if record == previous.record:
            exact_duplicates += 1
            reason = f"Exact duplicate of trade_id first accepted on row {previous.row_number}"
        else:
            conflicting_duplicates += 1
            reason = f"Conflicting duplicate trade_id first accepted on row {previous.row_number}"
        rejected.append(_reject(row, (reason,), _normalized_trade_values(record)))

    summary = ProcessingSummary(
        total_input_records=len(rows),
        accepted_records=len(accepted),
        rejected_records=len(rejected),
        duplicates=duplicates,
        exact_duplicates=exact_duplicates,
        conflicting_duplicates=conflicting_duplicates,
    )
    if summary.accepted_records + summary.rejected_records != summary.total_input_records:
        raise RuntimeError("Pipeline accounting invariant failed")
    if summary.duplicates != summary.exact_duplicates + summary.conflicting_duplicates:
        raise RuntimeError("Duplicate accounting invariant failed")

    return PipelineResult(
        accepted=tuple(accepted),
        rejected=tuple(rejected),
        summary=summary,
        accepted_output_path=config.accepted_output_path,
        rejected_output_path=config.rejected_output_path,
    )


def _reject(
    row: IngestedRow,
    reasons: tuple[str, ...],
    normalized_record: dict[str, object] | None = None,
) -> RejectedRecord:
    return RejectedRecord(
        row_number=row.row_number,
        raw_record=dict(row.original_values or row.values),
        normalized_record=dict(normalized_record or row.values),
        rejection_reasons=reasons,
        extra_values=row.extra_values,
    )


def _normalized_trade_values(record: TradeRecord) -> dict[str, object]:
    return {
        "trade_id": record.trade_id,
        "timestamp": record.timestamp.isoformat(),
        "symbol": record.symbol,
        "exchange": record.exchange,
        "price": format(record.price, "f"),
        "volume": str(record.volume),
        "currency": record.currency,
    }


def _write_outputs(
    accepted: tuple[TradeRecord, ...],
    rejected: tuple[RejectedRecord, ...],
    config: PipelineConfig,
) -> None:
    outputs = (
        (_accepted_frame(accepted), config.accepted_output_path),
        (_rejected_frame(rejected), config.rejected_output_path),
    )
    staged_paths: dict[Path, Path] = {}
    backup_paths: dict[Path, Path] = {}
    completed_backups: set[Path] = set()
    preserved_backups: set[Path] = set()
    try:
        for _, output_path in outputs:
            output_path.parent.mkdir(parents=True, exist_ok=True)
        for frame, output_path in outputs:
            staged_path = _temporary_path(output_path, output_path.suffix)
            staged_paths[output_path] = staged_path
            _write_frame(frame, staged_path)
        for _, output_path in outputs:
            if output_path.exists():
                backup_path = _temporary_path(output_path, ".backup")
                backup_paths[output_path] = backup_path
                shutil.copy2(output_path, backup_path)
                completed_backups.add(output_path)
        for _, output_path in outputs:
            os.replace(staged_paths[output_path], output_path)
    except BaseException as original_error:
        rollback_failures: list[tuple[Path, Path | None, OSError]] = []
        for _, output_path in outputs:
            existing_backup = backup_paths.get(output_path)
            if output_path in completed_backups and existing_backup is not None:
                try:
                    os.replace(existing_backup, output_path)
                except OSError as rollback_error:
                    retained_backup = existing_backup if existing_backup.exists() else None
                    if retained_backup is not None:
                        preserved_backups.add(retained_backup)
                    rollback_failures.append((output_path, retained_backup, rollback_error))
                else:
                    backup_paths.pop(output_path)
            elif output_path in staged_paths and not staged_paths[output_path].exists():
                try:
                    output_path.unlink(missing_ok=True)
                except OSError as rollback_error:
                    rollback_failures.append((output_path, None, rollback_error))
        if rollback_failures:
            raise OutputRollbackError(tuple(rollback_failures)) from original_error
        raise
    finally:
        temporary_paths = (*staged_paths.values(), *backup_paths.values())
        for temporary_path in temporary_paths:
            if temporary_path in preserved_backups:
                continue
            temporary_path.unlink(missing_ok=True)


def _accepted_schema() -> dict[str, Any]:
    return {
        "trade_id": pl.String,
        "timestamp": pl.Datetime(time_zone="UTC"),
        "symbol": pl.String,
        "exchange": pl.String,
        "price": pl.Decimal(precision=PRICE_PRECISION, scale=PRICE_SCALE),
        "volume": pl.Int64,
        "currency": pl.String,
    }


def _temporary_path(output_path: Path, suffix: str) -> Path:
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{output_path.name}.",
        suffix=suffix,
        dir=output_path.parent,
    )
    os.close(descriptor)
    return Path(temporary_name)


def _accepted_frame(records: tuple[TradeRecord, ...]) -> pl.DataFrame:
    if not records:
        return pl.DataFrame(schema=_accepted_schema())
    return pl.DataFrame(
        [record.model_dump() for record in records],
        schema=_accepted_schema(),
        strict=True,
    )


def _rejected_frame(records: tuple[RejectedRecord, ...]) -> pl.DataFrame:
    rows: list[dict[str, Any]] = []
    for record in records:
        row = {
            "row_number": record.row_number,
            "rejection_reason": "; ".join(record.rejection_reasons),
            "extra_values": ";".join(record.extra_values),
        }
        for field in TRADE_FIELDS:
            row[field] = _text_value(record.normalized_record.get(field))
            row[f"raw_{field}"] = _text_value(record.raw_record.get(field))
        rows.append(row)

    schema: dict[str, Any] = {
        "row_number": pl.UInt64,
        "rejection_reason": pl.String,
    }
    schema.update({field: pl.String for field in TRADE_FIELDS})
    schema.update({f"raw_{field}": pl.String for field in TRADE_FIELDS})
    schema["extra_values"] = pl.String
    return pl.DataFrame(rows, schema=schema, strict=False)


def _text_value(value: object) -> str | None:
    return None if value is None else str(value)


def _write_frame(frame: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix.lower() == ".csv":
        frame.write_csv(path, line_terminator="\n")
    elif path.suffix.lower() == ".parquet":
        frame.write_parquet(path)
    else:
        raise ValueError(f"Unsupported output file extension: {path.suffix}")
