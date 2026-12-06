"""Pydantic validation adapter with concise, input-safe rejection reasons."""

from collections.abc import Mapping
from dataclasses import dataclass

from pydantic import ValidationError

from market_data_pipeline.models import TradeRecord


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Validated trade or the reasons it was rejected."""

    record: TradeRecord | None
    rejection_reasons: tuple[str, ...] = ()


def validate_trade_record(values: Mapping[str, object]) -> ValidationResult:
    """Validate one cleaned row with the canonical Pydantic model."""
    try:
        return ValidationResult(record=TradeRecord.model_validate(values))
    except ValidationError as exc:
        reasons = tuple(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in exc.errors(include_input=False)
        )
        return ValidationResult(record=None, rejection_reasons=reasons)
