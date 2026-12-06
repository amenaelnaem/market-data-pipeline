"""Validated domain models for financial market records."""

from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

NonEmptyString = Annotated[str, Field(min_length=1)]
TickerSymbol = Annotated[
    str,
    Field(min_length=1, pattern=r"^[A-Za-z0-9][A-Za-z0-9._/-]*$"),
]
CurrencyCode = Annotated[str, Field(pattern=r"^[A-Za-z]{3}$")]

TRADE_FIELDS = (
    "trade_id",
    "timestamp",
    "symbol",
    "exchange",
    "price",
    "volume",
    "currency",
)


class TradeRecord(BaseModel):
    """A single trade with an aware timestamp normalized to UTC."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    trade_id: NonEmptyString
    timestamp: AwareDatetime
    symbol: TickerSymbol
    exchange: NonEmptyString
    price: Decimal = Field(gt=0, allow_inf_nan=False)
    volume: int = Field(gt=0, strict=True)
    currency: CurrencyCode

    @field_validator("timestamp")
    @classmethod
    def normalize_timestamp_to_utc(cls, value: datetime) -> datetime:
        """Convert an aware timestamp to UTC; naive timestamps are rejected by Pydantic."""
        return value.astimezone(UTC)
