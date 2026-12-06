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

PRICE_PRECISION = 18
PRICE_SCALE = 4
PRICE_INTEGER_DIGITS = PRICE_PRECISION - PRICE_SCALE
MAX_TRADE_VOLUME = 2**63 - 1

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
    """A trade with UTC time, DECIMAL(18, 4) price, and positive signed-64-bit volume."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    trade_id: NonEmptyString
    timestamp: AwareDatetime
    symbol: TickerSymbol
    exchange: NonEmptyString
    price: Decimal = Field(
        gt=0,
        max_digits=PRICE_PRECISION,
        decimal_places=PRICE_SCALE,
        allow_inf_nan=False,
        description=(
            f"Positive finite price with at most {PRICE_INTEGER_DIGITS} integer "
            f"and {PRICE_SCALE} fractional digits."
        ),
    )
    volume: int = Field(
        gt=0,
        le=MAX_TRADE_VOLUME,
        strict=True,
        description="Positive integer no greater than the signed 64-bit maximum.",
    )
    currency: CurrencyCode

    @field_validator("timestamp")
    @classmethod
    def normalize_timestamp_to_utc(cls, value: datetime) -> datetime:
        """Convert an aware timestamp to UTC; naive timestamps are rejected by Pydantic."""
        return value.astimezone(UTC)
