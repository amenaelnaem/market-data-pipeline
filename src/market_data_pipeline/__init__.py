"""Foundational models and synthetic data tools for market records."""

from market_data_pipeline.models import TradeRecord
from market_data_pipeline.pipeline import PipelineResult, ProcessingSummary, run_pipeline
from market_data_pipeline.synthetic import (
    CorruptionType,
    SyntheticDataConfig,
    generate_synthetic_records,
)

__all__ = [
    "CorruptionType",
    "PipelineResult",
    "ProcessingSummary",
    "SyntheticDataConfig",
    "TradeRecord",
    "generate_synthetic_records",
    "run_pipeline",
]
