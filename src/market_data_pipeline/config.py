"""Pipeline paths and processing configuration."""

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class PipelineConfig:
    """Input/output paths and logging settings for one pipeline run."""

    input_path: Path = Path("data/samples/sample_trades.csv")
    accepted_output_path: Path = Path("data/processed/accepted.csv")
    rejected_output_path: Path = Path("data/processed/rejected.csv")
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        accepted = self.accepted_output_path.resolve()
        rejected = self.rejected_output_path.resolve()
        source = self.input_path.resolve()
        if accepted == rejected:
            raise ValueError("Accepted and rejected output paths must be different")
        if source in (accepted, rejected):
            raise ValueError("Output paths must not overwrite the input file")
        if self.accepted_output_path.suffix.lower() not in {".csv", ".parquet"}:
            raise ValueError("Accepted output must use a .csv or .parquet extension")
        if self.rejected_output_path.suffix.lower() not in {".csv", ".parquet"}:
            raise ValueError("Rejected output must use a .csv or .parquet extension")
        if self.log_level.upper() not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"Unsupported log level: {self.log_level}")
