import json
import logging
import runpy
import sys
from pathlib import Path

import pytest

from market_data_pipeline.cli import build_parser, main
from market_data_pipeline.config import PipelineConfig
from market_data_pipeline.logging_config import JsonFormatter, configure_json_logging


def test_config_rejects_same_output_path(tmp_path) -> None:
    output = tmp_path / "same.csv"

    with pytest.raises(ValueError, match="must be different"):
        PipelineConfig(
            input_path=tmp_path / "input.csv",
            accepted_output_path=output,
            rejected_output_path=output,
        )


def test_config_rejects_output_overwriting_input(tmp_path) -> None:
    input_path = tmp_path / "input.csv"

    with pytest.raises(ValueError, match="must not overwrite"):
        PipelineConfig(
            input_path=input_path,
            accepted_output_path=input_path,
            rejected_output_path=tmp_path / "rejected.csv",
        )


def test_config_rejects_unsupported_output_format(tmp_path) -> None:
    with pytest.raises(ValueError, match="Accepted output"):
        PipelineConfig(
            input_path=tmp_path / "input.csv",
            accepted_output_path=tmp_path / "accepted.json",
            rejected_output_path=tmp_path / "rejected.csv",
        )


def test_config_rejects_unsupported_rejected_output_format(tmp_path) -> None:
    with pytest.raises(ValueError, match="Rejected output"):
        PipelineConfig(
            input_path=tmp_path / "input.csv",
            accepted_output_path=tmp_path / "accepted.csv",
            rejected_output_path=tmp_path / "rejected.json",
        )


def test_config_rejects_unsupported_log_level(tmp_path) -> None:
    with pytest.raises(ValueError, match="Unsupported log level"):
        PipelineConfig(
            input_path=tmp_path / "input.csv",
            log_level="TRACE",
        )


def test_json_formatter_emits_selected_fields_without_raw_record_data() -> None:
    record = logging.LogRecord(
        "market_data_pipeline",
        logging.INFO,
        __file__,
        1,
        "Pipeline completed",
        (),
        None,
    )
    record.event = "pipeline_completed"
    record.accepted_records = 4
    record.raw_record = {"price": "secret-value"}

    payload = json.loads(JsonFormatter().format(record))

    assert payload["event"] == "pipeline_completed"
    assert payload["accepted_records"] == 4
    assert "raw_record" not in payload
    assert "secret-value" not in JsonFormatter().format(record)


def test_json_formatter_includes_exception_text() -> None:
    try:
        raise RuntimeError("controlled failure")
    except RuntimeError:
        record = logging.LogRecord(
            "market_data_pipeline",
            logging.ERROR,
            __file__,
            1,
            "Pipeline failed",
            (),
            sys.exc_info(),
        )

    formatted = JsonFormatter().format(record)

    assert "controlled failure" in json.loads(formatted)["exception"]


def test_json_logging_configures_package_handler() -> None:
    logger = configure_json_logging("DEBUG")

    assert logger.level == logging.DEBUG
    assert logger.handlers
    assert all(isinstance(handler.formatter, JsonFormatter) for handler in logger.handlers)


def test_json_logging_rejects_unknown_level() -> None:
    with pytest.raises(ValueError, match="Unsupported log level"):
        configure_json_logging("TRACE")


def test_cli_parser_exposes_paths_and_log_level() -> None:
    args = build_parser().parse_args(
        [
            "--input",
            "input.csv",
            "--accepted-output",
            "accepted.parquet",
            "--rejected-output",
            "rejected.csv",
            "--log-level",
            "DEBUG",
        ]
    )

    assert str(args.input) == "input.csv"
    assert str(args.accepted_output) == "accepted.parquet"
    assert args.log_level == "DEBUG"


def test_cli_runs_successfully_and_prints_summary(tmp_path, capsys) -> None:
    input_path = tmp_path / "input.csv"
    input_path.write_text(
        "trade_id,timestamp,symbol,exchange,price,volume,currency\n"
        "T-1,2025-01-01T12:00:00+00:00,AAPL,NASDAQ,10.25,12,USD\n",
        encoding="utf-8",
    )
    accepted_path = tmp_path / "accepted.csv"
    rejected_path = tmp_path / "rejected.csv"

    exit_code = main(
        [
            "--input",
            str(input_path),
            "--accepted-output",
            str(accepted_path),
            "--rejected-output",
            str(rejected_path),
        ]
    )

    assert exit_code == 0
    assert accepted_path.exists()
    assert rejected_path.exists()
    assert "1 accepted, 0 rejected" in capsys.readouterr().out


def test_cli_returns_two_for_invalid_output_extension(tmp_path, capsys) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "--input",
                str(tmp_path / "input.csv"),
                "--accepted-output",
                str(tmp_path / "accepted.json"),
                "--rejected-output",
                str(tmp_path / "rejected.csv"),
            ]
        )

    assert exc_info.value.code == 2
    assert "Accepted output" in capsys.readouterr().err


def test_cli_module_entrypoint_shows_help(monkeypatch, capsys) -> None:
    cli_path = Path(__file__).parents[2] / "src/market_data_pipeline/cli.py"
    monkeypatch.setattr(sys, "argv", ["market-data-pipeline", "--help"])

    with pytest.raises(SystemExit) as exc_info:
        runpy.run_path(str(cli_path), run_name="__main__")

    assert exc_info.value.code == 0
    assert "Validate and export synthetic market trade data" in capsys.readouterr().out


def test_cli_returns_two_for_missing_input(tmp_path, capsys) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "--input",
                str(tmp_path / "missing.csv"),
                "--accepted-output",
                str(tmp_path / "accepted.csv"),
                "--rejected-output",
                str(tmp_path / "rejected.csv"),
            ]
        )

    assert exc_info.value.code == 2
    assert "not found" in capsys.readouterr().err
