import csv
import importlib.util
import runpy
import sys
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).parents[2] / "scripts/generate_synthetic_data.py"


def test_synthetic_cli_writes_requested_deterministic_csv(tmp_path, monkeypatch, capsys) -> None:
    output_path = tmp_path / "nested/trades.csv"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "generate_synthetic_data.py",
            "--records",
            "4",
            "--seed",
            "10",
            "--corruption-rate",
            "0",
            "--output",
            str(output_path),
        ],
    )

    runpy.run_path(str(SCRIPT_PATH), run_name="__main__")

    with output_path.open(newline="", encoding="utf-8") as csv_file:
        rows = list(csv.DictReader(csv_file))
    assert len(rows) == 4
    assert "Wrote 4 synthetic records" in capsys.readouterr().out


def test_synthetic_cli_reports_invalid_configuration(tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "generate_synthetic_data.py",
            "--records",
            "-1",
            "--output",
            str(tmp_path / "trades.csv"),
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        runpy.run_path(str(SCRIPT_PATH), run_name="__main__")

    assert exc_info.value.code == 2
    assert "record_count must be non-negative" in capsys.readouterr().err


def test_synthetic_cli_reports_output_path_errors(tmp_path, monkeypatch, capsys) -> None:
    blocking_file = tmp_path / "not-a-directory"
    blocking_file.write_text("blocker", encoding="utf-8")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "generate_synthetic_data.py",
            "--records",
            "1",
            "--output",
            str(blocking_file / "trades.csv"),
        ],
    )

    with pytest.raises(SystemExit) as exc_info:
        runpy.run_path(str(SCRIPT_PATH), run_name="__main__")

    assert exc_info.value.code == 2
    assert "generate-synthetic-data: error:" in capsys.readouterr().err


def test_synthetic_script_import_has_no_cli_side_effects(monkeypatch, capsys) -> None:
    monkeypatch.setattr(sys, "argv", ["generate_synthetic_data.py", "--invalid"])
    spec = importlib.util.spec_from_file_location("synthetic_data_script", SCRIPT_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)

    spec.loader.exec_module(module)

    assert callable(module.main)
    assert capsys.readouterr().out == ""
