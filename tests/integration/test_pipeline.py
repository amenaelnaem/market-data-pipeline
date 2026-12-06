import csv
import tempfile
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import market_data_pipeline.pipeline as pipeline_module
from market_data_pipeline.config import PipelineConfig
from market_data_pipeline.ingestion import InputFileError
from market_data_pipeline.models import TRADE_FIELDS
from market_data_pipeline.pipeline import run_pipeline
from market_data_pipeline.synthetic import SyntheticDataConfig, generate_synthetic_records

HEADERS = TRADE_FIELDS


def valid_row(
    trade_id: str = "T-1",
    *,
    symbol: str = "AAPL",
    price: str = "10.25",
) -> list[str]:
    return [
        trade_id,
        "2025-01-01T12:00:00+00:00",
        symbol,
        "NASDAQ",
        price,
        "12",
        "USD",
    ]


def write_csv(path, rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.writer(csv_file, lineterminator="\n")
        writer.writerow(HEADERS)
        writer.writerows(rows)


def pipeline_config(tmp_path, input_path, accepted_suffix=".csv", rejected_suffix=".csv"):
    return PipelineConfig(
        input_path=input_path,
        accepted_output_path=tmp_path / f"out/accepted{accepted_suffix}",
        rejected_output_path=tmp_path / f"out/rejected{rejected_suffix}",
    )


def test_pipeline_accounts_for_exact_conflicting_and_invalid_rows(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    exact_duplicate = valid_row(symbol=" aapl ")
    exact_duplicate[0] = " T-1 "
    conflicting_duplicate = valid_row(symbol="MSFT", price="11.00")
    conflicting_duplicate[0] = "T-1"
    negative_price = valid_row("T-2", price="-1")
    missing_volume = valid_row("T-3")
    missing_volume[5] = ""
    write_csv(
        input_path,
        [
            valid_row(),
            exact_duplicate,
            conflicting_duplicate,
            negative_price,
            missing_volume,
        ],
    )

    result = run_pipeline(pipeline_config(tmp_path, input_path))

    assert result.summary.total_input_records == 5
    assert result.summary.accepted_records == 1
    assert result.summary.rejected_records == 4
    assert result.summary.duplicates == 2
    assert result.summary.exact_duplicates == 1
    assert result.summary.conflicting_duplicates == 1
    assert result.summary.accepted_records + result.summary.rejected_records == 5
    assert [record.row_number for record in result.rejected] == [3, 4, 5, 6]
    assert "Exact duplicate" in result.rejected[0].rejection_reasons[0]
    assert "Conflicting duplicate" in result.rejected[1].rejection_reasons[0]
    assert any("price" in reason for reason in result.rejected[2].rejection_reasons)
    assert any("volume" in reason for reason in result.rejected[3].rejection_reasons)
    assert result.accepted_output_path.exists()
    assert result.rejected_output_path.exists()

    accepted_csv = pl.read_csv(result.accepted_output_path)
    rejected_csv = pl.read_csv(result.rejected_output_path)
    assert accepted_csv.height == 1
    assert rejected_csv.height == 4
    assert rejected_csv.get_column("row_number").to_list() == [3, 4, 5, 6]


def test_pipeline_exports_accepted_and_rejected_parquet(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [valid_row(), valid_row("T-2", price="0")])

    result = run_pipeline(
        pipeline_config(
            tmp_path,
            input_path,
            accepted_suffix=".parquet",
            rejected_suffix=".parquet",
        )
    )

    accepted = pl.read_parquet(result.accepted_output_path)
    rejected = pl.read_parquet(result.rejected_output_path)
    assert accepted.height == 1
    assert accepted.schema["price"] == pl.Decimal(precision=18, scale=4)
    assert rejected.height == 1
    assert rejected.get_column("row_number").to_list() == [3]
    assert "raw_price" in rejected.columns


def test_pipeline_handles_malformed_rows_and_keeps_later_rows(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [valid_row(), valid_row("T-2")[:-1], valid_row("T-3")])

    result = run_pipeline(pipeline_config(tmp_path, input_path))

    assert result.summary.total_input_records == 3
    assert result.summary.accepted_records == 2
    assert result.summary.rejected_records == 1
    assert result.rejected[0].row_number == 3
    assert "expected 7 columns, found 6" in result.rejected[0].rejection_reasons[0]


def test_pipeline_preserves_raw_and_normalized_values_for_rejections(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    source_row = [
        " T-9 ",
        "2025-01-01T12:00:00+00:00",
        " aapl ",
        " nasdaq ",
        " -1.20 ",
        " 00012 ",
        " usd ",
    ]
    write_csv(input_path, [source_row])

    result = run_pipeline(pipeline_config(tmp_path, input_path))

    rejection = result.rejected[0]
    assert rejection.raw_record["symbol"] == " aapl "
    assert rejection.raw_record["volume"] == " 00012 "
    assert rejection.normalized_record["symbol"] == "AAPL"
    assert rejection.normalized_record["volume"] == 12

    rejected_csv = pl.read_csv(
        result.rejected_output_path,
        schema_overrides={
            "volume": pl.String,
            "raw_volume": pl.String,
            "raw_price": pl.String,
        },
    )
    assert rejected_csv["symbol"].to_list() == ["AAPL"]
    assert rejected_csv["raw_symbol"].to_list() == [" aapl "]
    assert rejected_csv["volume"].to_list() == ["12"]
    assert rejected_csv["raw_volume"].to_list() == [" 00012 "]
    assert rejected_csv["raw_price"].to_list() == [" -1.20 "]


def test_pipeline_rejects_int64_overflow_and_out_of_range_prices_per_row(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    oversized_volume = valid_row("T-VOLUME")
    oversized_volume[5] = str(2**63)
    oversized_price = valid_row("T-PRICE", price="100000000000000")
    excessive_scale = valid_row("T-SCALE", price="1.00001")
    write_csv(input_path, [valid_row(), oversized_volume, oversized_price, excessive_scale])

    result = run_pipeline(pipeline_config(tmp_path, input_path))

    assert result.summary.total_input_records == 4
    assert result.summary.accepted_records == 1
    assert result.summary.rejected_records == 3
    assert any("volume" in reason for reason in result.rejected[0].rejection_reasons)
    assert any("price" in reason for reason in result.rejected[1].rejection_reasons)
    assert any("price" in reason for reason in result.rejected[2].rejection_reasons)
    rejected_export = pl.read_csv(
        result.rejected_output_path,
        schema_overrides={"volume": pl.String, "raw_volume": pl.String},
    )
    assert rejected_export["volume"][0] == str(2**63)
    assert rejected_export["raw_volume"][0] == str(2**63)
    assert result.accepted_output_path.exists()
    assert result.rejected_output_path.exists()


def test_pipeline_exports_max_int64_volume_as_int64(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    maximum_volume = 2**63 - 1
    boundary_row = valid_row()
    boundary_row[4] = "99999999999999.9999"
    boundary_row[5] = str(maximum_volume)
    write_csv(input_path, [boundary_row])

    result = run_pipeline(
        pipeline_config(
            tmp_path,
            input_path,
            accepted_suffix=".parquet",
            rejected_suffix=".parquet",
        )
    )

    accepted = pl.read_parquet(result.accepted_output_path)
    assert accepted.schema["volume"] == pl.Int64
    assert accepted["volume"].to_list() == [maximum_volume]
    assert accepted["price"].to_list() == [Decimal("99999999999999.9999")]


def test_pipeline_excludes_physically_blank_lines_from_reconciliation(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    input_path.write_text(
        ",".join(HEADERS) + "\n\n" + ",".join(valid_row()) + "\n",
        encoding="utf-8",
    )

    result = run_pipeline(pipeline_config(tmp_path, input_path))

    assert result.summary.total_input_records == 1
    assert result.summary.accepted_records == 1
    assert result.summary.rejected_records == 0
    assert result.accepted[0].trade_id == "T-1"


def test_pipeline_rejects_rows_with_extra_columns(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [[*valid_row(), "extra"]])

    result = run_pipeline(pipeline_config(tmp_path, input_path))

    assert result.summary.total_input_records == 1
    assert result.summary.accepted_records == 0
    assert result.summary.rejected_records == 1
    assert result.rejected[0].extra_values == ("extra",)


def test_pipeline_handles_empty_accepted_and_rejected_outputs(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [])

    result = run_pipeline(pipeline_config(tmp_path, input_path))

    assert result.summary.total_input_records == 0
    assert pl.read_csv(result.accepted_output_path).height == 0
    assert pl.read_csv(result.rejected_output_path).height == 0

    parquet_result = run_pipeline(
        pipeline_config(
            tmp_path / "parquet",
            input_path,
            accepted_suffix=".parquet",
            rejected_suffix=".parquet",
        )
    )
    parquet_accepted_schema = pl.read_parquet_schema(parquet_result.accepted_output_path)
    parquet_rejected = pl.read_parquet(parquet_result.rejected_output_path)
    assert parquet_accepted_schema["price"] == pl.Decimal(precision=18, scale=4)
    assert parquet_rejected.height == 0
    assert parquet_rejected.schema["raw_price"] == pl.String


def test_pipeline_rejects_empty_file_without_claiming_summary(tmp_path) -> None:
    input_path = tmp_path / "empty.csv"
    input_path.write_text("", encoding="utf-8")

    with pytest.raises(InputFileError, match="empty"):
        run_pipeline(pipeline_config(tmp_path, input_path))


def test_pipeline_output_failure_preserves_previous_outputs(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [valid_row()])
    accepted_path = tmp_path / "accepted.csv"
    rejected_parent = tmp_path / "not-a-directory"
    rejected_parent.write_text("blocker", encoding="utf-8")
    accepted_path.write_text("previous accepted output\n", encoding="utf-8")
    config = PipelineConfig(
        input_path=input_path,
        accepted_output_path=accepted_path,
        rejected_output_path=rejected_parent / "rejected.csv",
    )

    with pytest.raises(OSError):
        run_pipeline(config)

    assert accepted_path.read_text(encoding="utf-8") == "previous accepted output\n"
    assert not list(tmp_path.glob(".accepted.csv.*"))


def test_pipeline_rolls_back_if_second_output_replace_fails(tmp_path, monkeypatch) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [valid_row()])
    accepted_path = tmp_path / "accepted.csv"
    rejected_path = tmp_path / "rejected.csv"
    accepted_path.write_text("previous accepted output\n", encoding="utf-8")
    rejected_path.write_text("previous rejected output\n", encoding="utf-8")
    config = PipelineConfig(input_path, accepted_path, rejected_path)
    original_replace = pipeline_module.os.replace
    replace_calls = 0

    def fail_second_replace(source, destination):
        nonlocal replace_calls
        replace_calls += 1
        if replace_calls == 2:
            raise OSError("simulated output replacement failure")
        original_replace(source, destination)

    monkeypatch.setattr(pipeline_module.os, "replace", fail_second_replace)

    with pytest.raises(OSError, match="simulated"):
        run_pipeline(config)

    assert accepted_path.read_text(encoding="utf-8") == "previous accepted output\n"
    assert rejected_path.read_text(encoding="utf-8") == "previous rejected output\n"
    assert not list(tmp_path.glob(".*.backup"))
    assert not list(tmp_path.glob(".accepted.csv.*"))
    assert not list(tmp_path.glob(".rejected.csv.*"))


def test_pipeline_retains_backup_when_restoration_fails(tmp_path, monkeypatch) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [valid_row()])
    accepted_path = tmp_path / "accepted.csv"
    rejected_path = tmp_path / "rejected.csv"
    accepted_path.write_text("previous accepted output\n", encoding="utf-8")
    rejected_path.write_text("previous rejected output\n", encoding="utf-8")
    config = PipelineConfig(input_path, accepted_path, rejected_path)
    original_replace = pipeline_module.os.replace
    replace_calls = 0

    def fail_commit_and_first_restore(source, destination):
        nonlocal replace_calls
        replace_calls += 1
        if replace_calls in (2, 3):
            raise OSError("simulated replacement failure")
        original_replace(source, destination)

    monkeypatch.setattr(pipeline_module.os, "replace", fail_commit_and_first_restore)

    with pytest.raises(pipeline_module.OutputRollbackError, match="backup retained at") as exc_info:
        run_pipeline(config)

    retained_backup = exc_info.value.failures[0][1]
    assert retained_backup is not None
    assert retained_backup.exists()
    assert retained_backup.read_text(encoding="utf-8") == "previous accepted output\n"
    assert accepted_path.read_text(encoding="utf-8") != "previous accepted output\n"
    assert rejected_path.read_text(encoding="utf-8") == "previous rejected output\n"


def test_pipeline_removes_partial_output_if_replace_fails_without_previous_files(
    tmp_path, monkeypatch
) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [valid_row()])
    accepted_path = tmp_path / "accepted.csv"
    rejected_path = tmp_path / "rejected.csv"
    config = PipelineConfig(input_path, accepted_path, rejected_path)
    original_replace = pipeline_module.os.replace
    replace_calls = 0

    def fail_second_replace(source, destination):
        nonlocal replace_calls
        replace_calls += 1
        if replace_calls == 2:
            raise OSError("simulated output replacement failure")
        original_replace(source, destination)

    monkeypatch.setattr(pipeline_module.os, "replace", fail_second_replace)

    with pytest.raises(OSError, match="simulated"):
        run_pipeline(config)

    assert not accepted_path.exists()
    assert not rejected_path.exists()
    assert not list(tmp_path.glob(".accepted.csv.*"))
    assert not list(tmp_path.glob(".rejected.csv.*"))


def test_pipeline_interruption_during_staging_leaves_outputs_unchanged(
    tmp_path, monkeypatch
) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(input_path, [valid_row()])
    accepted_path = tmp_path / "accepted.csv"
    rejected_path = tmp_path / "rejected.csv"
    accepted_path.write_text("previous accepted output\n", encoding="utf-8")
    rejected_path.write_text("previous rejected output\n", encoding="utf-8")
    config = PipelineConfig(input_path, accepted_path, rejected_path)
    original_write_frame = pipeline_module._write_frame
    write_calls = 0

    def interrupt_second_write(frame, path):
        nonlocal write_calls
        write_calls += 1
        if write_calls == 2:
            raise KeyboardInterrupt
        original_write_frame(frame, path)

    monkeypatch.setattr(pipeline_module, "_write_frame", interrupt_second_write)

    with pytest.raises(KeyboardInterrupt):
        run_pipeline(config)

    assert accepted_path.read_text(encoding="utf-8") == "previous accepted output\n"
    assert rejected_path.read_text(encoding="utf-8") == "previous rejected output\n"
    assert not list(tmp_path.glob(".accepted.csv.*"))
    assert not list(tmp_path.glob(".rejected.csv.*"))


def test_pipeline_csv_and_parquet_exports_are_consistent(tmp_path) -> None:
    input_path = tmp_path / "input.csv"
    write_csv(
        input_path,
        [
            valid_row(price="10.2"),
            valid_row("T-2", price="10.2500"),
            valid_row("T-3", price="0"),
        ],
    )
    csv_result = run_pipeline(pipeline_config(tmp_path / "csv", input_path))
    parquet_result = run_pipeline(
        pipeline_config(
            tmp_path / "parquet",
            input_path,
            accepted_suffix=".parquet",
            rejected_suffix=".parquet",
        )
    )

    csv_accepted = pl.read_csv(
        csv_result.accepted_output_path,
        schema_overrides={"timestamp": pl.String, "price": pl.String, "volume": pl.String},
    ).select(
        "trade_id",
        pl.col("timestamp").str.to_datetime(time_zone="UTC"),
        "symbol",
        "exchange",
        pl.col("price").cast(pl.Decimal(precision=18, scale=4)),
        pl.col("volume").cast(pl.Int64),
        "currency",
    )
    parquet_accepted = pl.read_parquet(parquet_result.accepted_output_path)
    rejected_string_fields = (
        "rejection_reason",
        *TRADE_FIELDS,
        *(f"raw_{field}" for field in TRADE_FIELDS),
        "extra_values",
    )
    csv_rejected = pl.read_csv(
        csv_result.rejected_output_path,
        schema_overrides={
            "row_number": pl.UInt64,
            **{field: pl.String for field in rejected_string_fields},
        },
    )
    parquet_rejected = pl.read_parquet(parquet_result.rejected_output_path)

    assert parquet_accepted.schema["price"] == pl.Decimal(precision=18, scale=4)
    assert csv_accepted.equals(parquet_accepted)
    csv_price_strings = pl.read_csv(
        csv_result.accepted_output_path,
        schema_overrides={"price": pl.String},
    )["price"].to_list()
    assert [Decimal(price) for price in csv_price_strings] == parquet_accepted["price"].to_list()
    assert csv_rejected.equals(parquet_rejected)
    assert pl.read_csv(
        csv_result.rejected_output_path,
        schema_overrides={"raw_price": pl.String},
    )["raw_price"].to_list() == ["0"]


@settings(max_examples=12, deadline=None)
@given(
    record_count=st.integers(min_value=0, max_value=30),
    seed=st.integers(min_value=0, max_value=10_000),
    corruption_rate=st.floats(
        min_value=0,
        max_value=1,
        allow_nan=False,
        allow_infinity=False,
    ),
)
def test_pipeline_reconciles_generated_datasets(
    record_count: int, seed: int, corruption_rate: float
) -> None:
    with tempfile.TemporaryDirectory() as temporary_directory:
        tmp_path = Path(temporary_directory)
        config = SyntheticDataConfig(
            record_count=record_count,
            seed=seed,
            corruption_rate=corruption_rate,
        )
        generated = generate_synthetic_records(config)
        input_path = tmp_path / "generated.csv"
        with input_path.open("w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=HEADERS, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(generated)
        pipeline_config_for_run = PipelineConfig(
            input_path=input_path,
            accepted_output_path=tmp_path / "processed/accepted.csv",
            rejected_output_path=tmp_path / "processed/rejected.csv",
            log_level="CRITICAL",
        )

        result = run_pipeline(pipeline_config_for_run)

        assert result.summary.total_input_records == record_count
        assert (
            result.summary.total_input_records
            == result.summary.accepted_records + result.summary.rejected_records
        )
        assert result.summary.duplicates == (
            result.summary.exact_duplicates + result.summary.conflicting_duplicates
        )
        assert result.summary.duplicates <= result.summary.rejected_records
        assert len(result.accepted) == result.summary.accepted_records
        assert len(result.rejected) == result.summary.rejected_records

        repeated = run_pipeline(pipeline_config_for_run)
        assert result.accepted == repeated.accepted
        assert result.rejected == repeated.rejected
        assert result.summary == repeated.summary


def test_sample_pipeline_produces_expected_record_accounting(tmp_path) -> None:
    sample_path = tmp_path / "data/samples/sample_trades.csv"
    source_sample = Path(__file__).parents[2] / "data/samples/sample_trades.csv"
    sample_path.parent.mkdir(parents=True)
    sample_path.write_bytes(source_sample.read_bytes())

    result = run_pipeline(pipeline_config(tmp_path, sample_path))

    assert result.summary.total_input_records == 20
    assert result.summary.accepted_records == 12
    assert result.summary.rejected_records == 8
    assert result.summary.accepted_records + result.summary.rejected_records == 20
    assert result.summary.duplicates == 2
    assert len(result.accepted) == result.summary.accepted_records
    assert len(result.rejected) == result.summary.rejected_records
