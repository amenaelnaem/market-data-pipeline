import pytest

import benchmarks.benchmark_pipeline as benchmark_module
from benchmarks.benchmark_pipeline import run_benchmarks


@pytest.mark.parametrize(
    ("sizes", "runs", "message"),
    [
        ((10_000,), 4, "at least five measured runs"),
        ((0,), 5, "sizes must be positive"),
        ((), 5, "sizes must be positive"),
    ],
)
def test_benchmark_rejects_invalid_run_configuration(
    tmp_path, sizes: tuple[int, ...], runs: int, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        run_benchmarks(
            sizes=sizes,
            measured_runs=runs,
            seed=42,
            results_path=tmp_path / "results.json",
            data_dir=tmp_path / "datasets",
            output_dir=tmp_path / "outputs",
            profile_size=10_000,
        )


def test_benchmark_skips_large_inputs_when_available_memory_is_unknown(
    tmp_path, monkeypatch, capsys
) -> None:
    monkeypatch.setattr(
        benchmark_module,
        "_environment",
        lambda: {"available_ram_at_start_bytes": None},
    )

    results = run_benchmarks(
        sizes=(500_000,),
        measured_runs=5,
        seed=42,
        results_path=tmp_path / "results.json",
        data_dir=tmp_path / "datasets",
        output_dir=tmp_path / "outputs",
        profile_size=10_000,
    )

    assert results["results"][0]["status"] == "skipped"
    assert "could not be measured" in results["results"][0]["reason"]
    assert not list((tmp_path / "datasets").glob("*"))
    assert "Skipping 500,000 records" in capsys.readouterr().out


def test_benchmark_skips_large_inputs_above_safe_memory_budget(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(
        benchmark_module,
        "_environment",
        lambda: {"available_ram_at_start_bytes": 1_000_000_000},
    )

    results = run_benchmarks(
        sizes=(500_000,),
        measured_runs=5,
        seed=42,
        results_path=tmp_path / "results.json",
        data_dir=tmp_path / "datasets",
        output_dir=tmp_path / "outputs",
        profile_size=10_000,
    )

    assert results["results"][0]["status"] == "skipped"
    assert results["results"][0]["estimated_peak_rss_bytes"] > 700_000_000
    assert not list((tmp_path / "datasets").glob("*"))
