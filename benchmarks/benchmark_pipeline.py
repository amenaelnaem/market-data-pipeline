"""Reproducible, subprocess-isolated end-to-end market-data pipeline benchmark."""

from __future__ import annotations

import argparse
import cProfile
import io
import json
import platform
import pstats
import resource
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from market_data_pipeline.models import TRADE_FIELDS  # noqa: E402
from market_data_pipeline.synthetic import (  # noqa: E402
    CorruptionType,
    SyntheticDataConfig,
    generate_synthetic_records,
)

DEFAULT_SIZES = (10_000, 100_000, 500_000, 1_000_000)
DEFAULT_RUNS = 5
DEFAULT_SEED = 20_261_206
CORRUPTION_RATE = 0.10
CORRUPTION_TYPES = (
    CorruptionType.MISSING_FIELD,
    CorruptionType.MISSING_FIELD,
    CorruptionType.NEGATIVE_PRICE,
    CorruptionType.NEGATIVE_PRICE,
    CorruptionType.INVALID_TIMESTAMP,
    CorruptionType.INVALID_VOLUME,
    CorruptionType.INVALID_VOLUME,
    CorruptionType.MALFORMED_VALUE,
    CorruptionType.DUPLICATE_TRADE_ID,
    CorruptionType.DUPLICATE_TRADE_ID,
)
DEFAULT_RESULTS = ROOT / "benchmarks" / "results" / "benchmark_results.json"
DEFAULT_DATA_DIR = ROOT / "data" / "generated"
DEFAULT_OUTPUT_DIR = ROOT / "data" / "processed"


def _mac_memory() -> tuple[int | None, int | None]:
    """Return physical and currently available bytes on macOS, where measurable."""
    if platform.system() != "Darwin":
        return None, None
    try:
        physical = int(
            subprocess.check_output(
                ["sysctl", "-n", "hw.memsize"], text=True, stderr=subprocess.DEVNULL
            ).strip()
        )
        vm_stats = subprocess.check_output(["vm_stat"], text=True, stderr=subprocess.DEVNULL)
        page_size = 4096
        first_line = vm_stats.splitlines()[0]
        if "page size of" in first_line:
            page_size = int(first_line.split("page size of", 1)[1].split("bytes", 1)[0].strip())
        page_counts: dict[str, int] = {}
        for line in vm_stats.splitlines()[1:]:
            if ":" not in line:
                continue
            label, value = line.split(":", 1)
            digits = value.strip().rstrip(".")
            if digits.isdigit():
                page_counts[label.strip()] = int(digits)
        available_pages = sum(
            page_counts.get(label, 0)
            for label in (
                "Pages free",
                "Pages inactive",
                "Pages speculative",
                "Pages purgeable",
            )
        )
        return physical, available_pages * page_size
    except (OSError, ValueError, subprocess.SubprocessError):
        return None, None


def _environment() -> dict[str, Any]:
    """Collect reproducibility metadata without personal paths or identifiers."""
    physical_memory, available_memory = _mac_memory()
    versions: dict[str, str] = {}
    from importlib.metadata import PackageNotFoundError, version

    for package in ("numpy", "polars", "pydantic"):
        try:
            versions[package] = version(package)
        except PackageNotFoundError:
            versions[package] = "not-installed"

    try:
        git_commit = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        git_commit = "unavailable"

    return {
        "os": platform.platform(),
        "processor": _sysctl_cpu_brand() if platform.system() == "Darwin" else platform.processor(),
        "python": platform.python_version(),
        "physical_ram_bytes": physical_memory,
        "available_ram_at_start_bytes": available_memory,
        "dependencies": versions,
        "git_commit": git_commit,
    }


def _sysctl_cpu_brand() -> str:
    if platform.system() != "Darwin":
        return platform.machine()
    try:
        return subprocess.check_output(
            ["sysctl", "-n", "machdep.cpu.brand_string"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return platform.machine()


def _generate_csv(path: Path, size: int, seed: int) -> float:
    """Generate a deterministic benchmark CSV and return its generation duration."""
    path.parent.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    records = generate_synthetic_records(
        SyntheticDataConfig(
            record_count=size,
            seed=seed,
            corruption_rate=CORRUPTION_RATE,
            corruption_types=CORRUPTION_TYPES,
        )
    )
    import csv

    with path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=TRADE_FIELDS,
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        writer.writerows(records)
    del records
    return time.perf_counter() - started


def _peak_rss_bytes() -> int:
    """Return this worker process's peak resident memory in bytes."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(peak if sys.platform == "darwin" else peak * 1024)


def _worker(input_path: Path, accepted_path: Path, rejected_path: Path) -> dict[str, Any]:
    """Execute the full pipeline once and emit timing, memory, and reconciliation."""
    from market_data_pipeline.config import PipelineConfig
    from market_data_pipeline.pipeline import run_pipeline

    started = time.perf_counter()
    result = run_pipeline(
        PipelineConfig(
            input_path=input_path,
            accepted_output_path=accepted_path,
            rejected_output_path=rejected_path,
            log_level="CRITICAL",
        )
    )
    elapsed = time.perf_counter() - started
    summary = result.summary
    return {
        "elapsed_seconds": elapsed,
        "peak_rss_bytes": _peak_rss_bytes(),
        "total_input_records": summary.total_input_records,
        "accepted_records": summary.accepted_records,
        "rejected_records": summary.rejected_records,
        "duplicates": summary.duplicates,
        "exact_duplicates": summary.exact_duplicates,
        "conflicting_duplicates": summary.conflicting_duplicates,
        "reconciled": (
            summary.total_input_records == summary.accepted_records + summary.rejected_records
            and summary.duplicates <= summary.rejected_records
        ),
    }


def _invoke_worker(input_path: Path, accepted_path: Path, rejected_path: Path) -> dict[str, Any]:
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--worker",
        str(input_path),
        str(accepted_path),
        str(rejected_path),
    ]
    completed = subprocess.run(command, capture_output=True, text=True, check=False)
    if completed.returncode:
        raise RuntimeError(
            f"Pipeline worker failed with exit code {completed.returncode}: "
            f"{completed.stderr.strip() or completed.stdout.strip()}"
        )
    try:
        return cast(dict[str, Any], json.loads(completed.stdout))
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Pipeline worker returned invalid JSON: {completed.stdout!r}") from exc


def _profile_baseline(
    input_path: Path,
    accepted_path: Path,
    rejected_path: Path,
    profile_path: Path,
    top_functions: int = 25,
) -> str:
    """Profile one complete run in a subprocess and return cumulative hotspots."""
    from market_data_pipeline.config import PipelineConfig
    from market_data_pipeline.pipeline import run_pipeline

    profile = cProfile.Profile()
    profile.enable()
    run_pipeline(
        PipelineConfig(
            input_path=input_path,
            accepted_output_path=accepted_path,
            rejected_output_path=rejected_path,
            log_level="CRITICAL",
        )
    )
    profile.disable()
    profile_path.parent.mkdir(parents=True, exist_ok=True)
    profile.dump_stats(profile_path)
    stream = io.StringIO()
    pstats.Stats(profile, stream=stream).strip_dirs().sort_stats("cumulative").print_stats(
        top_functions
    )
    return stream.getvalue()


def _worker_main(arguments: list[str]) -> int:
    payload = _worker(Path(arguments[0]), Path(arguments[1]), Path(arguments[2]))
    print(json.dumps(payload, separators=(",", ":")))
    return 0


def _relative(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(ROOT))
    except ValueError:
        return path.name


def run_benchmarks(
    sizes: tuple[int, ...],
    measured_runs: int,
    seed: int,
    results_path: Path,
    data_dir: Path,
    output_dir: Path,
    profile_size: int,
) -> dict[str, Any]:
    if not sizes or any(size <= 0 for size in sizes):
        raise ValueError("All benchmark sizes must be positive")
    if measured_runs < 5:
        raise ValueError("Use at least five measured runs per dataset size")

    initial_environment = _environment()
    initial_available = initial_environment["available_ram_at_start_bytes"]
    results: dict[str, Any] = {
        "schema_version": 1,
        "created_utc": datetime.now(UTC).isoformat(),
        "methodology": {
            "measurement_stage": "baseline_before_pipeline_optimization",
            "warmup_runs_per_size": 1,
            "measured_runs_per_size": measured_runs,
            "random_seed": seed,
            "corruption_rate": CORRUPTION_RATE,
            "corruption_mix": {
                "missing_fields": "2% of records, approximate",
                "negative_prices": "2% of records, approximate",
                "invalid_timestamps": "1% of records, approximate",
                "invalid_volumes": "2% of records, approximate",
                "malformed_symbols": "1% of records, approximate",
                "duplicate_identifiers": "2% of records, approximate",
            },
            "timed_scope": (
                "One fresh subprocess per run; time covers run_pipeline from call entry "
                "through accepted and rejected output writes. Imports, interpreter startup, "
                "synthetic generation, and CSV fixture creation are excluded."
            ),
            "memory_scope": (
                "Worker process peak RSS via resource.getrusage(RUSAGE_SELF), including import "
                "and pipeline allocations; memory is per run, not the parent generator."
            ),
            "available_ram_at_start_bytes": initial_available,
        },
        "environment": initial_environment,
        "results": [],
        "profile": None,
    }

    for size in sizes:
        estimated_bytes = 128 * 1024**2 + size * 4096
        memory_unavailable = initial_available is None and size >= 500_000
        exceeds_safe_budget = (
            initial_available is not None and estimated_bytes > initial_available * 0.7
        )
        if memory_unavailable or exceeds_safe_budget:
            if initial_available is None:
                reason = "Available RAM could not be measured; large benchmark was not started."
                safe_budget = None
            else:
                reason = (
                    f"Conservative projected pipeline peak RSS {estimated_bytes} bytes "
                    f"exceeds 70% of available RAM ({initial_available} bytes). "
                    "Projection is based on measured 10k/100k baseline scaling with a "
                    "safety margin; no dataset or pipeline process was started."
                )
                safe_budget = int(initial_available * 0.7)
            print(
                f"Skipping {size:,} records: projected peak RSS "
                f"{estimated_bytes / 1024**3:.2f} GiB; {reason}"
            )
            results["results"].append(
                {
                    "records_requested": size,
                    "status": "skipped",
                    "reason": reason,
                    "estimated_peak_rss_bytes": estimated_bytes,
                    "available_ram_at_start_bytes": initial_available,
                    "safe_memory_budget_bytes": safe_budget,
                }
            )
            continue

        dataset_path = data_dir / f"benchmark_trades_{size}_{seed}.csv"
        generation_seconds = _generate_csv(dataset_path, size, seed)
        dataset_bytes = dataset_path.stat().st_size
        accepted_path = output_dir / "benchmark_accepted.csv"
        rejected_path = output_dir / "benchmark_rejected.csv"
        try:
            warmup = _invoke_worker(dataset_path, accepted_path, rejected_path)
            if not warmup["reconciled"]:
                raise RuntimeError(f"Warm-up run failed reconciliation for {size} records")

            measurements: list[dict[str, Any]] = []
            for run_number in range(1, measured_runs + 1):
                measurement = _invoke_worker(dataset_path, accepted_path, rejected_path)
                if not measurement["reconciled"]:
                    raise RuntimeError(
                        f"Measured run {run_number} failed reconciliation for {size} records"
                    )
                if measurement["total_input_records"] != size:
                    raise RuntimeError(
                        f"Expected {size} input records, got {measurement['total_input_records']}"
                    )
                elapsed = measurement["elapsed_seconds"]
                measurement["run"] = run_number
                measurement["records_per_second"] = size / elapsed
                measurement["records_per_minute"] = size * 60 / elapsed
                measurements.append(measurement)
                print(
                    f"{size:,} records run {run_number}/{measured_runs}: "
                    f"{elapsed:.3f}s, {size * 60 / elapsed:,.0f} records/min, "
                    f"peak RSS {measurement['peak_rss_bytes'] / 1024**3:.2f} GiB"
                )

            times = [measurement["elapsed_seconds"] for measurement in measurements]
            median_seconds = statistics.median(times)
            result = {
                "records_requested": size,
                "status": "completed",
                "dataset_path": _relative(dataset_path),
                "dataset_bytes": dataset_bytes,
                "generation_seconds_excluded_from_pipeline_timing": generation_seconds,
                "warmup": warmup,
                "measured_runs": measurements,
                "median_seconds": median_seconds,
                "minimum_seconds": min(times),
                "maximum_seconds": max(times),
                "records_per_second_at_median": size / median_seconds,
                "records_per_minute_at_median": size * 60 / median_seconds,
                "peak_rss_bytes_max": max(
                    measurement["peak_rss_bytes"] for measurement in measurements
                ),
                "accepted_records": measurements[-1]["accepted_records"],
                "rejected_records": measurements[-1]["rejected_records"],
                "duplicates": measurements[-1]["duplicates"],
                "reconciled": all(measurement["reconciled"] for measurement in measurements),
            }
            results["results"].append(result)
            print(
                f"{size:,} records median: {median_seconds:.3f}s, "
                f"{result['records_per_minute_at_median']:,.0f} records/min"
            )

            if size == profile_size and results["profile"] is None:
                profile_path = Path("/tmp") / f"market-data-profile-{size}.prof"
                profile_output = _profile_baseline(
                    dataset_path,
                    accepted_path,
                    rejected_path,
                    profile_path,
                )
                text_path = results_path.parent / f"profile_{size}.txt"
                text_path.write_text(profile_output, encoding="utf-8")
                results["profile"] = {
                    "records": size,
                    "summary_file": _relative(text_path),
                    "top_cumulative_functions": profile_output,
                }
        finally:
            dataset_path.unlink(missing_ok=True)

        results_path.parent.mkdir(parents=True, exist_ok=True)
        results_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")

    results["completed_utc"] = datetime.now(UTC).isoformat()
    results_path.parent.mkdir(parents=True, exist_ok=True)
    results_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--runs",
        type=int,
        default=DEFAULT_RUNS,
        help="measured runs per size (minimum 5)",
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="fixed synthetic-data seed")
    parser.add_argument(
        "--sizes",
        type=int,
        nargs="+",
        default=list(DEFAULT_SIZES),
        help="record counts to benchmark",
    )
    parser.add_argument("--results", type=Path, default=DEFAULT_RESULTS)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--profile-size", type=int, default=10_000)
    parser.add_argument("--worker", nargs=3, metavar=("INPUT", "ACCEPTED", "REJECTED"))
    args = parser.parse_args(argv)
    if args.worker:
        return _worker_main(args.worker)
    try:
        run_benchmarks(
            sizes=tuple(args.sizes),
            measured_runs=args.runs,
            seed=args.seed,
            results_path=args.results,
            data_dir=args.data_dir,
            output_dir=args.output_dir,
            profile_size=args.profile_size,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        parser.exit(2, f"benchmark-pipeline: error: {exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
