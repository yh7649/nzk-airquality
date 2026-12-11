"""Command-line orchestration of the AirKorea monitor workflow, step by step.

The steps are canonicalize (canonical parts and station-year attributes), clean
(rule-based hourly QC) and aggregate (monthly tables and annual PM means). Each reuses a
partition only while its stage version and input fingerprint match and rebuilds it
otherwise. ``--overwrite`` forces the selected partitions to be rebuilt. ``nzk-airquality
build`` (``pipeline.py``) runs the same steps and then writes the output for APHIAM.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from nzk_airquality.aggregation import (
    DEFAULT_AGGREGATE_DIR,
    DEFAULT_ANNUAL_CSV,
    DEFAULT_ANNUAL_PARQUET,
    DEFAULT_MONTHLY_QC,
    DEFAULT_MONTHLY_RAW,
    aggregate_qc_partitions,
    load_dust_days,
)
from nzk_airquality.attributes import (
    DEFAULT_ATTRIBUTES_CSV,
    DEFAULT_ATTRIBUTES_PARQUET,
    DEFAULT_INTERIM_CROSSWALK,
    build_monitor_attributes,
)
from nzk_airquality.canonical import (
    DEFAULT_ARCHIVE_DIR,
    POLLUTANTS,
    canonicalize_archives,
)
from nzk_airquality.canonical import (
    DEFAULT_OUTPUT_DIR as DEFAULT_CANONICAL_DIR,
)
from nzk_airquality.qc import (
    DEFAULT_CONFIG,
    DEFAULT_FINAL_QC_DIR,
    clean_qc_partitions,
)
from nzk_airquality.scrape.stations import DEFAULT_OUTPUT as DEFAULT_REGISTRY


def _add_scope_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--years", type=int, nargs="+")
    parser.add_argument("--start-year", type=int)
    parser.add_argument("--end-year", type=int)
    parser.add_argument("--pollutants", nargs="+", choices=POLLUTANTS)
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help=(
            "Force rebuilding the selected partitions. Partitions whose inputs, settings "
            "or stage version changed are rebuilt without it."
        ),
    )


def _add_shared_paths(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--archive-dir", type=Path, default=DEFAULT_ARCHIVE_DIR)
    parser.add_argument("--canonical-dir", type=Path, default=DEFAULT_CANONICAL_DIR)
    parser.add_argument("--final-qc-dir", type=Path, default=DEFAULT_FINAL_QC_DIR)
    parser.add_argument("--aggregate-dir", type=Path, default=DEFAULT_AGGREGATE_DIR)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument("--historical-stations", type=Path)
    parser.add_argument(
        "--interim-crosswalk",
        type=Path,
        default=DEFAULT_INTERIM_CROSSWALK,
    )
    parser.add_argument(
        "--attributes-parquet",
        type=Path,
        default=DEFAULT_ATTRIBUTES_PARQUET,
    )
    parser.add_argument("--attributes-csv", type=Path, default=DEFAULT_ATTRIBUTES_CSV)
    parser.add_argument("--monthly-raw", type=Path, default=DEFAULT_MONTHLY_RAW)
    parser.add_argument("--monthly-qc", type=Path, default=DEFAULT_MONTHLY_QC)
    parser.add_argument("--annual-parquet", type=Path, default=DEFAULT_ANNUAL_PARQUET)
    parser.add_argument("--annual-csv", type=Path, default=DEFAULT_ANNUAL_CSV)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run row-preserving canonicalization with coordinate crosswalk, "
            "resumable rule-based QC, and annual PM aggregation under data completeness "
            "criteria."
        )
    )
    subparsers = parser.add_subparsers(dest="stage", required=True)

    for name, help_text in [
        (
            "canonicalize",
            "Standardize ZIP/XLSX members into canonical raw Parquet parts and "
            "build the station-year coordinate crosswalk.",
        ),
        (
            "clean",
            "Apply the QC rules: mask invalid values and stuck PM instruments, "
            "and record qualifier flags that never mask.",
        ),
        ("aggregate", "Build monthly outputs and valid annual PM10 and PM2.5 monitor means."),
        ("all", "Run canonicalize, clean, and aggregation in order."),
    ]:
        command = subparsers.add_parser(name, help=help_text)
        _add_scope_arguments(command)
        _add_shared_paths(command)
        if name in {"aggregate", "all"}:
            command.add_argument(
                "--dust-days",
                type=Path,
                help=(
                    "Official dust-day CSV (date, optional admin_region) with a "
                    "<csv>.source.json record (url, publisher, retrieved_at, period_start, "
                    "period_end); fills dust_days and annual_mean_excl_dust for the years "
                    "the period covers."
                ),
            )
    return parser


def _selected_years(args: argparse.Namespace) -> set[int] | None:
    if args.years and (args.start_year is not None or args.end_year is not None):
        raise ValueError("Use either --years or --start-year/--end-year, not both")
    if args.years:
        return set(args.years)
    if args.start_year is None and args.end_year is None:
        return None
    if args.start_year is None or args.end_year is None:
        raise ValueError("--start-year and --end-year must be supplied together")
    if args.start_year > args.end_year:
        raise ValueError("--start-year cannot be after --end-year")
    return set(range(args.start_year, args.end_year + 1))


def _run_canonical(args: argparse.Namespace, years: set[int] | None) -> None:
    print("Step 1/3: canonical row-preserving raw merge")
    manifest = canonicalize_archives(
        archive_dir=args.archive_dir,
        output_dir=args.canonical_dir,
        years=years,
        overwrite=args.overwrite,
    )
    print(f"Canonical manifest: {manifest}")
    print("Step 1/3: station-year coordinate crosswalk")
    attributes = build_monitor_attributes(
        canonical_dir=args.canonical_dir,
        registry_path=args.registry,
        historical_stations_path=args.historical_stations,
        interim_crosswalk_path=args.interim_crosswalk,
        attributes_parquet_path=args.attributes_parquet,
        attributes_csv_path=args.attributes_csv,
    )
    print(
        f"Station-year attributes: {len(attributes):,} rows; "
        f"{attributes['latitude'].notna().sum():,} coordinate-resolved"
    )


def _run_clean(args: argparse.Namespace, years: set[int] | None) -> None:
    print("Step 2/3: rule-based hourly QC (no coordinates or attributes are read)")
    manifest = clean_qc_partitions(
        canonical_dir=args.canonical_dir,
        output_dir=args.final_qc_dir,
        config_path=args.config,
        years=years,
        pollutants=set(args.pollutants) if args.pollutants else None,
        overwrite=args.overwrite,
    )
    print(f"Clean hourly-QC manifest: {manifest}")


def _run_aggregation(args: argparse.Namespace, years: set[int] | None) -> None:
    print("Step 3/3: monthly and annual monitor aggregation")
    manifest = aggregate_qc_partitions(
        final_qc_dir=args.final_qc_dir,
        aggregate_dir=args.aggregate_dir,
        attributes_path=args.attributes_parquet,
        canonical_dir=args.canonical_dir,
        config_path=args.config,
        monthly_raw_path=args.monthly_raw,
        monthly_qc_path=args.monthly_qc,
        annual_parquet_path=args.annual_parquet,
        annual_csv_path=args.annual_csv,
        years=years,
        pollutants=set(args.pollutants) if args.pollutants else None,
        overwrite=args.overwrite,
        dust_days_path=args.dust_days,
    )
    print(f"Aggregation manifest: {manifest}")
    print(f"Annual PM monitor file: {args.annual_csv}")


def main() -> None:
    args = build_parser().parse_args()
    years = _selected_years(args)
    if getattr(args, "dust_days", None) is not None:
        # Refuse a dust-day list without its source before any step runs.
        load_dust_days(args.dust_days)
    if args.stage in {"canonicalize", "all"}:
        _run_canonical(args, years)
    if args.stage in {"clean", "all"}:
        _run_clean(args, years)
    if args.stage in {"aggregate", "all"}:
        _run_aggregation(args, years)


if __name__ == "__main__":
    main()
