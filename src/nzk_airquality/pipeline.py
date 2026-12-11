"""Build the AirKorea annual monitor table for APHIAM in one call.

This is the entry point APHIAM calls for South Korea (``nzk-airquality build``, or
``build()`` from Python). It runs five steps in order.

1. Download the finalized annual archives that are missing or have become final, and
   archive the current station registry if it is not on disk yet (needs
   ``DATA_GO_KR_API_KEY``). When AirKorea cannot be reached, the archives already on disk
   are used with a warning.
2. Canonicalize the archives and resolve station-year coordinates, using annual-report
   coordinates when ``historical_stations`` is given.
3. Run the rule-based QC (invalid-value and stuck-instrument masks, qualifier flags) for
   the pollutants that get annual means.
4. Aggregate to valid annual monitor means, with a dust-excluded sensitivity annual mean
   when ``dust_days`` names an official dust-day list.
5. Write the table and the manifest APHIAM reads (``aphiam/airquality-obs/2``), holding
   only the requested years.

Every stage reuses a partition only while its stage version and input fingerprint
match, and rebuilds it otherwise, so a second year in the same workspace or a new
release needs no ``--overwrite``. ``overwrite`` forces the derived partitions of the
requested years to be rebuilt. Downloads and intermediate tables go under the workspace
root (``NZK_AIRQUALITY_HOME``). The function returns the path of the handover manifest.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from zipfile import BadZipFile

from nzk_airquality.aggregation import (
    aggregate_qc_partitions,
    load_aggregation_config,
    load_dust_days,
)
from nzk_airquality.attributes import build_monitor_attributes
from nzk_airquality.canonical import DEFAULT_ARCHIVE_DIR, archived_years, canonicalize_archives
from nzk_airquality.config.paths import HANDOVER_DIR
from nzk_airquality.handover import export_handover
from nzk_airquality.qc import DEFAULT_CONFIG, clean_qc_partitions
from nzk_airquality.scrape import archives, stations


def _selected_years(
    archive_dir: Path, start_year: int | None, end_year: int | None
) -> set[int] | None:
    """The archived years inside an inclusive range, or None for every archive.

    The years are the ones the canonical stage reads (``archived_years``): those
    ``metadata.json`` records plus archives named ``airkorea_hourly_finalized_YYYY.zip``.
    A stray ZIP in the folder is ignored here exactly as the canonical stage ignores it.
    Only the years in the range must be on disk: a recorded archive of another year that
    was deleted to free space does not stop the build.
    """
    if start_year is None and end_year is None:
        return None
    return archived_years(archive_dir, start_year, end_year)


def build(
    *,
    output_dir: Path = HANDOVER_DIR,
    start_year: int | None = None,
    end_year: int | None = None,
    config_path: Path = DEFAULT_CONFIG,
    fetch: bool = True,
    overwrite: bool = False,
    historical_stations: Path | None = None,
    dust_days: Path | None = None,
) -> Path:
    """Download, clean, and summarize AirKorea, and return the handover manifest path.

    ``historical_stations`` is a CSV of annual-report station coordinates (station_id,
    year, latitude, longitude) passed to the attributes stage. ``dust_days`` is an official
    dust-day list with its ``.source.json`` record, passed to the aggregate stage.
    """
    if dust_days is not None:
        # Refuse a dust-day list without its source before any stage runs.
        load_dust_days(dust_days)
    if fetch:
        archives.scrape(
            output_dir=DEFAULT_ARCHIVE_DIR,
            start_year=start_year,
            end_year=end_year,
            timeout=120,
            overwrite=False,
            allow_offline=True,
        )
        if not stations.DEFAULT_OUTPUT.exists():
            registry = stations.fetch_registry(stations.get_api_key())
            stations.save_registry(registry, stations.DEFAULT_OUTPUT)
            print(f"Saved {len(registry)} AirKorea stations to {stations.DEFAULT_OUTPUT}")

    years = _selected_years(DEFAULT_ARCHIVE_DIR, start_year, end_year)
    pollutants = set(load_aggregation_config(config_path).annual_pollutants)
    canonicalize_archives(years=years, overwrite=overwrite)
    build_monitor_attributes(historical_stations_path=historical_stations)
    clean_qc_partitions(
        config_path=config_path, years=years, pollutants=pollutants, overwrite=overwrite
    )
    aggregate_qc_partitions(
        config_path=config_path,
        years=years,
        pollutants=pollutants,
        overwrite=overwrite,
        dust_days_path=dust_days,
    )
    # The handover holds the requested years only, whatever else the workspace has built.
    requested = years if years is not None else archived_years(DEFAULT_ARCHIVE_DIR)
    manifest = export_handover(output_dir=output_dir, years=requested, pollutants=pollutants)
    print(f"Handover manifest: {manifest}")
    return manifest


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="nzk-airquality", description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("build", help="build the annual monitor table APHIAM reads")
    run.add_argument("--output-dir", type=Path, default=HANDOVER_DIR)
    run.add_argument("--start-year", type=int, help="first year (AirKorea begins in 2001)")
    run.add_argument("--end-year", type=int, help="last year; defaults to the latest archive")
    run.add_argument("--config", type=Path, default=DEFAULT_CONFIG, help="QC settings YAML")
    run.add_argument(
        "--no-fetch",
        action="store_true",
        help="use only the archives and station registry already on disk",
    )
    run.add_argument(
        "--overwrite",
        action="store_true",
        help=(
            "force rebuilding the derived partitions of the requested years; partitions "
            "whose inputs, settings or code version changed are rebuilt without it"
        ),
    )
    run.add_argument(
        "--historical-stations",
        type=Path,
        help="CSV of annual-report station coordinates (station_id, year, latitude, longitude)",
    )
    run.add_argument(
        "--dust-days",
        type=Path,
        help=(
            "official dust-day CSV (date, optional admin_region) with a <csv>.source.json "
            "record (url, publisher, retrieved_at, period_start, period_end); fills "
            "dust_days and annual_mean_excl_dust for the years the period covers"
        ),
    )
    args = parser.parse_args(argv)
    try:
        build(
            output_dir=args.output_dir,
            start_year=args.start_year,
            end_year=args.end_year,
            config_path=args.config,
            fetch=not args.no_fetch,
            overwrite=args.overwrite,
            historical_stations=args.historical_stations,
            dust_days=args.dust_days,
        )
    # StationApiError is a RuntimeError and HandoverError a ValueError.
    except (FileNotFoundError, RuntimeError, ValueError, BadZipFile) as error:
        raise SystemExit(f"error: {error}") from error


if __name__ == "__main__":
    main()
