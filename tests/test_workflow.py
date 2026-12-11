from __future__ import annotations

import json
from pathlib import Path
from zipfile import ZipFile

import numpy as np
import pandas as pd
import yaml

from nzk_airquality.aggregation import HOUR_COUNT_COLUMNS, aggregate_qc_partitions
from nzk_airquality.attributes import build_monitor_attributes
from nzk_airquality.canonical import canonicalize_archives
from nzk_airquality.qc import OUTPUT_COLUMNS, clean_qc_partitions
from nzk_airquality.workflow import build_parser


def _config(path: Path) -> Path:
    # QC 0.2.0 has only a rules section (empty: the packaged defaults). The random-forest
    # model and spatial sections were removed and are refused.
    settings = {
        "rules": {},
        "aggregation": {
            "daily_min_fraction": 0.75,
            "quarterly_min_fraction": 0.75,
            "required_valid_quarters": 4,
            "annual_pollutants": ["PM25"],
        },
    }
    path.write_text(yaml.safe_dump(settings, sort_keys=False), encoding="utf-8")
    return path


def test_miniature_three_stage_workflow(tmp_path: Path) -> None:
    archive_dir = tmp_path / "raw"
    archive_dir.mkdir()
    source = tmp_path / "source.xlsx"
    raw_times = [f"202401{day:02d}{hour:02d}" for day in (1, 2) for hour in range(1, 25)]
    rows = []
    for station, address, offset in [("A", "주소 A", 0.0), ("B", "주소 B", 1.0)]:
        for index, timestamp in enumerate(raw_times):
            rows.append(
                {
                    "지역": "서울",
                    "망": "도시대기",
                    "측정소코드": station,
                    "측정소명": station,
                    "측정일시": timestamp,
                    "PM2.5": 20 + offset + np.sin(index / 4),
                    "주소": address,
                }
            )
    pd.DataFrame(rows).to_excel(source, index=False)
    archive_path = archive_dir / "airkorea_hourly_finalized_2024.zip"
    with ZipFile(archive_path, "w") as archive:
        archive.write(source, arcname="2024-01.xlsx")

    canonical_dir = tmp_path / "canonical"
    canonical_manifest = canonicalize_archives(
        archive_dir=archive_dir,
        output_dir=canonical_dir,
    )
    canonical_metadata = json.loads(canonical_manifest.read_text())
    assert canonical_metadata["total_rows"] == 96

    registry = tmp_path / "registry.csv"
    pd.DataFrame(
        {
            "station_name": ["A", "B"],
            "address": ["주소 A", "주소 B"],
            "latitude": [37.50, 37.51],
            "longitude": [127.00, 127.01],
            "network_name": ["도시대기", "도시대기"],
            "installation_year": [2000, 2000],
            "pollutants_reported": ["PM2.5", "PM2.5"],
            "registry_retrieved_at_utc": ["2026-01-01", "2026-01-01"],
        }
    ).to_csv(registry, index=False)
    crosswalk = tmp_path / "crosswalk.csv"
    attributes_parquet = tmp_path / "attributes.parquet"
    attributes_csv = tmp_path / "attributes.csv"
    attributes = build_monitor_attributes(
        canonical_dir=canonical_dir,
        registry_path=registry,
        interim_crosswalk_path=crosswalk,
        attributes_parquet_path=attributes_parquet,
        attributes_csv_path=attributes_csv,
    )
    assert len(attributes) == 2
    assert attributes["latitude"].notna().all()

    config_path = _config(tmp_path / "config.yml")
    final_dir = tmp_path / "final_qc"
    final_manifest = clean_qc_partitions(
        canonical_dir=canonical_dir,
        output_dir=final_dir,
        config_path=config_path,
        pollutants={"PM25"},
    )
    final_metadata = json.loads(final_manifest.read_text())
    assert final_metadata["total_rows"] == 96
    clean_output = pd.read_parquet(
        next((final_dir / "year=2024" / "pollutant=PM25").glob("*.parquet"))
    )
    assert clean_output.columns.tolist() == OUTPUT_COLUMNS
    assert not {"region", "address", "station_name"}.intersection(clean_output.columns)
    assert (
        clean_output["observation_start"]
        .eq(clean_output["datetime"] - pd.Timedelta(hours=1))
        .all()
    )
    # A smooth series has nothing to mask or review.
    assert clean_output["qc_status"].eq("pass").all()
    assert clean_output["value_analysis"].equals(clean_output["value_raw"])

    aggregate_dir = tmp_path / "aggregates"
    annual_path = tmp_path / "annual.parquet"
    aggregate_manifest = aggregate_qc_partitions(
        final_qc_dir=final_dir,
        aggregate_dir=aggregate_dir,
        attributes_path=attributes_parquet,
        canonical_dir=canonical_dir,
        config_path=config_path,
        monthly_raw_path=tmp_path / "monthly_raw.parquet",
        monthly_qc_path=tmp_path / "monthly_qc.parquet",
        annual_parquet_path=annual_path,
        annual_csv_path=tmp_path / "annual.csv",
    )
    annual = pd.read_parquet(annual_path)
    assert len(annual) == 2
    assert not annual["analysis_ready"].any()
    assert annual["expected_days"].eq(366).all()
    # Two whole days of a smooth series: every hour observed and valid, nothing flagged.
    assert annual["hours_observed"].eq(48).all()
    assert annual["hours_valid"].eq(48).all()
    others = [
        column for column in HOUR_COUNT_COLUMNS if column not in {"hours_observed", "hours_valid"}
    ]
    assert annual[others].eq(0).all().all()
    # Companion means follow the readiness rule, and dust stays missing without a list.
    assert annual["annual_mean_excl_unconfirmed_spikes"].isna().all()
    assert annual["dust_days"].isna().all()
    assert annual["latitude"].notna().all()
    record = json.loads(aggregate_manifest.read_text())["partitions"][0]
    assert record["status"] == "written"
    assert record["archive"]["file"] == "airkorea_hourly_finalized_2024.zip"
    assert annual_path.with_suffix(".json").exists()


def test_aggregate_qc_partitions_preserves_prior_years_on_filtered_rerun(
    tmp_path: Path,
) -> None:
    archive_dir = tmp_path / "raw"
    archive_dir.mkdir()
    for year in (2024, 2025):
        raw_times = [f"{year}01{day:02d}{hour:02d}" for day in (1, 2) for hour in range(1, 25)]
        rows = [
            {
                "지역": "서울",
                "망": "도시대기",
                "측정소코드": "A",
                "측정소명": "A",
                "측정일시": timestamp,
                "PM2.5": 20 + np.sin(index / 4),
                "주소": "주소 A",
            }
            for index, timestamp in enumerate(raw_times)
        ]
        source = tmp_path / f"source_{year}.xlsx"
        pd.DataFrame(rows).to_excel(source, index=False)
        archive_path = archive_dir / f"airkorea_hourly_finalized_{year}.zip"
        with ZipFile(archive_path, "w") as archive:
            archive.write(source, arcname=f"{year}-01.xlsx")

    canonical_dir = tmp_path / "canonical"
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)

    registry = tmp_path / "registry.csv"
    pd.DataFrame(
        {
            "station_name": ["A"],
            "address": ["주소 A"],
            "latitude": [37.50],
            "longitude": [127.00],
            "network_name": ["도시대기"],
            "installation_year": [2000],
            "pollutants_reported": ["PM2.5"],
            "registry_retrieved_at_utc": ["2026-01-01"],
        }
    ).to_csv(registry, index=False)
    attributes_parquet = tmp_path / "attributes.parquet"
    build_monitor_attributes(
        canonical_dir=canonical_dir,
        registry_path=registry,
        interim_crosswalk_path=tmp_path / "crosswalk.csv",
        attributes_parquet_path=attributes_parquet,
        attributes_csv_path=tmp_path / "attributes.csv",
    )

    config_path = _config(tmp_path / "config.yml")
    final_dir = tmp_path / "final_qc"
    clean_qc_partitions(
        canonical_dir=canonical_dir,
        output_dir=final_dir,
        config_path=config_path,
        pollutants={"PM25"},
    )

    aggregate_dir = tmp_path / "aggregates"
    annual_path = tmp_path / "annual.parquet"
    aggregate_kwargs = dict(
        final_qc_dir=final_dir,
        aggregate_dir=aggregate_dir,
        attributes_path=attributes_parquet,
        canonical_dir=canonical_dir,
        config_path=config_path,
        monthly_raw_path=tmp_path / "monthly_raw.parquet",
        monthly_qc_path=tmp_path / "monthly_qc.parquet",
        annual_parquet_path=annual_path,
        annual_csv_path=tmp_path / "annual.csv",
    )
    aggregate_qc_partitions(years={2024}, **aggregate_kwargs)
    partition_2024 = aggregate_dir / "partitions" / "year=2024" / "pollutant=PM25"
    built_2024 = (partition_2024 / "annual.parquet").stat().st_mtime_ns
    manifest = aggregate_qc_partitions(years={2025}, **aggregate_kwargs)

    annual = pd.read_parquet(annual_path)
    assert sorted(annual["reporting_year"].unique().tolist()) == [2024, 2025]
    # The 2024 partition was left alone: its record still says how the 2024 run built it.
    statuses = {
        record["year"]: record["status"]
        for record in json.loads(manifest.read_text())["partitions"]
    }
    assert statuses == {2024: "written", 2025: "written"}
    assert (partition_2024 / "annual.parquet").stat().st_mtime_ns == built_2024


def test_dust_days_option_is_offered_where_aggregation_runs() -> None:
    parser = build_parser()
    for stage in ("aggregate", "all"):
        args = parser.parse_args([stage, "--dust-days", "dust.csv"])
        assert args.dust_days == Path("dust.csv")
    assert not hasattr(parser.parse_args(["clean"]), "dust_days")
