from __future__ import annotations

import json
from pathlib import Path
from zipfile import BadZipFile

import pandas as pd
import pytest

from nzk_airquality import pipeline
from nzk_airquality.aggregation import DEFAULT_AGGREGATE_DIR
from nzk_airquality.canonical import DEFAULT_OUTPUT_DIR as CANONICAL_DIR
from nzk_airquality.config.paths import AIRKOREA_ARCHIVE_DIR, WORKSPACE_ROOT
from nzk_airquality.handover import SCHEMA
from nzk_airquality.pipeline import _selected_years, build, main
from nzk_airquality.qc import DEFAULT_FINAL_QC_DIR
from nzk_airquality.scrape import stations
from nzk_airquality.scrape.archives import file_sha256

STATIONS = {
    "111121": ("중구", "서울 중구 덕수궁길 15", 0.0),
    "111123": ("종로구", "서울 종로구 종로35가길 19", 1.0),
}
REGISTRY = {
    "중구": ("서울 중구 덕수궁길 15", 37.564, 126.975),
    "종로구": ("서울 종로구 종로35가길 19", 37.572, 127.005),
}


def _partition_files(year: int) -> dict[Path, int]:
    """Every derived file of a year, with its modification time."""
    folders = [
        CANONICAL_DIR / f"year={year}",
        DEFAULT_FINAL_QC_DIR / f"year={year}",
        DEFAULT_AGGREGATE_DIR / "partitions" / f"year={year}",
    ]
    files = {path: path.stat().st_mtime_ns for folder in folders for path in folder.rglob("*")}
    return {path: stamp for path, stamp in files.items() if path.is_file()}


def _statuses(manifest: Path) -> dict[tuple[int, str], str]:
    records = json.loads(manifest.read_text(encoding="utf-8"))["partitions"]
    return {(int(record["year"]), record["pollutant"]): record["status"] for record in records}


def test_selected_years_reads_the_archived_years_in_range(tmp_path: Path) -> None:
    for year in (2019, 2020, 2021):
        (tmp_path / f"airkorea_hourly_finalized_{year}.zip").touch()

    assert _selected_years(tmp_path, None, None) is None
    assert _selected_years(tmp_path, 2020, None) == {2020, 2021}
    assert _selected_years(tmp_path, None, 2019) == {2019}


def test_selected_years_ignores_a_missing_archive_outside_the_range(tmp_path: Path) -> None:
    # Old-year archives deleted to free space must not stop APHIAM's 2021 build.
    (tmp_path / "airkorea_hourly_finalized_2021.zip").write_bytes(b"2021")
    records = [
        {"year": year, "file": f"airkorea_hourly_finalized_{year}.zip", "provisional": False}
        for year in (2003, 2021)
    ]
    (tmp_path / "metadata.json").write_text(json.dumps({"files": records}), encoding="utf-8")

    assert _selected_years(tmp_path, 2021, 2021) == {2021}
    with pytest.raises(FileNotFoundError, match="2003"):
        _selected_years(tmp_path, 2003, 2021)


def test_build_without_fetching_writes_the_handover(
    workspace: Path, make_archive, make_registry, pm_rows
) -> None:
    # conftest points the workspace at a throwaway folder, and build() uses its defaults.
    assert WORKSPACE_ROOT.name.startswith("nzk-airquality-tests-")
    make_archive(AIRKOREA_ARCHIVE_DIR, 2024, pm_rows(2024, STATIONS))
    make_registry(stations.DEFAULT_OUTPUT, REGISTRY)

    manifest_path = build(output_dir=workspace / "handover", fetch=False)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    table = pd.read_parquet(manifest_path.parent / manifest["table"]["path"])
    assert manifest["schema"] == SCHEMA
    assert manifest["years"] == [2024]
    assert manifest["requested_years"] == [2024]
    assert set(table["station_id"]) == set(STATIONS)
    assert set(table["pollutant"]) == {"PM10", "PM25"}
    assert table["latitude"].notna().all()
    # Two days of data cannot meet the four-quarter rule, so no annual mean is released.
    assert not table["analysis_ready"].any()
    assert table["annual_mean"].isna().all()


def test_build_without_fetching_reports_missing_archives(workspace: Path) -> None:
    with pytest.raises(FileNotFoundError):
        build(output_dir=workspace / "handover", fetch=False, start_year=1990, end_year=1990)


def test_two_years_in_one_workspace_without_overwrite(
    workspace: Path, make_archive, make_registry, pm_rows
) -> None:
    make_registry(stations.DEFAULT_OUTPUT, REGISTRY)
    make_archive(AIRKOREA_ARCHIVE_DIR, 2024, pm_rows(2024, STATIONS))
    build(output_dir=workspace / "handover", start_year=2024, end_year=2024, fetch=False)
    built_2024 = _partition_files(2024)
    assert len(built_2024) >= 9  # canonical part, two QC and two sets of aggregate files

    # APHIAM asks for another year in the same workspace, without --overwrite.
    make_archive(AIRKOREA_ARCHIVE_DIR, 2025, pm_rows(2025, STATIONS))
    manifest_path = build(
        output_dir=workspace / "handover", start_year=2025, end_year=2025, fetch=False
    )

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    table = pd.read_parquet(manifest_path.parent / manifest["table"]["path"])
    assert manifest["requested_years"] == [2025]
    assert manifest["years"] == [2025]
    assert set(table["year"]) == {2025}
    assert [entry["year"] for entry in manifest["coverage"]] == [2025, 2025]
    # 2024 was not touched: the same files, and its records still say how 2024 built them.
    assert _partition_files(2024) == built_2024
    for stage in (DEFAULT_FINAL_QC_DIR, DEFAULT_AGGREGATE_DIR):
        statuses = _statuses(stage / "manifest.json")
        assert {statuses[(2024, name)] for name in ("PM10", "PM25")} == {"written"}
        assert {statuses[(2025, name)] for name in ("PM10", "PM25")} == {"written"}

    # Going back to 2024 reuses everything and hands over 2024 alone.
    again = json.loads(
        build(
            output_dir=workspace / "handover", start_year=2024, end_year=2024, fetch=False
        ).read_text(encoding="utf-8")
    )
    assert again["requested_years"] == again["years"] == [2024]
    assert _partition_files(2024) == built_2024
    for stage in (DEFAULT_FINAL_QC_DIR, DEFAULT_AGGREGATE_DIR):
        statuses = _statuses(stage / "manifest.json")
        assert {statuses[(2024, name)] for name in ("PM10", "PM25")} == {"reused"}


def test_build_overwrite_forces_the_requested_year_only(
    workspace: Path, make_archive, make_registry, pm_rows
) -> None:
    make_registry(stations.DEFAULT_OUTPUT, REGISTRY)
    for year in (2024, 2025):
        make_archive(AIRKOREA_ARCHIVE_DIR, year, pm_rows(year, STATIONS))
    first = json.loads(
        build(output_dir=workspace / "handover", fetch=False).read_text(encoding="utf-8")
    )
    built_2024 = _partition_files(2024)
    built_2025 = _partition_files(2025)

    # Nothing is stale: --overwrite alone makes every stage rebuild 2024.
    manifest_path = build(
        output_dir=workspace / "handover",
        start_year=2024,
        end_year=2024,
        fetch=False,
        overwrite=True,
    )

    canonical = json.loads((CANONICAL_DIR / "manifest.json").read_text(encoding="utf-8"))
    parts = {int(part["year"]): part["status"] for part in canonical["parts"]}
    assert parts == {2024: "rebuilt_overwrite", 2025: "written"}
    for stage in (DEFAULT_FINAL_QC_DIR, DEFAULT_AGGREGATE_DIR):
        statuses = _statuses(stage / "manifest.json")
        assert {statuses[(2024, name)] for name in ("PM10", "PM25")} == {"rebuilt_forced"}
        assert {statuses[(2025, name)] for name in ("PM10", "PM25")} == {"written"}
    rebuilt = _partition_files(2024)
    assert rebuilt.keys() == built_2024.keys()
    assert all(rebuilt[path] != stamp for path, stamp in built_2024.items())
    # The other year's files are not touched.
    assert _partition_files(2025) == built_2025
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    table = pd.read_parquet(manifest_path.parent / manifest["table"]["path"])
    assert manifest["requested_years"] == [2024]
    assert len(table) == sum(entry["rows"] for entry in first["coverage"] if entry["year"] == 2024)


def test_build_passes_historical_stations_to_attributes(
    workspace: Path, make_archive, make_registry, pm_rows, tmp_path: Path
) -> None:
    # 999999 is not in the registry, so only the annual-report file can place it.
    rows = pm_rows(2024, {**STATIONS, "999999": ("폐쇄측정소", "서울 어딘가 1", 2.0)})
    make_archive(AIRKOREA_ARCHIVE_DIR, 2024, rows)
    make_registry(stations.DEFAULT_OUTPUT, REGISTRY)
    historical = tmp_path / "annual_report_stations.csv"
    pd.DataFrame(
        {"station_id": ["999999"], "year": [2024], "latitude": [35.1], "longitude": [129.04]}
    ).to_csv(historical, index=False)

    without = build(output_dir=workspace / "plain", fetch=False)
    plain = pd.read_parquet(without.parent / "annual_monitor_means.parquet")
    assert plain.loc[plain["station_id"] == "999999", "latitude"].isna().all()

    manifest_path = build(
        output_dir=workspace / "handover", fetch=False, historical_stations=historical
    )

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    table = pd.read_parquet(manifest_path.parent / manifest["table"]["path"])
    placed = table[table["station_id"] == "999999"]
    assert placed["latitude"].eq(35.1).all() and placed["longitude"].eq(129.04).all()
    assert placed["coordinate_match_confidence"].eq("authoritative").all()
    assert manifest["inputs"]["historical_stations"] == {
        "file": historical.name,
        "sha256": file_sha256(historical),
    }


def test_build_calls_scrape_with_allow_offline(
    workspace: Path, make_archive, make_registry, pm_rows, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_archive(AIRKOREA_ARCHIVE_DIR, 2024, pm_rows(2024, STATIONS))
    make_registry(stations.DEFAULT_OUTPUT, REGISTRY)
    calls: list[dict[str, object]] = []

    def scrape(**kwargs: object) -> list[dict[str, object]]:
        # Stands in for an AirKorea that cannot be reached: the cached archives are used.
        calls.append(kwargs)
        return []

    monkeypatch.setattr(pipeline.archives, "scrape", scrape)

    manifest_path = build(output_dir=workspace / "handover", start_year=2024, end_year=2024)

    (call,) = calls
    assert call["allow_offline"] is True
    assert call["overwrite"] is False
    assert (call["start_year"], call["end_year"]) == (2024, 2024)
    assert json.loads(manifest_path.read_text(encoding="utf-8"))["years"] == [2024]


def test_main_passes_the_new_flags_and_reports_a_bad_zip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    received: dict[str, object] = {}

    def fake_build(**kwargs: object) -> Path:
        received.update(kwargs)
        return Path("manifest.json")

    monkeypatch.setattr(pipeline, "build", fake_build)
    main(
        [
            "build",
            "--no-fetch",
            "--overwrite",
            "--historical-stations",
            "annual_report.csv",
            "--dust-days",
            "dust.csv",
        ]
    )
    assert received["historical_stations"] == Path("annual_report.csv")
    assert received["dust_days"] == Path("dust.csv")
    assert received["overwrite"] is True
    assert received["fetch"] is False

    def broken(**kwargs: object) -> Path:
        raise BadZipFile("File is not a zip file")

    monkeypatch.setattr(pipeline, "build", broken)
    with pytest.raises(SystemExit, match="error: File is not a zip file"):
        main(["build", "--no-fetch"])


def test_build_refuses_a_dust_list_without_url_before_any_stage(
    workspace: Path, tmp_path: Path
) -> None:
    dust = tmp_path / "dust.csv"
    dust.write_text("date\n2024-03-01\n", encoding="utf-8")
    (tmp_path / "dust.csv.source.json").write_text(
        json.dumps({"publisher": "KMA", "retrieved_at": "2026-11-12"}), encoding="utf-8"
    )

    # No archive is on disk either: the dust list is refused first.
    with pytest.raises(ValueError, match="no url"):
        build(output_dir=workspace / "handover", fetch=False, dust_days=dust)
    assert not CANONICAL_DIR.exists()
