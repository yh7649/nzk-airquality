from __future__ import annotations

import inspect
import json
import os
from pathlib import Path
import subprocess
import sys

import numpy as np
import pandas as pd
import pytest
import yaml

import nzk_airquality
from nzk_airquality.canonical import POLLUTANTS, load_canonical_manifest
from nzk_airquality.qc import (
    OUTPUT_COLUMNS,
    QC_STAGE_VERSION,
    QCConfig,
    clean_qc_partitions,
    finalize_qc,
    load_canonical_pollutant,
    qc_pollutant_frame,
)
from nzk_airquality.qc_rules import FLAG_COLUMNS, REVIEW_FLAGS, RuleConfig

START = pd.Timestamp("2024-01-01 00:00")


def _loaded(
    values: list[float],
    *,
    pollutant: str = "PM25",
    partner: list[float] | None = None,
    monitors: list[str] | None = None,
    hours: list[int] | None = None,
    dtype: str = "Float64",
) -> pd.DataFrame:
    """Rows shaped like load_canonical_pollutant's output."""
    offsets = hours if hours is not None else list(range(len(values)))
    observation_start = START + pd.to_timedelta(offsets, unit="h")
    frame = pd.DataFrame(
        {
            "source_record_id": [f"2024:00:{index + 2}" for index in range(len(values))],
            "reporting_year": pd.array([2024] * len(values), dtype="Int64"),
            "station_id": monitors if monitors is not None else ["111121"] * len(values),
            "datetime": observation_start + pd.Timedelta(hours=1),
            "observation_start": observation_start,
            "measurement_datetime_raw": [
                f"{start:%Y%m%d}{start.hour + 1:02d}" for start in observation_start
            ],
            "archive_provisional": False,
            "value_raw": pd.array(values, dtype=dtype),
        }
    )
    if partner is not None:
        frame["partner_value_raw"] = pd.array(partner, dtype=dtype)
    frame["pollutant"] = pollutant
    frame["unit"] = "ug/m3"
    return frame


def _write_canonical(root: Path, years: dict[int, pd.DataFrame], stage_version=2) -> Path:
    """A canonical directory (schema 1.1.0 columns) with one part per year."""
    canonical_dir = root / "canonical"
    parts = []
    for year, frame in years.items():
        path = canonical_dir / f"year={year}" / "part-0000.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path, index=False)
        parts.append(
            {
                "year": year,
                "member_index": 0,
                "archive_sha256": f"{year:064d}",
                "archive_provisional": bool(frame["archive_provisional"].iloc[0]),
                "rows": len(frame),
                "pollutants_present": [p for p in POLLUTANTS if frame[p].notna().any()],
                "output": str(path),
                "stage_version": stage_version,
            }
        )
    (canonical_dir / "manifest.json").write_text(json.dumps({"parts": parts}), encoding="utf-8")
    return canonical_dir


def _canonical_year(year: int, *, hours: int = 48, observation_start: bool = True) -> pd.DataFrame:
    hour_ending = pd.date_range(f"{year}-01-01 01:00", periods=hours, freq="h")
    rows = []
    for monitor, offset in (("A", 0.0), ("B", 3.0)):
        for index, timestamp in enumerate(hour_ending):
            pm25 = 20 + offset + np.sin(index / 4)
            rows.append(
                {
                    "station_id": monitor,
                    "datetime": timestamp,
                    "PM25": round(pm25, 1),
                    "PM10": round(2 * pm25, 1),
                }
            )
    frame = pd.DataFrame(rows)
    count = len(frame)
    canonical = pd.DataFrame(
        {
            "schema_version": "1.1.0",
            "source_record_id": [f"{year}:00:{index + 2}" for index in range(count)],
            "reporting_year": pd.array([year] * count, dtype="Int64"),
            "station_id": frame["station_id"],
            "datetime": frame["datetime"],
            "observation_start": frame["datetime"] - pd.Timedelta(hours=1),
            "measurement_datetime_raw": frame["datetime"].dt.strftime("%Y%m%d%H"),
            "region": "서울",
            "network_type": "도시대기",
            "station_name": frame["station_id"],
            "address": "주소",
        }
    )
    for pollutant in POLLUTANTS:
        values = frame[pollutant] if pollutant in frame.columns else [pd.NA] * count
        canonical[pollutant] = pd.array(values, dtype="Float64")
    canonical["source_archive"] = f"airkorea_hourly_finalized_{year}.zip"
    canonical["source_member"] = f"{year}-01.xlsx"
    canonical["source_row_number"] = pd.array(range(2, count + 2), dtype="Int64")
    canonical["archive_sha256"] = f"{year:064d}"
    canonical["archive_provisional"] = False
    if not observation_start:
        canonical = canonical.drop(columns="observation_start")
    return canonical


def _with_pm25_spikes(canonical: pd.DataFrame) -> pd.DataFrame:
    """One-hour PM2.5 spikes: at A (row 10) PM10 rises with it, at B (row 20) it does not.

    PM2.5 is about 20-24 ug/m3 and PM10 twice that around both rows.
    """
    canonical = canonical.copy()
    hours = len(canonical) // 2
    canonical.loc[10, ["PM25", "PM10"]] = [100.0, 200.0]
    canonical.loc[hours + 20, "PM25"] = 100.0
    return canonical


def _partition(tmp_path: Path, year: int, pollutant: str) -> pd.DataFrame:
    return pd.read_parquet(
        tmp_path
        / "hourly_qc"
        / f"year={year}"
        / f"pollutant={pollutant}"
        / "air_quality_hourly_qc.parquet"
    )


def _config(path: Path, **rules: object) -> Path:
    settings = {"rules": rules, "aggregation": {"annual_pollutants": ["PM10", "PM25"]}}
    path.write_text(yaml.safe_dump(settings, sort_keys=False), encoding="utf-8")
    return path


def _clean(tmp_path: Path, canonical_dir: Path, **kwargs: object) -> dict:
    kwargs.setdefault("config_path", _config(tmp_path / "qc.yaml"))
    manifest = clean_qc_partitions(
        canonical_dir=canonical_dir,
        output_dir=tmp_path / "hourly_qc",
        **kwargs,
    )
    return json.loads(manifest.read_text(encoding="utf-8"))


def _record(manifest: dict, year: int, pollutant: str) -> dict:
    return next(
        record
        for record in manifest["partitions"]
        if record["year"] == year and record["pollutant"] == pollutant
    )


def test_finalize_status_table() -> None:
    # (flags set, qc_status, value_analysis masked). Only invalid and stuck mask.
    table = [
        ((), "pass", False),
        (("flag_missing",), "invalid", True),
        (("flag_negative",), "invalid", True),
        (("flag_monitor_missing",), "invalid", True),
        (("flag_duplicate", "flag_duplicate_conflict"), "invalid", True),
        (("flag_stuck",), "stuck_instrument", True),
        (("flag_stuck", "flag_flatline"), "stuck_instrument", True),
        (("flag_missing", "flag_stuck"), "invalid", True),
        *(((flag,), "review", False) for flag in REVIEW_FLAGS),
        (("flag_spike", "flag_copollutant_checked", "flag_spike_unconfirmed"), "review", False),
        (("flag_dropout", "flag_copollutant_checked"), "review", False),
        (("flag_extreme", "flag_range_limit", "flag_flatline"), "review", False),
    ]
    frame = pd.DataFrame(
        {"value_raw": pd.array([10.0] * len(table), dtype="Float64")}
        | {column: [column in flags for flags, _, _ in table] for column in FLAG_COLUMNS}
    )

    result = finalize_qc(frame)

    assert result["qc_status"].tolist() == [status for _, status, _ in table]
    assert result["value_analysis"].isna().tolist() == [masked for _, _, masked in table]
    assert result["value_raw"].eq(10.0).all()
    assert result.loc[0, "qc_flags"] == ""
    assert result.loc[len(table) - 3, "qc_flags"] == "spike|copollutant_checked|spike_unconfirmed"


def test_negative_is_invalid_and_pm10_2500_is_extreme_review_not_masked() -> None:
    output = qc_pollutant_frame(_loaded([30, -5, 30, 2500, 30, 30], pollutant="PM10"))

    assert output.loc[1, "flag_negative"]
    assert output.loc[1, "qc_status"] == "invalid"
    assert pd.isna(output.loc[1, "value_analysis"])
    assert output.loc[3, "flag_extreme"]
    assert output.loc[3, "qc_status"] == "review"
    assert output.loc[3, "value_analysis"] == 2500
    assert output.loc[3, "qc_flags"] == "extreme|spike"


def test_duplicate_identical_collapses_blank_twin_not_conflict_conflicting_values_invalid() -> (
    None
):
    monitors = ["A", "A", "B", "B", "C", "C"]
    output = qc_pollutant_frame(
        _loaded([12, 12, 12, np.nan, 12, 15], monitors=monitors, hours=[0] * 6)
    )
    identical, blank_twin, conflict = output.iloc[0:2], output.iloc[2:4], output.iloc[4:6]

    assert output["flag_duplicate"].all()
    # Identical twins stay valid (aggregation collapses them to one hour) and are reviewed.
    assert not identical["flag_duplicate_conflict"].any()
    assert identical["qc_status"].eq("review").all()
    assert identical["value_analysis"].eq(12).all()
    # A blank twin is missing, not a conflict: the reported 12 is kept.
    assert not blank_twin["flag_duplicate_conflict"].any()
    assert blank_twin["qc_status"].tolist() == ["review", "invalid"]
    assert blank_twin.iloc[0]["value_analysis"] == 12
    # Two different values for one monitor-hour: neither can be trusted.
    assert conflict["flag_duplicate_conflict"].all()
    assert conflict["qc_status"].eq("invalid").all()
    assert conflict["value_analysis"].isna().all()


def test_stuck_24h_above_floor_masked_and_24h_at_floor_only_flatline_review() -> None:
    # PM2.5's reporting floor is 3 ug/m3. Above it, 24 h of one value is a stuck
    # instrument (masked) and 12-23 h is a flatline (review only). At the floor neither
    # rule fires: integer resolution makes long runs there normal.
    stuck = qc_pollutant_frame(_loaded([20.0] * 24))
    flatline = qc_pollutant_frame(_loaded([20.0] * 23))
    at_floor = qc_pollutant_frame(_loaded([3.0] * 24))

    assert stuck["flag_stuck"].all()
    assert stuck["qc_status"].eq("stuck_instrument").all()
    assert stuck["value_analysis"].isna().all()
    assert not flatline["flag_stuck"].any()
    assert flatline["flag_flatline"].all()
    assert flatline["qc_status"].eq("review").all()
    assert flatline["value_analysis"].eq(20.0).all()
    assert not at_floor[["flag_stuck", "flag_flatline"]].to_numpy().any()
    assert at_floor["qc_status"].eq("pass").all()
    assert at_floor["value_analysis"].eq(3.0).all()


def test_ceiling_run_of_24h_is_kept_and_counted_for_review() -> None:
    # 995 PM10 held for 24 hours (monitor 437371, 2002-03-21) is a reading at the
    # instrument's ceiling: a range_limit review hour with its value kept, not stuck.
    output = qc_pollutant_frame(_loaded([565.0, *([995.0] * 24), 550.0], pollutant="PM10"))
    plateau = output.iloc[1:25]

    assert not output["flag_stuck"].any()
    assert plateau["flag_range_limit"].all()
    assert plateau["qc_status"].eq("review").all()
    assert plateau["qc_flags"].eq("flatline|range_limit").all()
    assert plateau["value_analysis"].eq(995.0).all()


def test_zero_run_72h_masked_and_40h_not_masked() -> None:
    zero_72 = qc_pollutant_frame(_loaded([0.0] * 72, pollutant="PM10"))
    zero_40 = qc_pollutant_frame(_loaded([0.0] * 40, pollutant="PM10"))

    assert zero_72["flag_stuck"].all()
    assert zero_72["value_analysis"].isna().all()
    assert not zero_40["flag_stuck"].any()
    assert zero_40["qc_status"].eq("pass").all()
    assert zero_40["value_analysis"].eq(0.0).all()


def test_gases_are_never_masked_as_stuck() -> None:
    output = qc_pollutant_frame(_loaded([0.05] * 48, pollutant="O3"))

    assert not output["flag_stuck"].any()
    assert output["qc_status"].eq("review").all()
    assert output["value_analysis"].notna().all()


def test_value_raw_unchanged_and_row_count_preserved() -> None:
    values = [12.0, None, -999.0, -3.0, 12.0, 15.0, 80.0, 14.0, 2500.0, 0.0]
    data = _loaded(
        values,
        monitors=["A"] * 4 + ["B", "B"] + ["A"] * 4,
        hours=[0, 1, 2, 3, 5, 5, 4, 5, 6, 7],
        partner=[20.0] * len(values),
    )
    original = data.copy(deep=True)

    output = qc_pollutant_frame(data)

    assert len(output) == len(data)
    assert output.columns.tolist() == OUTPUT_COLUMNS
    assert output["source_record_id"].tolist() == data["source_record_id"].tolist()
    pd.testing.assert_series_equal(output["value_raw"], original["value_raw"])
    pd.testing.assert_frame_equal(data, original)
    # Only invalid and stuck rows lose their analysis value.
    reported = output["value_raw"].notna()
    lost = output["value_analysis"].isna() & reported
    assert lost.equals(output["qc_status"].isin(["invalid", "stuck_instrument"]) & reported)
    assert output.loc[[1, 2, 3, 4, 5], "qc_status"].eq("invalid").all()


def test_unparseable_time_and_missing_monitor_are_invalid_without_series_flags() -> None:
    # Rows 5-7 each hold an 80 that would be a spike between the 10s of monitor A if it
    # were scored, but row 5 has no parseable hour start and rows 6-7 have a blank or no
    # monitor id. Monitor B (row 8) comes after them so a blank id is not the last one.
    data = _loaded(
        [10.0, 10.0, 10.0, 10.0, 10.0, 80.0, 80.0, 80.0, 10.0],
        monitors=["A"] * 6 + ["", None, "B"],
        hours=[0, 1, 3, 4, 5, 2, 2, 2, 0],
    )
    data.loc[5, "observation_start"] = pd.NaT

    output = qc_pollutant_frame(data)

    assert output["flag_missing"].tolist() == [False] * 5 + [True, False, False, False]
    assert output["flag_monitor_missing"].tolist() == [False] * 6 + [True, True, False]
    invalid = output.iloc[5:8]
    assert invalid["qc_status"].eq("invalid").all()
    assert invalid["value_analysis"].isna().all()
    assert invalid["run_hours"].isna().all()
    series_flags = FLAG_COLUMNS[FLAG_COLUMNS.index("flag_flatline") :]
    assert not output[series_flags].to_numpy().any()
    # Rows without a key are never duplicates, and the valid monitors' hours stay clean.
    assert not output["flag_duplicate"].any()
    assert output.loc[[0, 1, 2, 3, 4, 8], "qc_status"].eq("pass").all()


def test_clean_stage_runs_without_attributes_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert "attributes_path" not in inspect.signature(clean_qc_partitions).parameters
    read_parquet = pd.read_parquet

    def no_attributes(path, *args, **kwargs):
        assert "attributes" not in Path(path).name, f"QC read {path}"
        return read_parquet(path, *args, **kwargs)

    monkeypatch.setattr(pd, "read_parquet", no_attributes)
    canonical_dir = _write_canonical(tmp_path, {2024: _canonical_year(2024)})

    manifest = _clean(tmp_path, canonical_dir)

    assert {(record["year"], record["pollutant"]) for record in manifest["partitions"]} == {
        (2024, "PM10"),
        (2024, "PM25"),
    }
    assert manifest["total_rows"] == 2 * 96
    output = pd.read_parquet(
        tmp_path / "hourly_qc" / "year=2024" / "pollutant=PM25" / "air_quality_hourly_qc.parquet"
    )
    assert output.columns.tolist() == OUTPUT_COLUMNS
    assert output["qc_status"].eq("pass").all()
    record = _record(manifest, 2024, "PM25")
    assert record["status"] == "written"
    assert record["stage_version"] == QC_STAGE_VERSION
    assert record["flag_counts"]["flag_missing"] == 0
    assert record["rules_sha256"] == manifest["rules_sha256"]
    assert {"producer", "max_rss_mb", "inputs_fingerprint"}.issubset(record)


def test_load_reads_the_colocated_partner_from_the_same_rows(tmp_path: Path) -> None:
    canonical = _canonical_year(2024)
    canonical_dir = _write_canonical(tmp_path, {2024: canonical})
    manifest = load_canonical_manifest(canonical_dir)
    rules = RuleConfig()

    assert rules.partner("PM25") == "PM10"
    loaded = load_canonical_pollutant(
        manifest, year=2024, pollutant="PM25", partner=rules.partner("PM25")
    )
    pd.testing.assert_series_equal(loaded["value_raw"], canonical["PM25"], check_names=False)
    pd.testing.assert_series_equal(
        loaded["partner_value_raw"], canonical["PM10"], check_names=False
    )
    # PM10 is not checked against PM2.5 (aq-Q5), so it reads no partner.
    assert rules.partner("PM10") is None
    loaded = load_canonical_pollutant(manifest, year=2024, pollutant="PM10", partner=None)
    assert "partner_value_raw" not in loaded.columns


def test_clean_stage_checks_spikes_against_the_colocated_instrument(tmp_path: Path) -> None:
    canonical = _with_pm25_spikes(_canonical_year(2024))
    canonical_dir = _write_canonical(tmp_path, {2024: canonical})
    hours = len(canonical) // 2

    manifest = _clean(tmp_path, canonical_dir)

    pm25 = _partition(tmp_path, 2024, "PM25")
    assert pm25.index[pm25["flag_spike"]].tolist() == [10, hours + 20]
    assert pm25.index[pm25["flag_copollutant_checked"]].tolist() == [10, hours + 20]
    # PM10 does not rise with B's spike, so that spike is unconfirmed, and its PM2.5 of
    # 100 is above B's PM10 of about 44.
    assert pm25.index[pm25["flag_spike_unconfirmed"]].tolist() == [hours + 20]
    assert pm25.index[pm25["flag_pm25_gt_pm10"]].tolist() == [hours + 20]
    pm25_counts = _record(manifest, 2024, "PM25")["flag_counts"]
    assert pm25_counts["flag_copollutant_checked"] == 2
    assert pm25_counts["flag_spike_unconfirmed"] == 1
    assert pm25_counts["flag_pm25_gt_pm10"] == 1

    # A's PM10 spike (200 against about 41) is flagged but not checked against PM2.5
    # (aq-Q5). PM2.5 > PM10 is a PM2.5 flag only: the PM10 partition never sets it.
    pm10 = _partition(tmp_path, 2024, "PM10")
    assert pm10.index[pm10["flag_spike"]].tolist() == [10]
    assert not pm10["flag_copollutant_checked"].any()
    assert not pm10["flag_spike_unconfirmed"].any()
    assert not pm10["flag_pm25_gt_pm10"].any()
    assert _record(manifest, 2024, "PM10")["flag_counts"]["flag_pm25_gt_pm10"] == 0
    # Qualifier flags never mask.
    assert pm25["value_analysis"].notna().all()
    assert pm10["value_analysis"].notna().all()


def test_canonical_without_observation_start_raises(tmp_path: Path) -> None:
    canonical_dir = _write_canonical(
        tmp_path, {2024: _canonical_year(2024, observation_start=False)}
    )

    with pytest.raises(ValueError, match="observation_start"):
        _clean(tmp_path, canonical_dir, pollutants={"PM25"})


def test_stale_stage_version_partition_rebuilt_without_overwrite(tmp_path: Path) -> None:
    canonical_dir = _write_canonical(tmp_path, {2024: _canonical_year(2024)})
    first = _clean(tmp_path, canonical_dir, pollutants={"PM25"})
    assert _record(first, 2024, "PM25")["status"] == "written"

    unchanged = _clean(tmp_path, canonical_dir, pollutants={"PM25"})
    assert _record(unchanged, 2024, "PM25")["status"] == "reused"

    # A partition written by the 0.1.0 stage (stage_version 1) is rebuilt automatically.
    manifest_path = tmp_path / "hourly_qc" / "manifest.json"
    old = json.loads(manifest_path.read_text(encoding="utf-8"))
    _record(old, 2024, "PM25")["stage_version"] = 1
    manifest_path.write_text(json.dumps(old), encoding="utf-8")
    rebuilt = _clean(tmp_path, canonical_dir, pollutants={"PM25"})
    assert _record(rebuilt, 2024, "PM25")["status"] == "rebuilt_stale"
    assert _record(rebuilt, 2024, "PM25")["stage_version"] == QC_STAGE_VERSION

    # So is one whose rules changed, and overwrite forces a rebuild.
    stricter = _config(tmp_path / "stricter.yaml", spike_ratio=4.0)
    changed = _clean(tmp_path, canonical_dir, pollutants={"PM25"}, config_path=stricter)
    assert _record(changed, 2024, "PM25")["status"] == "rebuilt_stale"
    forced = _clean(
        tmp_path, canonical_dir, pollutants={"PM25"}, config_path=stricter, overwrite=True
    )
    assert _record(forced, 2024, "PM25")["status"] == "rebuilt_forced"


def test_changed_canonical_part_rebuilds_partition(tmp_path: Path) -> None:
    canonical_dir = _write_canonical(tmp_path, {2024: _canonical_year(2024)})
    _clean(tmp_path, canonical_dir, pollutants={"PM25"})

    _write_canonical(tmp_path, {2024: _canonical_year(2024, hours=72)})
    manifest = _clean(tmp_path, canonical_dir, pollutants={"PM25"})

    assert _record(manifest, 2024, "PM25")["status"] == "rebuilt_stale"
    assert _record(manifest, 2024, "PM25")["rows"] == 2 * 72


def test_changed_archive_provisional_rebuilds_partition(tmp_path: Path) -> None:
    # The canonical stage rebuilds a part when only archive_provisional changes (same
    # archive bytes, rows and stage version), e.g. after metadata.json is restored. QC
    # copies that column into every row, so its partition must follow.
    provisional = _canonical_year(2024)
    provisional["archive_provisional"] = True
    canonical_dir = _write_canonical(tmp_path, {2024: provisional})
    first = _clean(tmp_path, canonical_dir, pollutants={"PM25"})
    assert _partition(tmp_path, 2024, "PM25")["archive_provisional"].all()

    _write_canonical(tmp_path, {2024: _canonical_year(2024)})
    second = _clean(tmp_path, canonical_dir, pollutants={"PM25"})

    assert _record(second, 2024, "PM25")["status"] == "rebuilt_stale"
    assert (
        _record(second, 2024, "PM25")["inputs_fingerprint"]
        != _record(first, 2024, "PM25")["inputs_fingerprint"]
    )
    assert not _partition(tmp_path, 2024, "PM25")["archive_provisional"].any()


def test_missing_partition_file_is_rebuilt(tmp_path: Path) -> None:
    canonical_dir = _write_canonical(tmp_path, {2024: _canonical_year(2024)})
    _clean(tmp_path, canonical_dir, pollutants={"PM25"})
    path = (
        tmp_path / "hourly_qc" / "year=2024" / "pollutant=PM25" / "air_quality_hourly_qc.parquet"
    )
    path.unlink()

    manifest = _clean(tmp_path, canonical_dir, pollutants={"PM25"})

    assert _record(manifest, 2024, "PM25")["status"] == "rebuilt_stale"
    assert len(pd.read_parquet(path)) == 96


def test_pollutant_gone_from_canonical_removes_its_partition(tmp_path: Path) -> None:
    canonical_dir = _write_canonical(tmp_path, {2024: _canonical_year(2024)})
    _clean(tmp_path, canonical_dir)
    pm25_path = (
        tmp_path / "hourly_qc" / "year=2024" / "pollutant=PM25" / "air_quality_hourly_qc.parquet"
    )
    assert pm25_path.exists()

    # A newer canonical stage no longer reports PM2.5 for 2024.
    without_pm25 = _canonical_year(2024)
    without_pm25["PM25"] = pd.array([pd.NA] * len(without_pm25), dtype="Float64")
    _write_canonical(tmp_path, {2024: without_pm25}, stage_version=3)
    manifest = _clean(tmp_path, canonical_dir)

    assert not pm25_path.exists()
    assert manifest["removed_partitions"] == [{"year": 2024, "pollutant": "PM25"}]
    assert {(record["year"], record["pollutant"]) for record in manifest["partitions"]} == {
        (2024, "PM10")
    }
    assert _record(manifest, 2024, "PM10")["status"] == "rebuilt_stale"


def test_manifest_lists_partitions_built_with_other_rules(tmp_path: Path) -> None:
    canonical_dir = _write_canonical(
        tmp_path, {2024: _canonical_year(2024), 2025: _canonical_year(2025)}
    )
    first = _clean(tmp_path, canonical_dir, years={2024}, pollutants={"PM25"})
    assert first["partitions_with_other_rules"] == []
    assert list(first["rules_by_sha256"]) == [first["rules_sha256"]]

    stricter = _config(tmp_path / "stricter.yaml", spike_ratio=4.0)
    second = _clean(
        tmp_path, canonical_dir, years={2025}, pollutants={"PM25"}, config_path=stricter
    )

    # The top-level rules are the latest run's, but 2024 keeps the rules that built it.
    assert second["latest_run"] == {"years": [2025], "pollutants": ["PM25"]}
    assert second["rules"]["spike_ratio"] == 4.0
    assert _record(second, 2025, "PM25")["rules_sha256"] == second["rules_sha256"]
    old_sha = _record(second, 2024, "PM25")["rules_sha256"]
    assert old_sha == first["rules_sha256"] != second["rules_sha256"]
    assert second["partitions_with_other_rules"] == [
        {"year": 2024, "pollutant": "PM25", "rules_sha256": old_sha}
    ]
    assert second["rules_by_sha256"][old_sha]["spike_ratio"] == 3.0
    assert second["rules_by_sha256"][second["rules_sha256"]]["spike_ratio"] == 4.0

    # Rebuilding 2024 with the latest rules leaves no mixed set.
    third = _clean(tmp_path, canonical_dir, pollutants={"PM25"}, config_path=stricter)
    assert third["partitions_with_other_rules"] == []
    assert list(third["rules_by_sha256"]) == [third["rules_sha256"]]


def test_second_year_leaves_first_year_partition_untouched(tmp_path: Path) -> None:
    canonical_dir = _write_canonical(
        tmp_path, {2024: _canonical_year(2024), 2025: _canonical_year(2025)}
    )
    first = _clean(tmp_path, canonical_dir, years={2024}, pollutants={"PM25"})
    first_path = (
        tmp_path / "hourly_qc" / "year=2024" / "pollutant=PM25" / "air_quality_hourly_qc.parquet"
    )
    before = (first_path.stat().st_mtime_ns, first_path.read_bytes())

    second = _clean(tmp_path, canonical_dir, years={2025}, pollutants={"PM25"})

    assert (first_path.stat().st_mtime_ns, first_path.read_bytes()) == before
    assert _record(second, 2024, "PM25") == _record(first, 2024, "PM25")
    assert _record(second, 2025, "PM25")["status"] == "written"


def test_config_with_model_section_raises(tmp_path: Path) -> None:
    config = tmp_path / "old.yaml"
    config.write_text(
        yaml.safe_dump({"rules": {}, "model": {"n_estimators": 200}, "spatial": {}}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="random-forest and spatial QC were removed in 0.2.0"):
        QCConfig.from_yaml(config)


def test_importing_qc_does_not_import_sklearn() -> None:
    source_root = Path(nzk_airquality.__file__).resolve().parents[1]
    code = (
        "import importlib.util, sys\n"
        "import nzk_airquality.qc, nzk_airquality.qc_rules\n"
        "for module in ('attributes', 'station_crosswalk'):\n"
        "    assert 'nzk_airquality.' + module not in sys.modules, 'QC imports ' + module\n"
        "import nzk_airquality.pipeline, nzk_airquality.workflow\n"
        "assert 'sklearn' not in sys.modules, 'sklearn was imported'\n"
        "for removed in ('features', 'anomaly_model', 'spatial_validation'):\n"
        "    assert importlib.util.find_spec('nzk_airquality.' + removed) is None, removed\n"
    )
    environment = dict(os.environ)
    environment["PYTHONPATH"] = os.pathsep.join(
        [str(source_root), *filter(None, [environment.get("PYTHONPATH")])]
    )

    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, env=environment
    )

    assert result.returncode == 0, result.stderr
