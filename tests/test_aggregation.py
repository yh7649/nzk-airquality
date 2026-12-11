"""The aggregate stage: monitor-hour collapse, completeness rule, companion means, reuse."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from nzk_airquality import aggregation
from nzk_airquality.aggregation import (
    HOUR_COUNT_COLUMNS,
    AggregationConfig,
    aggregate_qc_partitions,
    aggregation_method,
    annual_pm_summaries,
    annual_pm_table,
    collapse_monitor_hours,
    daily_pm_summaries,
    dust_day_columns,
    dust_source_path,
    load_dust_days,
    monthly_summaries,
    quarterly_pm_summaries,
)
from nzk_airquality.canonical import _parse_airkorea_datetime, canonicalize_archives
from nzk_airquality.qc import clean_qc_partitions, qc_pollutant_frame
from nzk_airquality.qc_rules import FLAG_COLUMNS

CONFIG = AggregationConfig()
DUST_SOURCE = {
    "url": "https://example.org/official-dust-days",
    "publisher": "Korea Meteorological Administration",
    "retrieved_at": "2026-11-12",
    "period_start": "2023-01-01",
    "period_end": "2024-12-31",
}


def _hourly(
    starts: pd.DatetimeIndex,
    values: object,
    *,
    monitor: str = "A",
    year: int = 2024,
    pollutant: str = "PM25",
    analysis: object | None = None,
    **flags: object,
) -> pd.DataFrame:
    """Hourly QC rows. flag_missing defaults to blank or -999, and value_analysis to
    value_raw masked where missing."""
    starts = pd.DatetimeIndex(starts)
    count = len(starts)
    raw = np.asarray(values, dtype="float64") * np.ones(count)
    missing = np.asarray(flags.pop("flag_missing", np.isnan(raw) | (raw == -999.0)), dtype=bool)
    if analysis is None:
        analysis = np.where(missing, np.nan, raw)
    frame = pd.DataFrame(
        {
            "reporting_year": pd.array([year] * count, dtype="Int64"),
            "station_id": pd.array([monitor] * count, dtype="string"),
            "observation_start": starts,
            "pollutant": pollutant,
            "unit": "ug/m3",
            "value_raw": pd.array(raw, dtype="Float64"),
            "value_analysis": pd.array(np.asarray(analysis, dtype="float64"), dtype="Float64"),
            "archive_provisional": False,
        }
    )
    for column in FLAG_COLUMNS:
        frame[column] = np.broadcast_to(np.asarray(flags.get(column, False), dtype=bool), count)
    frame["flag_missing"] = np.broadcast_to(missing, count)
    return frame


def _year_hours(year: int) -> pd.DatetimeIndex:
    return pd.date_range(f"{year}-01-01 00:00", f"{year}-12-31 23:00", freq="h")


def _dust_list(
    folder: Path, columns: dict[str, list[str]], source: dict | None, name: str = "dust.csv"
) -> Path:
    path = folder / name
    pd.DataFrame(columns).to_csv(path, index=False)
    if source is not None:
        dust_source_path(path).write_text(json.dumps(source), encoding="utf-8")
    return path


def _statuses(manifest_path: Path) -> dict[tuple[int, str], str]:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    return {
        (record["year"], record["pollutant"]): record["status"]
        for record in manifest["partitions"]
    }


def test_collapse_masks_hour_if_any_twin_masked() -> None:
    hours = ["00", "00", "01", "01", "02", "02", "03", "03", "04"]
    starts = pd.to_datetime([f"2024-01-01 {hour}:00" for hour in hours])
    raw = [20.0, -5.0, 30.0, np.nan, 40.0, -999.0, 50.0, 50.0, 60.0]
    # QC masked the negative twin (00) and a stuck twin (03). A blank (01) or sentinel
    # (02) twin is missing, not masked.
    analysis = [20.0, np.nan, 30.0, np.nan, 40.0, np.nan, np.nan, 50.0, 60.0]
    twin = [True] * 8 + [False]
    frame = _hourly(
        starts,
        raw,
        analysis=analysis,
        flag_negative=[False, True, *[False] * 7],
        flag_stuck=[*[False] * 6, True, False, False],
        flag_spike=[*[False] * 7, True, False],
        flag_duplicate=twin,
    )

    collapsed = collapse_monitor_hours(frame).set_index("observation_start").sort_index()
    hour = collapsed.loc

    assert len(collapsed) == 5
    assert collapsed["source_row_count"].tolist() == [2, 2, 2, 2, 1]
    # Averaging 20 with the masked twin would have given 20: the mask holds instead.
    assert np.isnan(hour[pd.Timestamp("2024-01-01 00:00"), "value_analysis"])
    assert hour[pd.Timestamp("2024-01-01 00:00"), "value_raw"] == 7.5
    assert hour[pd.Timestamp("2024-01-01 00:00"), "flag_negative"]
    assert hour[pd.Timestamp("2024-01-01 01:00"), "value_analysis"] == 30.0
    # The sentinel twin is missing: it enters neither value.
    assert hour[pd.Timestamp("2024-01-01 02:00"), "value_raw"] == 40.0
    assert hour[pd.Timestamp("2024-01-01 02:00"), "value_analysis"] == 40.0
    assert np.isnan(hour[pd.Timestamp("2024-01-01 03:00"), "value_analysis"])
    assert hour[pd.Timestamp("2024-01-01 03:00"), ["flag_stuck", "flag_spike"]].all()
    assert hour[pd.Timestamp("2024-01-01 04:00"), "value_analysis"] == 60.0
    assert not hour[pd.Timestamp("2024-01-01 04:00"), "flag_duplicate"]


def test_hour_24_stays_in_reporting_day_using_observation_start() -> None:
    # Both source forms: 2024's compact one and 2004's 'YYYY-MM-DD HH'. Hour 24 ends at
    # 00:00 of the next day (and, on 31 December, of the next year) but starts at 23:00.
    compact = pd.Series([f"20240101{hour:02d}" for hour in range(1, 25)])
    dashed = pd.Series([f"2004-12-31 {hour:02d}" for hour in range(1, 25)])
    frames = []
    for raw_times, monitor, year, next_midnight in (
        (compact, "A", 2024, "2024-01-02"),
        (dashed, "B", 2004, "2005-01-01"),
    ):
        ending = _parse_airkorea_datetime(raw_times)
        assert ending.iloc[-1] == pd.Timestamp(next_midnight)
        frames.append(
            _hourly(
                ending - pd.Timedelta(hours=1),
                np.arange(1, 25, dtype=float),
                monitor=monitor,
                year=year,
            )
        )
    hourly = pd.concat(frames, ignore_index=True)

    daily = daily_pm_summaries(hourly, CONFIG).set_index("station_id")
    monthly_raw, monthly_qc = monthly_summaries(hourly)
    _, _, annual = annual_pm_table(collapse_monitor_hours(hourly), CONFIG)

    assert daily.loc["A", "date"] == pd.Timestamp("2024-01-01")
    assert daily.loc["B", "date"] == pd.Timestamp("2004-12-31")
    assert daily["valid_hours"].tolist() == [24, 24]
    assert daily["daily_valid"].all()
    months = monthly_qc.set_index("station_id")["month"]
    assert months.to_dict() == {
        "A": pd.Timestamp("2024-01-01"),
        "B": pd.Timestamp("2004-12-01"),
    }
    assert monthly_raw["hours"].tolist() == [24, 24]
    assert annual.set_index("station_id")["hours_observed"].to_dict() == {"A": 24, "B": 24}

    with pytest.raises(ValueError, match="hourly QC lacks observation_start"):
        daily_pm_summaries(hourly.drop(columns="observation_start"), CONFIG)


def test_monthly_raw_excludes_sentinels() -> None:
    starts = pd.date_range("2005-03-01 00:00", periods=4, freq="h")
    frame = _hourly(starts, [10.0, -999.0, 20.0, np.nan], year=2005, pollutant="PM10")

    monthly_raw, monthly_qc = monthly_summaries(frame)

    raw = monthly_raw.iloc[0]
    assert raw["value"] == 15.0
    assert (raw["hours"], raw["hours_observed"], raw["hours_listed"]) == (2, 2, 4)
    assert monthly_qc.iloc[0]["value"] == 15.0
    # The source rows are untouched: the sentinel is still in value_raw.
    assert frame["value_raw"].min() == -999.0

    # Plain float64 values (QC parquet gives nullable Float64) give the same result, and
    # the collapse writes into its own copy, never into the caller's frame.
    plain = frame.assign(
        value_raw=frame["value_raw"].astype("float64"),
        value_analysis=frame["value_analysis"].astype("float64"),
    )
    before = plain["value_raw"].to_numpy(copy=True)
    plain_raw, plain_qc = monthly_summaries(plain)
    assert (plain_raw.iloc[0]["value"], plain_qc.iloc[0]["value"]) == (15.0, 15.0)
    assert collapse_monitor_hours(plain)["value_raw"].isna().sum() == 2
    np.testing.assert_array_equal(plain["value_raw"].to_numpy(), before)


def test_hour_counts_follow_each_qc_flag() -> None:
    """Every hours_* column, on one PM10 series run through the real QC rules.

    Hour layout (hour n is 2024-01-01 00:00 + n h, and other hours vary 40-60, never
    repeating): 10-39 stuck at 61 (30 h, also flatline), 50 and 52 negative, 60 a -999
    sentinel, 70 two conflicting rows, 80-89 two identical rows each, 100 a spike, 120-121
    a repeated 950 (range limit), 140-142 above 2000 (extreme), 150 blank, 160-174 a 15 h
    flatline that is not stuck, 180 a dropout, and 200-271 zero for 72 h (stuck, not
    flatline).
    PM10 is not checked against PM2.5 (aq-Q5), so no excursion is unconfirmed.
    """
    hours = np.arange(300)
    values = 40.0 + 5.0 * (hours % 5)
    values[10:40] = 61.0
    values[[50, 52, 60, 100, 150]] = [-5.0, -3.0, -999.0, 300.0, np.nan]
    values[[120, 121, 140, 141, 142]] = [950.0, 950.0, 2500.0, 2400.0, 2300.0]
    values[160:175] = 70.0
    values[175:186] = 150.0 + 5.0 * np.arange(11)
    values[180] = 10.0
    values[200:272] = 0.0
    partner = 20.0 + 2.0 * (hours % 5)
    # The second rows: one conflicting with hour 70, ten repeating hours 80-89.
    twin_hours = np.array([70, *range(80, 90)])
    twin_values = np.array([47.0, *values[80:90]])
    offsets = np.concatenate([hours, twin_hours])
    starts = pd.Timestamp("2024-01-01 00:00") + pd.to_timedelta(offsets, unit="h")
    loaded = pd.DataFrame(
        {
            "source_record_id": [f"2024:00:{index + 2}" for index in range(len(offsets))],
            "reporting_year": pd.array([2024] * len(offsets), dtype="Int64"),
            "station_id": "111121",
            "datetime": starts + pd.Timedelta(hours=1),
            "observation_start": starts,
            "measurement_datetime_raw": "",
            "archive_provisional": False,
            "value_raw": pd.array(np.concatenate([values, twin_values]), dtype="Float64"),
            "partner_value_raw": pd.array(
                np.concatenate([partner, partner[twin_hours]]), dtype="Float64"
            ),
            "pollutant": "PM10",
            "unit": "ug/m3",
        }
    )

    collapsed = collapse_monitor_hours(qc_pollutant_frame(loaded))
    _, _, annual = annual_pm_table(collapsed, CONFIG)

    assert len(collapsed) == 300
    counts = annual.iloc[0][HOUR_COUNT_COLUMNS].astype(int).to_dict()
    assert counts == {
        # Every hour but the sentinel (60) and the blank (150).
        "hours_observed": 298,
        # Less 2 negative, 1 conflicting, 30 + 72 stuck.
        "hours_valid": 193,
        # Negative (50, 52) and conflicting (70). Missing hours are not counted here.
        "hours_invalid_nonmissing": 3,
        # Both stuck runs, including the zero run that is not a flatline.
        "hours_masked_stuck": 102,
        # Valid hours only: 10 duplicates, spike, dropout, 2 range limit, 3 extreme, 15
        # flatline. The stuck hours' flatline flag and the conflicting twins'
        # duplicate flag are on masked hours, so they are not review.
        "hours_review": 32,
        "hours_spike": 2,
        "hours_spike_unconfirmed": 0,
        "hours_range_limit": 2,
        "hours_extreme": 3,
        # The 30 h stuck run and the 15 h one. Zero is below the resolution floor.
        "hours_flatline": 45,
    }


def test_three_quarter_monitor_not_ready_and_annual_mean_is_mean_of_four_quarter_means() -> None:
    starts = _year_hours(2024)
    values = starts.quarter.to_numpy() * 10.0
    complete = _hourly(starts, values, monitor="A")
    without_q3 = _hourly(starts, np.where(starts.quarter == 3, np.nan, values), monitor="B")

    _, quarterly, annual = annual_pm_table(
        collapse_monitor_hours(pd.concat([complete, without_q3])), CONFIG
    )
    rows = annual.set_index("station_id")

    assert quarterly["expected_days"].tolist()[:4] == [91, 91, 92, 92]
    assert rows.loc["A", "valid_quarters"] == 4
    assert rows.loc["A", "analysis_ready"]
    # The mean of the four quarterly means, not of the days (9170 / 366 = 25.05).
    assert rows.loc["A", "annual_mean"] == 25.0
    assert rows.loc["A", "annual_mean_valid_days_available"] == pytest.approx(9170 / 366)
    assert rows.loc["B", "valid_quarters"] == 3
    assert not rows.loc["B", "analysis_ready"]
    assert np.isnan(rows.loc["B", "annual_mean"])
    assert rows.loc["B", "annual_mean_quarter_weighted_available"] == pytest.approx(70 / 3)
    assert rows.loc["A", "hours_valid"] == 8784
    assert rows.loc["B", "hours_valid"] == 8784 - 92 * 24
    assert rows.loc["B", "hours_observed"] == rows.loc["B", "hours_valid"]


def test_aggregation_method_records_four_quarters() -> None:
    expected = (
        "mean_of_4_valid_quarterly_means; daily_requires_75%_hours; "
        "quarter_requires_75%_days; requires_4_valid_quarters (40 CFR 50 App. N structure)"
    )
    assert aggregation_method(CONFIG) == expected
    three = AggregationConfig(required_valid_quarters=3)
    assert "requires_3_valid_quarters" in aggregation_method(three)
    assert not aggregation_method(three).startswith("mean_of_4")

    dates = pd.date_range("2024-01-01", "2024-12-31", freq="D")
    daily = pd.DataFrame(
        {
            "reporting_year": 2024,
            "station_id": "A",
            "date": dates,
            "pollutant": "PM25",
            "unit": "ug/m3",
            "daily_mean": 10.0,
            "daily_valid": True,
            "valid_hours": 24,
            "archive_provisional": False,
        }
    )
    annual = annual_pm_summaries(daily, quarterly_pm_summaries(daily, CONFIG), CONFIG)
    assert annual["aggregation_method"].tolist() == [expected]


def test_annual_mean_excl_unconfirmed_spikes_masks_only_unconfirmed_hours() -> None:
    starts = _year_hours(2024)
    unconfirmed_at = pd.Timestamp("2024-02-10 12:00")
    confirmed_at = pd.Timestamp("2024-08-10 12:00")
    spike = (starts == unconfirmed_at) | (starts == confirmed_at)
    unconfirmed = starts == unconfirmed_at
    values = np.where(spike, 100.0, 10.0)
    monitor_a = _hourly(
        starts,
        values,
        flag_spike=spike,
        flag_copollutant_checked=spike,
        flag_spike_unconfirmed=unconfirmed,
    )
    # C has exactly 18 valid hours a day. In Q1 one of them is an unconfirmed spike, so
    # without those hours Q1 falls below 75% of hours on every day.
    c_spike = (starts.quarter == 1) & (starts.hour == 0)
    monitor_c = _hourly(
        starts,
        np.where(starts.hour < 18, 10.0, np.nan),
        monitor="C",
        flag_spike=c_spike,
        flag_copollutant_checked=c_spike,
        flag_spike_unconfirmed=c_spike,
    )

    _, _, annual = annual_pm_table(
        collapse_monitor_hours(pd.concat([monitor_a, monitor_c])), CONFIG
    )
    rows = annual.set_index("station_id")

    spike_day = (23 * 10 + 100) / 24
    q1_with_spike = (90 * 10 + spike_day) / 91
    q3_with_spike = (91 * 10 + spike_day) / 92
    assert rows.loc["A", "annual_mean"] == pytest.approx(
        (q1_with_spike + 10 + q3_with_spike + 10) / 4
    )
    # Only the unconfirmed hour leaves, and the confirmed spike stays in.
    assert rows.loc["A", "annual_mean_excl_unconfirmed_spikes"] == pytest.approx(
        (10 + 10 + q3_with_spike + 10) / 4
    )
    assert rows.loc["A", ["hours_spike", "hours_spike_unconfirmed", "hours_review"]].tolist() == [
        2,
        1,
        2,
    ]
    assert rows.loc["A", "hours_valid"] == 8784
    assert rows.loc["C", "analysis_ready"]
    assert rows.loc["C", "annual_mean"] == 10.0
    assert np.isnan(rows.loc["C", "annual_mean_excl_unconfirmed_spikes"])
    assert set(HOUR_COUNT_COLUMNS).issubset(annual.columns)


def test_dust_list_sets_dust_days_and_excl_mean_with_completeness_on_non_dust_days(
    tmp_path: Path,
) -> None:
    starts = _year_hours(2024)
    days = starts.normalize()
    dust_dates = ["2024-03-01", "2024-03-02", "2024-03-03", "2024-03-04", "2024-03-05"]
    on_dust = days.isin(pd.to_datetime(dust_dates))
    # B has no data on the five dust days nor on 1-20 January: 66 of Q1's 91 days, so Q1
    # fails (72.5%) on the calendar but passes on the 86 days without dust (76.7%).
    b_missing = on_dust | days.isin(pd.date_range("2024-01-01", periods=20, freq="D"))
    hourly = pd.concat(
        [
            _hourly(starts, np.where(on_dust, 200.0, 20.0), monitor="A"),
            _hourly(starts, np.where(b_missing, np.nan, 20.0), monitor="B"),
            _hourly(starts, 20.0, monitor="C"),
            _hourly(starts, 20.0, monitor="D"),
        ]
    )
    daily, _, annual = annual_pm_table(collapse_monitor_hours(hourly), CONFIG)
    regions = {"A": "KR-11", "B": "KR-11", "C": "KR-26", "D": None}
    monitors = annual.assign(admin_region=annual["station_id"].map(regions).astype("string"))
    by_region = _dust_list(
        tmp_path,
        {
            "date": [*dust_dates, "2024-04-10", "2023-04-10"],
            "admin_region": ["KR-11"] * 5 + ["KR-26", "KR-26"],
        },
        DUST_SOURCE,
    )

    columns = dust_day_columns(daily, monitors, load_dust_days(by_region), CONFIG)
    rows = columns.set_index("station_id")
    base = annual.set_index("station_id")

    assert base.loc["A", "annual_mean"] > 20.0
    assert rows.loc["A", "dust_days"] == 5
    assert rows.loc["A", "annual_mean_excl_dust"] == pytest.approx(20.0)
    assert not base.loc["B", "analysis_ready"]
    assert rows.loc["B", "dust_days"] == 5
    assert rows.loc["B", "annual_mean_excl_dust"] == pytest.approx(20.0)
    # Only the 2024 date of KR-26 applies to a 2024 monitor-year.
    assert rows.loc["C", "dust_days"] == 1
    # No region: its dust days are unknown, so both columns stay missing.
    assert pd.isna(rows.loc["D", "dust_days"])
    assert np.isnan(rows.loc["D", "annual_mean_excl_dust"])

    national = _dust_list(tmp_path, {"date": dust_dates}, DUST_SOURCE, name="national.csv")
    every = dust_day_columns(daily, annual, load_dust_days(national), CONFIG)
    assert every["dust_days"].tolist() == [5, 5, 5, 5]
    assert every.set_index("station_id").loc["D", "annual_mean_excl_dust"] == pytest.approx(20.0)


def test_dust_list_leaves_years_outside_its_period_missing(tmp_path: Path) -> None:
    # Real dust-level values on 8-9 April 2005, but the list covers 2021 only.
    hourly = []
    for year, monitor in ((2005, "A"), (2021, "B")):
        starts = _year_hours(year)
        days = starts.normalize()
        dusty = days.isin(pd.to_datetime([f"{year}-04-08", f"{year}-04-09"]))
        hourly.append(_hourly(starts, np.where(dusty, 400.0, 50.0), monitor=monitor, year=year))
    daily, _, annual = annual_pm_table(collapse_monitor_hours(pd.concat(hourly)), CONFIG)
    only_2021 = _dust_list(
        tmp_path,
        {"date": ["2021-04-08", "2021-04-09"]},
        {**DUST_SOURCE, "period_start": "2021-01-01", "period_end": "2021-12-31"},
    )

    dust = load_dust_days(only_2021)
    rows = dust_day_columns(daily, annual, dust, CONFIG).set_index("reporting_year")

    assert dust.record["years_covered"] == [2021]
    assert (dust.record["period_start"], dust.record["period_end"]) == (
        "2021-01-01",
        "2021-12-31",
    )
    assert annual.set_index("reporting_year").loc[2005, "annual_mean"] > 50.0
    # 2005 is outside the list: its dust days are unknown, not zero.
    assert pd.isna(rows.loc[2005, "dust_days"])
    assert np.isnan(rows.loc[2005, "annual_mean_excl_dust"])
    assert rows.loc[2021, "dust_days"] == 2
    assert rows.loc[2021, "annual_mean_excl_dust"] == pytest.approx(50.0)

    # A period that starts or ends inside a year leaves that year uncovered.
    partial = _dust_list(
        tmp_path,
        {"date": ["2021-04-08"]},
        {**DUST_SOURCE, "period_start": "2021-03-01", "period_end": "2022-06-30"},
        name="partial.csv",
    )
    assert load_dust_days(partial).covered_years() == []
    partial_rows = dust_day_columns(daily, annual, load_dust_days(partial), CONFIG)
    assert partial_rows["dust_days"].isna().all()

    # The period is required, and every listed date must fall inside it.
    no_period = {key: DUST_SOURCE[key] for key in ("url", "publisher", "retrieved_at")}
    for name, columns, source, message in (
        ("no_period.csv", {"date": ["2021-04-08"]}, no_period, "period_start"),
        (
            "outside.csv",
            {"date": ["2021-04-08", "2020-05-01"]},
            {**DUST_SOURCE, "period_start": "2021-01-01", "period_end": "2021-12-31"},
            "1 listed date",
        ),
        (
            "reversed.csv",
            {"date": ["2021-04-08"]},
            {**DUST_SOURCE, "period_start": "2021-12-31", "period_end": "2021-01-01"},
            "after period_end",
        ),
    ):
        with pytest.raises(ValueError, match=message):
            load_dust_days(_dust_list(tmp_path, columns, source, name=name))


def test_dust_list_without_source_url_refused(tmp_path: Path, stage_chain) -> None:
    without_url = _dust_list(
        tmp_path,
        {"date": ["2024-03-01"]},
        {"publisher": "Korea Meteorological Administration", "retrieved_at": "2026-11-12"},
    )
    with pytest.raises(ValueError, match="no url"):
        load_dust_days(without_url)
    without_record = _dust_list(tmp_path, {"date": ["2024-03-01"]}, None, name="bare.csv")
    with pytest.raises(ValueError, match="no source record"):
        load_dust_days(without_record)
    tampered = _dust_list(
        tmp_path, {"date": ["2024-03-01"]}, {**DUST_SOURCE, "sha256": "0" * 64}, name="t.csv"
    )
    with pytest.raises(ValueError, match="does not match"):
        load_dust_days(tampered)

    # The stage refuses the list before it builds anything.
    kwargs = stage_chain(tmp_path / "chain")
    with pytest.raises(ValueError, match="no url"):
        aggregate_qc_partitions(dust_days_path=without_url, **kwargs)
    assert not (kwargs["aggregate_dir"] / "manifest.json").exists()


def test_no_dust_list_columns_present_and_na(tmp_path: Path, stage_chain) -> None:
    kwargs = stage_chain(tmp_path)

    aggregate_qc_partitions(**kwargs)

    annual = pd.read_parquet(kwargs["annual_parquet_path"])
    assert {"dust_days", "annual_mean_excl_dust"}.issubset(annual.columns)
    assert annual["dust_days"].isna().all()
    assert annual["annual_mean_excl_dust"].isna().all()
    sidecar = json.loads(kwargs["annual_parquet_path"].with_suffix(".json").read_text())
    assert sidecar["dust_days"] is None


def test_dust_list_reaches_the_table_without_rebuilding_partitions(
    tmp_path: Path, stage_chain
) -> None:
    kwargs = stage_chain(tmp_path)
    aggregate_qc_partitions(**kwargs)
    dust = _dust_list(tmp_path, {"date": ["2024-01-02"]}, DUST_SOURCE)

    manifest = aggregate_qc_partitions(dust_days_path=dust, **kwargs)

    assert set(_statuses(manifest).values()) == {"reused"}
    annual = pd.read_parquet(kwargs["annual_parquet_path"])
    assert annual["dust_days"].tolist() == [1] * len(annual)
    sidecar = json.loads(kwargs["annual_parquet_path"].with_suffix(".json").read_text())
    assert sidecar["dust_days"]["url"] == DUST_SOURCE["url"]
    assert sidecar["dust_days"]["sha256"]


def test_stale_stage_version_triggers_rebuild_without_overwrite(
    tmp_path: Path, stage_chain, monkeypatch: pytest.MonkeyPatch
) -> None:
    kwargs = stage_chain(tmp_path)
    keys = {(2024, "PM10"), (2024, "PM25")}

    first = aggregate_qc_partitions(**kwargs)
    assert _statuses(first) == dict.fromkeys(keys, "written")
    assert set(_statuses(aggregate_qc_partitions(**kwargs)).values()) == {"reused"}

    # New code with a new stage version: the partitions rebuild on their own.
    new_version = aggregation.AGGREGATE_STAGE_VERSION + 1
    monkeypatch.setattr(aggregation, "AGGREGATE_STAGE_VERSION", new_version)
    stale = aggregate_qc_partitions(**kwargs)
    assert _statuses(stale) == dict.fromkeys(keys, "rebuilt_stale")
    records = json.loads(stale.read_text())["partitions"]
    assert {record["stage_version"] for record in records} == {new_version}
    assert all(record["producer"]["package"] == "nzk-airquality" for record in records)
    assert set(_statuses(aggregate_qc_partitions(**kwargs)).values()) == {"reused"}

    # QC rebuilt under other rules changes the QC fingerprint, so the aggregate follows.
    config = tmp_path / "other.yaml"
    config.write_text(yaml.safe_dump({"rules": {"spike_ratio": 2.5}}), encoding="utf-8")
    clean_qc_partitions(
        canonical_dir=kwargs["canonical_dir"],
        output_dir=kwargs["final_qc_dir"],
        config_path=config,
        pollutants={"PM10", "PM25"},
    )
    rebuilt = aggregate_qc_partitions(**{**kwargs, "config_path": config})
    assert _statuses(rebuilt) == dict.fromkeys(keys, "rebuilt_stale")

    forced = aggregate_qc_partitions(overwrite=True, **{**kwargs, "config_path": config})
    assert _statuses(forced) == dict.fromkeys(keys, "rebuilt_forced")


def test_aggregate_refuses_qc_built_from_an_older_archive(
    tmp_path: Path, stage_chain, make_archive, pm_rows
) -> None:
    kwargs = stage_chain(tmp_path)
    aggregate_qc_partitions(**kwargs)
    # The archive is replaced and canonicalized again, but the clean stage is not rerun.
    rows = pm_rows(2024, {"111121": ("중구", "서울 중구 덕수궁길 15", 5.0)})
    make_archive(tmp_path / "raw", 2024, rows)
    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=kwargs["canonical_dir"])

    with pytest.raises(ValueError, match="rerun the clean stage for 2024"):
        aggregate_qc_partitions(**kwargs)


def test_partitions_built_by_older_code_are_left_out_of_the_assembled_tables(
    tmp_path: Path, stage_chain
) -> None:
    # A workspace upgraded from 0.1.0: 2023 was built by the old code, whose annual
    # partition stores some columns as Float64/Int64, and only 2024 is requested now.
    kwargs = stage_chain(tmp_path, years=(2023, 2024))
    manifest_path = aggregate_qc_partitions(**kwargs)
    fresh = pd.read_parquet(kwargs["annual_parquet_path"])
    fresh_2024 = fresh[fresh["reporting_year"].eq(2024)].reset_index(drop=True)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    for record in manifest["partitions"]:
        if record["year"] == 2023:
            record["stage_version"] = 1
            path = aggregation._resolve_path(record["annual"])
            old = pd.read_parquet(path)
            old["valid_hours"] = old["valid_hours"].astype("Int64")
            old["annual_mean_quarter_weighted_available"] = old[
                "annual_mean_quarter_weighted_available"
            ].astype("Float64")
            old.to_parquet(path, index=False)
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.warns(UserWarning, match="older code built them: 2023 PM10"):
        rerun = aggregate_qc_partitions(years={2024}, **kwargs)

    annual = pd.read_parquet(kwargs["annual_parquet_path"])
    pd.testing.assert_frame_equal(annual, fresh_2024)
    manifest = json.loads(rerun.read_text(encoding="utf-8"))
    assert manifest["outdated_partitions"] == [
        {
            "year": 2023,
            "pollutant": pollutant,
            "reason": f"aggregate stage version 1, not {aggregation.AGGREGATE_STAGE_VERSION}",
        }
        for pollutant in ("PM10", "PM25")
    ]
    # The old partitions stay on disk and in the record, to be rebuilt when requested.
    assert {(r["year"], r["stage_version"]) for r in manifest["partitions"]} == {
        (2023, 1),
        (2024, aggregation.AGGREGATE_STAGE_VERSION),
    }
    sidecar = json.loads(kwargs["annual_parquet_path"].with_suffix(".json").read_text())
    assert {record["year"] for record in sidecar["partitions"]} == {2024}
    monthly = pd.read_parquet(kwargs["monthly_qc_path"])
    assert set(monthly["reporting_year"]) == {2024}

    rebuilt = aggregate_qc_partitions(years={2023}, **kwargs)
    assert _statuses(rebuilt)[(2023, "PM25")] == "rebuilt_stale"
    assert json.loads(rebuilt.read_text(encoding="utf-8"))["outdated_partitions"] == []
    assert set(pd.read_parquet(kwargs["annual_parquet_path"])["reporting_year"]) == {2023, 2024}


def test_a_partition_over_older_qc_is_outdated() -> None:
    current = {
        "stage_version": aggregation.AGGREGATE_STAGE_VERSION,
        "qc_partition": {"stage_version": aggregation.QC_STAGE_VERSION},
    }
    assert aggregation._outdated(current) is None
    older_qc = current | {"qc_partition": {"stage_version": 2}}
    assert (
        aggregation._outdated(older_qc)
        == f"QC stage version 2, not {aggregation.QC_STAGE_VERSION}"
    )
    assert aggregation._outdated({"stage_version": None}).startswith(
        "aggregate stage version None"
    )
