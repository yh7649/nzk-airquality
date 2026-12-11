"""Monthly tables and valid annual PM10 and PM2.5 monitor means (completeness criteria
following the structure of 40 CFR Part 50, Appendix N) from the hourly QC partitions.

Time. Every grouping uses ``observation_start``, the start of the observation hour in
Korea Standard Time, written by the canonical stage. AirKorea's hour 24 (00:00 of the
next day in ``datetime``) starts at 23:00, so it stays in its own day, month, quarter and
year whatever form the archive wrote it in.

Monitor-hours. ``collapse_monitor_hours`` turns the hourly QC rows into one row per
monitor and hour start. In 2023-2026 four background stations are listed twice an hour
(under 교외대기 and 국가배경농도). Their twin rows become one hour. A missing value (blank,
NaN or a sentinel such as -999, i.e. ``flag_missing``) never enters a mean, and an hour is
masked when any of its rows reported a value that QC masked, so averaging twins can never
undo a mask.

Annual PM10 and PM2.5 means. A day needs ``daily_min_fraction`` of its 24 hours valid, a
quarter needs ``quarterly_min_fraction`` of its days valid, and ``analysis_ready`` needs
``required_valid_quarters`` valid quarters and a finalized source archive. The annual
mean is the mean of the four quarterly means (the structure of 40 CFR 50 Appendix N).
The annual table also counts the monitor-hours behind each mean (``hours_*``, inside the
reporting year) and carries sensitivity annual means that never replace ``annual_mean``:

- ``annual_mean_excl_unconfirmed_spikes``: the same rule with the spikes and dropouts
  that the PM2.5-PM10 consistency check did not confirm also left out. Only PM2.5 is
  checked (aq-Q5), so for PM10 it equals ``annual_mean``.
- ``dust_days`` and ``annual_mean_excl_dust``: the same rule without the days of an
  official Asian dust (황사) list, passed as ``dust_days_path`` with its source record.
  Completeness is then judged on the days that remain. The source record declares the
  period the list covers, and a station-year outside it, or without a list, has both
  missing.
  No list ships with the package.

Each sensitivity annual mean is missing unless its own recomputation meets the readiness rule.

Reuse. Each (year, pollutant) partition records ``stage_version``
(``AGGREGATE_STAGE_VERSION``), the producer that built it, and an ``inputs_fingerprint``
over the QC partition it read (that record's own fingerprint and stage version) and the
aggregation settings. A partition is reused only when both match and its files exist.
Otherwise it is rebuilt without ``overwrite`` (status ``rebuilt_stale``). ``overwrite``
only forces a rebuild of a current partition (``rebuilt_forced``). Partitions outside the
selected years and pollutants are left as they are. Before a QC partition is used, the
stage checks that it was built from the canonical parts its year holds now, so a table is
never built from the QC of an older archive.

Assembly. On every run the annual partitions are concatenated, the station-year
attributes (coordinates, station type, region) are merged in, and the dust columns are
added. Only partitions built at the current aggregate and QC stage versions are
assembled. One left from older code (a workspace upgraded from 0.1.0, say) is kept on
disk but left out of the tables, with a warning, and listed under
``outdated_partitions`` until its year is rebuilt, so its values and column types never
mix with the current ones. Attributes and dust days are never cached in a partition, so a
crosswalk fix or a new dust list reaches the table without rebuilding anything. The table
is written with a JSON sidecar (``<table>.json``) recording its sha256, the settings, and
for each partition the QC record, the source archive and the producer.
``handover.export_handover`` reads it.
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass, fields
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from typing import Any
import warnings

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import yaml

from nzk_airquality.attributes import DEFAULT_ATTRIBUTES_PARQUET
from nzk_airquality.canonical import (
    DEFAULT_OUTPUT_DIR as DEFAULT_CANONICAL_DIR,
)
from nzk_airquality.canonical import (
    POLLUTANTS,
    load_canonical_manifest,
)
from nzk_airquality.config.paths import AIRKOREA_PROCESSED_DIR
from nzk_airquality.provenance import portable_url, producer
from nzk_airquality.qc import (
    DEFAULT_CONFIG,
    DEFAULT_FINAL_QC_DIR,
    QC_STAGE_VERSION,
    _config_label,
    _portable_path,
    _resolve_path,
)
from nzk_airquality.qc import (
    inputs_fingerprint as qc_inputs_fingerprint,
)
from nzk_airquality.qc_rules import FLAG_COLUMNS, REVIEW_FLAGS, RuleConfig
from nzk_airquality.scrape.archives import METADATA_NAME, file_sha256

DEFAULT_AGGREGATE_DIR = AIRKOREA_PROCESSED_DIR / "aggregates"
DEFAULT_MONTHLY_RAW = AIRKOREA_PROCESSED_DIR / "air_quality_monthly_raw.parquet"
DEFAULT_MONTHLY_QC = AIRKOREA_PROCESSED_DIR / "air_quality_monthly_qc.parquet"
DEFAULT_ANNUAL_PARQUET = AIRKOREA_PROCESSED_DIR / "airkorea_annual_pm_monitor.parquet"
DEFAULT_ANNUAL_CSV = AIRKOREA_PROCESSED_DIR / "airkorea_annual_pm_monitor.csv"

# Bump whenever this stage's output values or columns can change, so stale partitions
# rebuild. 1: hour starts guessed from measurement_datetime_raw, twins averaged (0.1.0).
# 2: observation_start, masks kept through the twin collapse, sentinel-free monthly_raw,
# hour counts and sensitivity annual means (0.2.0). 3: monitor_id renamed station_id and
# site_* renamed station_*, site_type_native dropped (0.3.0).
AGGREGATE_STAGE_VERSION = 3

ANNUAL_KEYS = ["reporting_year", "station_id", "pollutant", "unit"]
HOUR_KEYS = ["reporting_year", "station_id", "observation_start", "pollutant", "unit"]
# Columns of the hourly QC partition this stage reads.
HOURLY_COLUMNS = [
    *HOUR_KEYS,
    "value_raw",
    "value_analysis",
    "archive_provisional",
    *FLAG_COLUMNS,
]
# Monitor-hours inside the reporting year, counted on the collapsed hours.
HOUR_COUNT_COLUMNS = [
    "hours_observed",
    "hours_valid",
    "hours_invalid_nonmissing",
    "hours_masked_stuck",
    "hours_review",
    "hours_spike",
    "hours_spike_unconfirmed",
    "hours_range_limit",
    "hours_extreme",
    "hours_flatline",
]
DUST_COLUMNS = ["dust_days", "annual_mean_excl_dust"]
# A dust-day list `<name>.csv` needs `<name>.csv.source.json` beside it.
DUST_SOURCE_SUFFIX = ".source.json"
DUST_SOURCE_KEYS = ("url", "publisher", "retrieved_at")
# The days the list covers (YYYY-MM-DD, inclusive). A day inside the period that the list
# does not give had no dust, and a day outside it is unknown.
DUST_PERIOD_KEYS = ("period_start", "period_end")
ADMIN_REGION_PATTERN = r"KR-\d{2}"
CFR_REFERENCE = "40 CFR 50 App. N structure"


@dataclass(frozen=True)
class AggregationConfig:
    daily_min_fraction: float = 0.75
    quarterly_min_fraction: float = 0.75
    required_valid_quarters: int = 4
    annual_pollutants: tuple[str, ...] = ("PM10", "PM25")

    def completeness_rule(self) -> dict[str, Any]:
        """The three settings that define analysis_ready and annual_mean."""
        return {
            "daily_min_fraction": float(self.daily_min_fraction),
            "quarterly_min_fraction": float(self.quarterly_min_fraction),
            "required_valid_quarters": int(self.required_valid_quarters),
        }

    def as_dict(self) -> dict[str, Any]:
        return {**self.completeness_rule(), "annual_pollutants": sorted(self.annual_pollutants)}


def load_aggregation_config(path: Path = DEFAULT_CONFIG) -> AggregationConfig:
    settings = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    values = dict(settings.get("aggregation") or {})
    unknown = sorted(set(values).difference(item.name for item in fields(AggregationConfig)))
    if unknown:
        raise ValueError(f"Unknown aggregation settings in {Path(path).name}: {unknown}")
    if "annual_pollutants" in values:
        values["annual_pollutants"] = tuple(str(name) for name in values["annual_pollutants"])
    config = AggregationConfig(**values)
    if not 0 < config.daily_min_fraction <= 1:
        raise ValueError("daily_min_fraction must be in (0, 1]")
    if not 0 < config.quarterly_min_fraction <= 1:
        raise ValueError("quarterly_min_fraction must be in (0, 1]")
    if not 1 <= config.required_valid_quarters <= 4:
        raise ValueError("required_valid_quarters must be between 1 and 4")
    other = sorted(set(config.annual_pollutants).difference(POLLUTANTS))
    if other:
        raise ValueError(f"annual_pollutants names unknown pollutants: {other}")
    return config


def aggregation_method(config: AggregationConfig) -> str:
    """The rule behind annual_mean, as written in the table's aggregation_method column."""
    quarters = config.required_valid_quarters
    mean = (
        f"mean_of_{quarters}_valid_quarterly_means"
        if quarters == 4
        else f"mean_of_at_least_{quarters}_valid_quarterly_means"
    )
    return (
        f"{mean}; "
        f"daily_requires_{config.daily_min_fraction:.0%}_hours; "
        f"quarter_requires_{config.quarterly_min_fraction:.0%}_days; "
        f"requires_{quarters}_valid_quarters ({CFR_REFERENCE})"
    )


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".part")
    partial.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    partial.replace(path)


def _atomic_csv(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".part")
    frame.to_csv(partial, index=False, encoding="utf-8-sig")
    partial.replace(path)


def _atomic_parquet(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".part")
    frame.to_parquet(partial, index=False)
    partial.replace(path)


def _float(values: pd.Series) -> np.ndarray:
    """Writable float64 copy with NaN for missing, whatever the input dtype.

    The copy is explicit: under pandas copy-on-write, ``to_numpy`` of a float64 Series
    returns a read-only view of the caller's data, and callers write into the result.
    """
    numbers = pd.to_numeric(values, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
    return np.array(numbers, dtype="float64", copy=True)


def _require_hourly_columns(columns: Any) -> None:
    present = set(columns)
    if "observation_start" not in present:
        raise ValueError("hourly QC lacks observation_start; rebuild the clean stage")
    absent = [column for column in HOURLY_COLUMNS if column not in present]
    if absent:
        raise ValueError(f"hourly QC lacks {absent}; rebuild the clean stage")


def collapse_monitor_hours(data: pd.DataFrame) -> pd.DataFrame:
    """One row per (reporting_year, station_id, observation_start, pollutant, unit).

    ``data`` is hourly QC output. Rows with no hour start or no monitor id cannot be
    placed and are left out (QC marks them invalid). For each monitor-hour:

    - ``value_raw`` is the mean of the values its rows reported, leaving out missing
      ones (``flag_missing``: blank, NaN or a sentinel such as -999), so a sentinel never
      enters a mean. It is NaN when no row reported a value.
    - ``value_analysis`` is the mean of its rows' analysis values, but NaN for the whole
      hour when any row reported a value that QC masked (negative, conflicting, stuck),
      so averaging twins can never undo a mask.
    - Every ``flag_*`` and ``archive_provisional`` is true when any row has it, and
      ``source_row_count`` is the number of rows.
    """
    _require_hourly_columns(data.columns)
    missing = data["flag_missing"].fillna(True).to_numpy(dtype=bool)
    raw = _float(data["value_raw"])
    raw[missing] = np.nan
    analysis = _float(data["value_analysis"])
    frame = data[HOUR_KEYS].reset_index(drop=True)
    frame["value_raw"] = raw
    frame["value_analysis"] = analysis
    # Unknown provenance counts as provisional.
    frame["archive_provisional"] = data["archive_provisional"].fillna(True).to_numpy(dtype=bool)
    for column in FLAG_COLUMNS:
        frame[column] = data[column].fillna(False).to_numpy(dtype=bool)
    frame["_masked"] = np.isnan(analysis) & ~missing
    placed = (
        frame["observation_start"].notna().to_numpy()
        & frame["station_id"].notna().to_numpy()
        & ~frame["flag_monitor_missing"].to_numpy()
    )
    frame = frame.loc[placed]
    twins = frame.duplicated(HOUR_KEYS, keep=False).to_numpy()
    collapsed = frame.loc[~twins].copy()
    collapsed["source_row_count"] = np.int64(1)
    if twins.any():
        merged = (
            frame.loc[twins]
            .groupby(HOUR_KEYS, observed=True, sort=False)
            .agg(
                value_raw=("value_raw", "mean"),
                value_analysis=("value_analysis", "mean"),
                _masked=("_masked", "any"),
                source_row_count=("value_raw", "size"),
                archive_provisional=("archive_provisional", "any"),
                **{column: (column, "any") for column in FLAG_COLUMNS},
            )
            .reset_index()
        )
        merged.loc[merged["_masked"].to_numpy(dtype=bool), "value_analysis"] = np.nan
        collapsed = pd.concat([collapsed, merged[collapsed.columns]], ignore_index=True)
    collapsed["source_row_count"] = collapsed["source_row_count"].astype("int64")
    return collapsed.drop(columns="_masked").reset_index(drop=True)


def _month_starts(starts: pd.Series) -> pd.Series:
    months = starts.to_numpy(dtype="datetime64[ns]").astype("datetime64[M]")
    return pd.Series(months.astype("datetime64[ns]"), index=starts.index)


def _monthly(collapsed: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    frame = collapsed[
        [
            "reporting_year",
            "station_id",
            "pollutant",
            "unit",
            "value_raw",
            "value_analysis",
            "source_row_count",
            "archive_provisional",
        ]
    ].assign(month=_month_starts(collapsed["observation_start"]))
    keys = ["reporting_year", "station_id", "month", "pollutant", "unit"]
    grouped = frame.groupby(keys, observed=True, sort=True)
    common = grouped.agg(
        hours_observed=("value_raw", "count"),
        hours_listed=("value_raw", "size"),
        source_rows=("source_row_count", "sum"),
        archive_provisional=("archive_provisional", "max"),
    )
    raw = grouped.agg(value=("value_raw", "mean"), hours=("value_raw", "count"))
    qc = grouped.agg(value=("value_analysis", "mean"), hours=("value_analysis", "count"))
    results = []
    for summary in (raw, qc):
        result = summary.join(common).reset_index()
        result["hours_expected"] = (result["month"].dt.days_in_month * 24).astype("Int64")
        result["hour_completeness"] = result["hours"] / result["hours_expected"]
        results.append(result)
    return results[0], results[1]


def monthly_summaries(hourly: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Monitor-month summaries of value_raw and of value_analysis.

    Both are computed on collapsed monitor-hours (``collapse_monitor_hours``), so the raw
    table never averages a -999 sentinel. ``hours`` counts the hours behind ``value``,
    ``hours_observed`` the hours with a reported value, and ``hours_listed`` the hours
    with any source row, blank or not.
    """
    return _monthly(collapse_monitor_hours(hourly))


def _daily(
    collapsed: pd.DataFrame,
    config: AggregationConfig,
    value_column: str = "value_analysis",
) -> pd.DataFrame:
    """Monitor-day means of ``value_column`` with the hours-per-day completeness rule."""
    date = collapsed["observation_start"].dt.normalize()
    in_year = date.dt.year.eq(collapsed["reporting_year"]).fillna(False).to_numpy(dtype=bool)
    frame = collapsed[
        ["reporting_year", "station_id", "pollutant", "unit", "value_raw", "source_row_count"]
    ].assign(
        date=date,
        value=collapsed[value_column],
        archive_provisional=collapsed["archive_provisional"],
    )
    keys = ["reporting_year", "station_id", "date", "pollutant", "unit"]
    daily = (
        frame.loc[in_year]
        .groupby(keys, observed=True, sort=True)
        .agg(
            daily_mean_available=("value", "mean"),
            valid_hours=("value", "count"),
            observed_hours=("value_raw", "count"),
            source_rows=("source_row_count", "sum"),
            archive_provisional=("archive_provisional", "max"),
        )
        .reset_index()
    )
    daily["expected_hours"] = 24
    daily["hour_completeness"] = daily["valid_hours"] / daily["expected_hours"]
    daily["daily_valid"] = daily["hour_completeness"].ge(config.daily_min_fraction)
    daily["daily_mean"] = daily["daily_mean_available"].where(daily["daily_valid"])
    return daily


def daily_pm_summaries(
    hourly: pd.DataFrame,
    config: AggregationConfig,
) -> pd.DataFrame:
    """Apply the hours-per-day rule to monitor-day PM means, grouped on observation_start.

    Only hours that start inside the reporting year are used.
    """
    return _daily(collapse_monitor_hours(hourly), config)


def _days_in_quarter(year: int, quarter: int) -> int:
    months = range((quarter - 1) * 3 + 1, quarter * 3 + 1)
    return sum(calendar.monthrange(year, month)[1] for month in months)


def _excluded_days(daily: pd.DataFrame, excluded_days: pd.DataFrame) -> pd.DataFrame:
    """Unique (reporting_year, station_id, date) inside the reporting year, typed like daily."""
    excluded = excluded_days[["reporting_year", "station_id", "date"]].drop_duplicates()
    excluded = excluded.assign(
        reporting_year=excluded["reporting_year"].astype(daily["reporting_year"].dtype),
        station_id=excluded["station_id"].astype("string"),
        date=pd.to_datetime(excluded["date"]).dt.normalize().astype(daily["date"].dtype),
    )
    in_year = excluded["date"].dt.year.eq(excluded["reporting_year"]).fillna(False)
    return excluded.loc[in_year.to_numpy(dtype=bool)].reset_index(drop=True)


def _without_days(daily: pd.DataFrame, excluded: pd.DataFrame) -> pd.DataFrame:
    if excluded.empty:
        return daily
    keys = ["reporting_year", "station_id", "date"]
    probe = daily[keys].assign(station_id=daily["station_id"].astype("string"))
    hit = probe.merge(excluded.assign(_excluded=True), on=keys, how="left")["_excluded"]
    return daily.loc[~hit.fillna(False).to_numpy(dtype=bool)]


def quarterly_pm_summaries(
    daily: pd.DataFrame,
    config: AggregationConfig,
    *,
    excluded_days: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Apply quarterly valid-day completeness and calculate quarter means.

    ``excluded_days`` (columns reporting_year, station_id, date) lists days to leave out,
    such as a monitor's dust days: they are removed from the daily means and from the
    quarter's expected days, so completeness is judged on the days that remain.
    """
    identities = (
        daily.groupby(ANNUAL_KEYS, observed=True, sort=True)
        .agg(archive_provisional=("archive_provisional", "max"))
        .reset_index()
    )
    frame = daily
    excluded_counts = None
    if excluded_days is not None:
        excluded = _excluded_days(daily, excluded_days)
        frame = _without_days(daily, excluded)
        excluded_counts = (
            excluded.assign(quarter=excluded["date"].dt.quarter.astype("Int64"))
            .groupby(["reporting_year", "station_id", "quarter"], observed=True)
            .size()
            .rename("excluded_days")
            .reset_index()
        )
    frame = frame.assign(quarter=frame["date"].dt.quarter.astype("Int64"))
    keys = ["reporting_year", "station_id", "quarter", "pollutant", "unit"]
    quarterly = (
        frame.groupby(keys, observed=True, sort=True)
        .agg(
            quarter_mean_available=("daily_mean", "mean"),
            valid_days=("daily_valid", "sum"),
            observed_days=("date", "count"),
            valid_hours=("valid_hours", "sum"),
        )
        .reset_index()
    )
    complete_grid = identities.merge(
        pd.DataFrame({"quarter": pd.Series([1, 2, 3, 4], dtype="Int64")}),
        how="cross",
    )
    quarterly = complete_grid.merge(quarterly, on=keys, how="left", validate="1:1")
    for column in ("valid_days", "observed_days", "valid_hours"):
        quarterly[column] = quarterly[column].fillna(0).astype("Int64")
    calendar_days = np.array(
        [
            _days_in_quarter(int(year), int(quarter))
            for year, quarter in zip(
                quarterly["reporting_year"], quarterly["quarter"], strict=True
            )
        ],
        dtype="int64",
    )
    excluded_in_quarter = np.zeros(len(quarterly), dtype="int64")
    if excluded_counts is not None and len(excluded_counts):
        probe = quarterly[["reporting_year", "station_id", "quarter"]].assign(
            station_id=quarterly["station_id"].astype("string")
        )
        matched = probe.merge(
            excluded_counts, on=["reporting_year", "station_id", "quarter"], how="left"
        )["excluded_days"]
        excluded_in_quarter = matched.fillna(0).to_numpy(dtype="int64")
    expected = calendar_days - excluded_in_quarter
    valid_days = quarterly["valid_days"].to_numpy(dtype="float64")
    with np.errstate(divide="ignore", invalid="ignore"):
        completeness = np.where(expected > 0, valid_days / np.maximum(expected, 1), np.nan)
    quarterly["excluded_days"] = pd.array(excluded_in_quarter, dtype="Int64")
    quarterly["expected_days"] = pd.array(expected, dtype="Int64")
    quarterly["day_completeness"] = completeness
    quarterly["quarter_valid"] = (expected > 0) & (completeness >= config.quarterly_min_fraction)
    quarterly["quarter_mean"] = quarterly["quarter_mean_available"].where(
        quarterly["quarter_valid"]
    )
    return quarterly


def annual_pm_summaries(
    daily: pd.DataFrame,
    quarterly: pd.DataFrame,
    config: AggregationConfig,
) -> pd.DataFrame:
    """Calculate equal-quarter annual PM means and strict analysis readiness."""
    annual_quarter = (
        quarterly.groupby(ANNUAL_KEYS, observed=True, sort=True)
        .agg(
            annual_mean_quarter_weighted_available=("quarter_mean", "mean"),
            valid_quarters=("quarter_valid", "sum"),
            valid_days=("valid_days", "sum"),
            expected_days=("expected_days", "sum"),
            archive_provisional=("archive_provisional", "max"),
        )
        .reset_index()
    )
    annual_daily = (
        daily.groupby(ANNUAL_KEYS, observed=True, sort=True)
        .agg(
            annual_mean_valid_days_available=("daily_mean", "mean"),
            valid_hours=("valid_hours", "sum"),
        )
        .reset_index()
    )
    annual = annual_quarter.merge(annual_daily, on=ANNUAL_KEYS, how="left", validate="1:1")
    annual["day_completeness"] = annual["valid_days"] / annual["expected_days"]
    annual["analysis_ready"] = annual["valid_quarters"].ge(
        config.required_valid_quarters
    ) & ~annual["archive_provisional"].astype(bool)
    annual["annual_mean"] = annual["annual_mean_quarter_weighted_available"].where(
        annual["analysis_ready"]
    )
    annual["aggregation_method"] = aggregation_method(config)
    return annual


def _hour_counts(collapsed: pd.DataFrame) -> pd.DataFrame:
    """The hours_* counts per station-year, on collapsed hours inside the reporting year."""
    in_year = (
        collapsed["observation_start"]
        .dt.year.eq(collapsed["reporting_year"])
        .fillna(False)
        .to_numpy(dtype=bool)
    )
    data = collapsed.loc[in_year]

    def flag(column: str) -> np.ndarray:
        return data[column].to_numpy(dtype=bool)

    valid = data["value_analysis"].notna().to_numpy()
    review = valid & data[list(REVIEW_FLAGS)].to_numpy(dtype=bool).any(axis=1)
    indicators = pd.DataFrame(
        {
            # A reported value (not blank, NaN or a sentinel).
            "hours_observed": data["value_raw"].notna().to_numpy(),
            # value_analysis present: the hours the means use.
            "hours_valid": valid,
            # A reported value that is invalid, so masked.
            "hours_invalid_nonmissing": flag("flag_negative")
            | flag("flag_duplicate_conflict")
            | flag("flag_monitor_missing"),
            "hours_masked_stuck": flag("flag_stuck") & ~valid,
            # Valid hours with a qualifier flag (qc_status 'review'), never masked.
            "hours_review": review,
            "hours_spike": flag("flag_spike") | flag("flag_dropout"),
            "hours_spike_unconfirmed": flag("flag_spike_unconfirmed"),
            "hours_range_limit": flag("flag_range_limit"),
            "hours_extreme": flag("flag_extreme"),
            "hours_flatline": flag("flag_flatline"),
        },
        index=data.index,
    ).astype("int64")
    counts = (
        pd.concat([data[ANNUAL_KEYS], indicators], axis=1)
        .groupby(ANNUAL_KEYS, observed=True, sort=True)
        .sum()
        .reset_index()
    )
    for column in HOUR_COUNT_COLUMNS:
        counts[column] = counts[column].astype("Int64")
    return counts


def annual_pm_table(
    collapsed: pd.DataFrame,
    config: AggregationConfig,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Daily, quarterly and annual tables for one pollutant-year of collapsed hours.

    The annual table gets the hour counts and ``annual_mean_excl_unconfirmed_spikes``:
    the same daily, quarterly and annual rule with ``value_analysis`` also masked where
    ``flag_spike_unconfirmed``, missing unless that variant is analysis-ready. The dust
    columns are added when the table is assembled (``dust_day_columns``).
    """
    daily = _daily(collapsed, config)
    quarterly = quarterly_pm_summaries(daily, config)
    annual = annual_pm_summaries(daily, quarterly, config)

    unconfirmed = collapsed["flag_spike_unconfirmed"].to_numpy(dtype=bool)
    if (unconfirmed & collapsed["value_analysis"].notna().to_numpy()).any():
        variant = collapsed.assign(
            value_excl_unconfirmed=collapsed["value_analysis"].mask(unconfirmed)
        )
        variant_daily = _daily(variant, config, "value_excl_unconfirmed")
        variant_annual = annual_pm_summaries(
            variant_daily, quarterly_pm_summaries(variant_daily, config), config
        )
    else:
        variant_annual = annual
    spikes = variant_annual[[*ANNUAL_KEYS, "annual_mean"]].rename(
        columns={"annual_mean": "annual_mean_excl_unconfirmed_spikes"}
    )
    annual = annual.merge(spikes, on=ANNUAL_KEYS, how="left", validate="1:1")
    annual = annual.merge(_hour_counts(collapsed), on=ANNUAL_KEYS, how="left", validate="1:1")
    for column in HOUR_COUNT_COLUMNS:
        annual[column] = annual[column].fillna(0).astype("Int64")
    return daily, quarterly, annual


@dataclass(frozen=True)
class DustDayList:
    """An official Asian dust (황사) day list and the record of where it came from.

    ``period_start`` and ``period_end`` (inclusive) are the days the list covers, as its
    source record declares them. Only a reporting year inside that period from 1 January
    to 31 December can be told apart as "no dust" rather than "not covered".
    """

    dates: pd.DataFrame  # date (KST calendar day), and admin_region when by_admin_region
    by_admin_region: bool
    record: dict[str, Any]
    period_start: pd.Timestamp
    period_end: pd.Timestamp

    def covered_years(self) -> list[int]:
        """The calendar years the declared period covers from 1 January to 31 December."""
        first = self.period_start.year + (
            0 if (self.period_start.month, self.period_start.day) == (1, 1) else 1
        )
        last = self.period_end.year - (
            0 if (self.period_end.month, self.period_end.day) == (12, 31) else 1
        )
        return list(range(first, last + 1))


def dust_source_path(path: Path) -> Path:
    """Where the source record of a dust-day list lives: ``<list>.source.json``."""
    return path.with_name(path.name + DUST_SOURCE_SUFFIX)


def load_dust_days(path: Path) -> DustDayList:
    """Read a dust-day list and its source record, and refuse a list whose source is unknown.

    The CSV has a ``date`` column (YYYY-MM-DD, Korean calendar day) and optionally an
    ``admin_region`` column (ISO 3166-2:KR, e.g. KR-11). Other columns are ignored. The
    source record ``<list>.source.json`` must give ``url``, ``publisher``,
    ``retrieved_at``, and ``period_start`` and ``period_end`` (YYYY-MM-DD, inclusive): the
    days the list covers, so that a day it does not give means no dust rather than not
    covered. Every listed date must fall inside the period. When the record also gives
    ``sha256``, the list must match it.
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Dust-day list is absent: {path}")
    source_path = dust_source_path(path)
    if not source_path.exists():
        raise ValueError(
            f"Dust-day list {path.name} has no source record {source_path.name}; give it "
            "url, publisher, retrieved_at, period_start and period_end. A list without its "
            "source is not used."
        )
    source = json.loads(source_path.read_text(encoding="utf-8"))
    if not str(source.get("url") or "").strip():
        raise ValueError(
            f"{source_path.name} gives no url for the dust-day list {path.name}; a list "
            "without a source URL is refused"
        )
    absent = [
        key
        for key in (*DUST_SOURCE_KEYS, *DUST_PERIOD_KEYS)
        if not str(source.get(key) or "").strip()
    ]
    if absent:
        raise ValueError(
            f"{source_path.name} lacks {absent} for the dust-day list {path.name}; "
            "period_start and period_end give the days the list covers (YYYY-MM-DD)"
        )
    period = {
        key: pd.to_datetime(str(source[key]).strip(), format="%Y-%m-%d", errors="coerce")
        for key in DUST_PERIOD_KEYS
    }
    unreadable = [key for key, value in period.items() if pd.isna(value)]
    if unreadable:
        raise ValueError(f"{source_path.name}: {unreadable} must be dates in YYYY-MM-DD form")
    period_start, period_end = period["period_start"], period["period_end"]
    if period_start > period_end:
        raise ValueError(f"{source_path.name}: period_start is after period_end")
    digest = file_sha256(path)
    if source.get("sha256") and str(source["sha256"]) != digest:
        raise ValueError(
            f"Dust-day list {path.name} does not match the sha256 in {source_path.name}"
        )
    frame = pd.read_csv(path, dtype="string", encoding="utf-8-sig")
    if "date" not in frame.columns:
        raise ValueError(f"Dust-day list {path.name} has no date column")
    text = frame["date"].str.strip()
    dates = pd.to_datetime(text, format="%Y-%m-%d", errors="coerce")
    if dates.isna().any():
        first = text[dates.isna()].iloc[0]
        raise ValueError(
            f"Dust-day list {path.name}: {int(dates.isna().sum())} row(s) have no date in "
            f"YYYY-MM-DD form (first: {first!r})"
        )
    outside = (dates < period_start) | (dates > period_end)
    if outside.any():
        first = text[outside].iloc[0]
        raise ValueError(
            f"Dust-day list {path.name}: {int(outside.sum())} listed date(s) fall outside "
            f"the period its source record declares, {period_start.date()} to "
            f"{period_end.date()} (first: {first!r})"
        )
    by_admin_region = "admin_region" in frame.columns
    table = pd.DataFrame({"date": dates.astype("datetime64[ns]")})
    if by_admin_region:
        regions = frame["admin_region"].str.strip()
        bad = ~regions.fillna("").str.fullmatch(ADMIN_REGION_PATTERN).fillna(False)
        if bad.any():
            raise ValueError(
                f"Dust-day list {path.name}: admin_region must be an ISO 3166-2:KR code such "
                f"as KR-11 on every row; {int(bad.sum())} row(s) are not"
            )
        table["admin_region"] = regions.astype("string")
    table = table.drop_duplicates().reset_index(drop=True)
    record = {
        "file": path.name,
        "sha256": digest,
        "rows": len(frame),
        "dates": int(table["date"].nunique()),
        "by_admin_region": by_admin_region,
        "url": portable_url(str(source["url"]).strip()),
        "publisher": str(source["publisher"]).strip(),
        "retrieved_at": str(source["retrieved_at"]).strip(),
        "source_record": source_path.name,
        "period_start": str(period_start.date()),
        "period_end": str(period_end.date()),
    }
    dust = DustDayList(
        dates=table,
        by_admin_region=by_admin_region,
        record=record,
        period_start=period_start,
        period_end=period_end,
    )
    record["years_covered"] = dust.covered_years()
    return dust


def dust_day_columns(
    daily: pd.DataFrame,
    monitors: pd.DataFrame,
    dust: DustDayList,
    config: AggregationConfig,
) -> pd.DataFrame:
    """``dust_days`` and ``annual_mean_excl_dust`` for each annual row of ``monitors``.

    A listed date applies to a station-year when it falls in the reporting year and, if
    the list gives regions, the monitor's ``admin_region`` matches. ``dust_days`` counts
    those dates. ``annual_mean_excl_dust`` repeats the daily, quarterly and annual rule
    with those days removed from the daily means and from each quarter's expected days,
    so completeness is judged on the days that remain. It is missing unless that variant
    is analysis-ready. Both columns are missing where the dust days are unknown: for a
    reporting year the list's declared period does not cover from 1 January to 31
    December, and, when the list gives regions, for a monitor without one.
    """
    site_columns = ["reporting_year", "station_id"]
    if dust.by_admin_region:
        if "admin_region" not in monitors.columns:
            raise ValueError(
                "The dust-day list gives admin_region, but the monitor attributes have no "
                "admin_region column; rebuild the attributes (canonicalize stage)"
            )
        site_columns.append("admin_region")
    sites = monitors[site_columns].drop_duplicates(["reporting_year", "station_id"])
    sites = sites.assign(
        station_id=sites["station_id"].astype("string"),
        reporting_year=sites["reporting_year"].astype("Int64"),
    )
    unknown = sites.iloc[0:0][["reporting_year", "station_id"]]
    if dust.by_admin_region:
        regions = sites["admin_region"].astype("string").str.strip().replace("", pd.NA)
        sites = sites.assign(admin_region=regions)
        known = regions.notna().to_numpy(dtype=bool)
        unknown = sites.loc[~known, ["reporting_year", "station_id"]]
        applied = sites.loc[known].merge(dust.dates, on="admin_region", how="inner")
    else:
        applied = sites.merge(dust.dates, how="cross")
    in_year = applied["date"].dt.year.eq(applied["reporting_year"]).fillna(False)
    excluded = applied.loc[
        in_year.to_numpy(dtype=bool), ["reporting_year", "station_id", "date"]
    ].drop_duplicates()

    result = monitors[ANNUAL_KEYS].drop_duplicates()
    result = result.assign(
        station_id=result["station_id"].astype("string"),
        reporting_year=result["reporting_year"].astype("Int64"),
    )
    counts = (
        excluded.groupby(["reporting_year", "station_id"], observed=True)
        .size()
        .rename("dust_days")
        .reset_index()
    )
    result = result.merge(counts, on=["reporting_year", "station_id"], how="left")
    result["dust_days"] = result["dust_days"].fillna(0).astype("Int64")

    daily = daily.assign(
        station_id=daily["station_id"].astype("string"),
        reporting_year=daily["reporting_year"].astype("Int64"),
    )
    excluded = _excluded_days(daily, excluded)
    quarterly = quarterly_pm_summaries(daily, config, excluded_days=excluded)
    variant = annual_pm_summaries(_without_days(daily, excluded), quarterly, config)
    result = result.merge(
        variant[[*ANNUAL_KEYS, "annual_mean"]].rename(
            columns={"annual_mean": "annual_mean_excl_dust"}
        ),
        on=ANNUAL_KEYS,
        how="left",
        validate="1:1",
    )
    result["annual_mean_excl_dust"] = result["annual_mean_excl_dust"].astype("float64")
    # A year the list does not cover would otherwise read as a year without dust.
    is_unknown = ~result["reporting_year"].isin(dust.covered_years()).to_numpy(dtype=bool)
    if len(unknown):
        is_unknown |= pd.MultiIndex.from_frame(result[["reporting_year", "station_id"]]).isin(
            pd.MultiIndex.from_frame(unknown)
        )
    result.loc[is_unknown, "dust_days"] = pd.NA
    result.loc[is_unknown, "annual_mean_excl_dust"] = np.nan
    return result


def _partition_fingerprint(
    qc_record: dict[str, Any], config: AggregationConfig, pollutant: str
) -> str:
    """sha256 over the QC partition read, the aggregation settings and the stage version.

    The QC record's own fingerprint already covers the canonical parts and the QC rules.
    The monitor attributes and the dust-day list are left out on purpose: they are
    applied when the table is assembled, on every run, and never cached in a partition.
    """
    payload = {
        "qc_partition": {
            "inputs_fingerprint": qc_record.get("inputs_fingerprint"),
            "stage_version": qc_record.get("stage_version"),
        },
        "aggregation": {
            **config.completeness_rule(),
            "annual_means": pollutant in config.annual_pollutants,
        },
        "aggregate_stage_version": AGGREGATE_STAGE_VERSION,
    }
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()
    return sha256(encoded).hexdigest()


def _checkpoint_paths(
    aggregate_dir: Path,
    year: int,
    pollutant: str,
) -> dict[str, Path]:
    root = aggregate_dir / "partitions" / f"year={year}" / f"pollutant={pollutant}"
    return {
        "monthly_raw": root / "monthly_raw.parquet",
        "monthly_qc": root / "monthly_qc.parquet",
        "daily": root / "daily.parquet",
        "quarterly": root / "quarterly.parquet",
        "annual": root / "annual.parquet",
    }


def _check_qc_partition(
    qc_manifest: dict[str, Any],
    record: dict[str, Any],
    canonical_parts: list[dict[str, Any]],
) -> None:
    """Refuse a QC partition built by older QC code or from other canonical parts."""
    year, pollutant = int(record["year"]), str(record["pollutant"])
    if record.get("stage_version") != QC_STAGE_VERSION:
        raise ValueError(
            f"The {year} {pollutant} QC partition was built by QC stage version "
            f"{record.get('stage_version')}, not {QC_STAGE_VERSION}; rerun the clean stage "
            "(make qc, or nzk-airquality build) first"
        )
    rules = (qc_manifest.get("rules_by_sha256") or {}).get(str(record.get("rules_sha256")))
    if rules is None:
        raise ValueError(
            f"The QC manifest does not record the rules that built the {year} {pollutant} "
            "partition; rerun the clean stage first"
        )
    current = qc_inputs_fingerprint(canonical_parts, year, RuleConfig.from_mapping(rules))
    if current != record.get("inputs_fingerprint"):
        raise ValueError(
            f"The {year} {pollutant} QC partition was built from other canonical parts than "
            "the canonical stage holds now (the archive or its provisional flag changed); "
            f"rerun the clean stage for {year} first"
        )


def _archive_metadata(canonical_manifest: dict[str, Any]) -> dict[int, dict[str, Any]]:
    """metadata.json records by year, from the folder the canonical stage read."""
    source = canonical_manifest.get("source_directory")
    if not source:
        return {}
    path = _resolve_path(str(source)) / METADATA_NAME
    if not path.exists():
        return {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    return {int(record["year"]): record for record in payload.get("files", [])}


def _archive_record(
    canonical_parts: list[dict[str, Any]],
    metadata: dict[int, dict[str, Any]],
    year: int,
) -> dict[str, Any] | None:
    """The source archive behind a year's canonical parts, with its download record."""
    parts = [part for part in canonical_parts if int(part["year"]) == year]
    if not parts:
        return None
    part = parts[0]
    digest = part.get("archive_sha256")
    stored = metadata.get(year) or {}
    # The download record describes these bytes only when the checksums agree. An older
    # download of the year may sit in its history.
    candidates = [stored, *(stored.get("history") or [])]
    download = next((item for item in candidates if item.get("sha256") == digest), {})
    url = download.get("url")
    return {
        "year": year,
        "file": part.get("source_archive"),
        "sha256": digest,
        "provisional": part.get("archive_provisional"),
        "provisional_source": part.get("provisional_source"),
        "downloaded_at_utc": download.get("downloaded_at_utc"),
        "url": portable_url(str(url)) if url else None,
        "canonical_stage_version": part.get("stage_version"),
        "canonical_parts": len(parts),
    }


def _qc_snapshot(record: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "output",
        "stage_version",
        "inputs_fingerprint",
        "rules_sha256",
        "producer",
        "rows",
        "qc_status_counts",
        "flag_counts",
    )
    return {key: record.get(key) for key in keys}


def _merge_attributes(
    annual: pd.DataFrame,
    attributes_path: Path,
) -> pd.DataFrame:
    if not attributes_path.exists():
        raise FileNotFoundError(f"Monitor attribute table is absent: {attributes_path}")
    attributes = pd.read_parquet(attributes_path)
    attributes = attributes.rename(columns={"year": "reporting_year"})
    attributes["station_id"] = attributes["station_id"].astype("string")
    attributes["reporting_year"] = attributes["reporting_year"].astype("Int64")
    clashes = sorted(
        set(attributes.columns).intersection(annual.columns) - {"station_id", "reporting_year"}
    )
    if clashes:
        raise ValueError(f"Monitor attributes repeat annual columns: {clashes}")
    annual = annual.assign(
        station_id=annual["station_id"].astype("string"),
        reporting_year=annual["reporting_year"].astype("Int64"),
    )
    return annual.merge(
        attributes,
        on=["station_id", "reporting_year"],
        how="left",
        validate="m:1",
    )


def _attributes_record(attributes_path: Path) -> dict[str, Any] | None:
    """The attributes table's sidecar: registry snapshot, annual-report file, producer."""
    sidecar_path = attributes_path.with_suffix(".json")
    if not sidecar_path.exists():
        warnings.warn(
            f"{attributes_path.name} has no sidecar {sidecar_path.name}, so the handover "
            "cannot record the station registry snapshot; rebuild the attributes",
            stacklevel=3,
        )
        return None
    sidecar = json.loads(sidecar_path.read_text(encoding="utf-8"))
    digest = file_sha256(attributes_path)
    recorded = (sidecar.get("table") or {}).get("sha256")
    if recorded and recorded != digest:
        raise ValueError(
            f"{attributes_path.name} does not match the sha256 in {sidecar_path.name}; "
            "rebuild the attributes"
        )
    return {
        "file": attributes_path.name,
        "sha256": digest,
        "stage_version": sidecar.get("stage_version"),
        "producer": sidecar.get("producer"),
        "registry": sidecar.get("registry"),
        "historical_stations": sidecar.get("historical_stations"),
    }


def _assemble_annual(
    annual_records: list[dict[str, Any]],
    attributes_path: Path,
    dust: DustDayList | None,
    config: AggregationConfig,
) -> pd.DataFrame:
    """The annual partitions with the dust columns and the station-year attributes."""
    annual = pd.concat(
        [pd.read_parquet(_resolve_path(record["annual"])) for record in annual_records],
        ignore_index=True,
    )
    own_columns = [column for column in annual.columns if column not in DUST_COLUMNS]
    annual = annual[own_columns].assign(
        station_id=annual["station_id"].astype("string"),
        reporting_year=annual["reporting_year"].astype("Int64"),
    )
    merged = _merge_attributes(annual, attributes_path)
    if dust is None:
        dust_columns = annual[ANNUAL_KEYS].assign(
            dust_days=pd.Series(pd.NA, index=annual.index, dtype="Int64"),
            annual_mean_excl_dust=np.nan,
        )
    else:
        daily = pd.concat(
            [pd.read_parquet(_resolve_path(record["daily"])) for record in annual_records],
            ignore_index=True,
        )
        dust_columns = dust_day_columns(daily, merged, dust, config)
    merged = merged.merge(dust_columns, on=ANNUAL_KEYS, how="left", validate="1:1")
    attribute_columns = [
        column
        for column in merged.columns
        if column not in own_columns and column not in DUST_COLUMNS
    ]
    return merged[[*own_columns, *DUST_COLUMNS, *attribute_columns]]


def _outdated(record: dict[str, Any]) -> str | None:
    """Why older code built this partition, or None when it is current.

    A stage version changes whenever the values its stage writes can change, so a
    partition built at another aggregate or QC stage version holds values (and column
    types) that this code would not write.
    """
    if record.get("stage_version") != AGGREGATE_STAGE_VERSION:
        return (
            f"aggregate stage version {record.get('stage_version')}, not {AGGREGATE_STAGE_VERSION}"
        )
    qc_version = (record.get("qc_partition") or {}).get("stage_version")
    if qc_version != QC_STAGE_VERSION:
        return f"QC stage version {qc_version}, not {QC_STAGE_VERSION}"
    return None


_SIDECAR_PARTITION_KEYS = (
    "year",
    "pollutant",
    "unit",
    "stage_version",
    "inputs_fingerprint",
    "aggregation",
    "qc_partition",
    "archive",
    "producer",
    "annual_rows",
    "analysis_ready",
    "status",
)


def _annual_sidecar(
    *,
    annual: pd.DataFrame,
    annual_parquet_path: Path,
    annual_csv_path: Path,
    config: AggregationConfig,
    config_path: Path,
    annual_records: list[dict[str, Any]],
    rules_by_sha256: dict[str, Any],
    attributes: dict[str, Any] | None,
    dust: DustDayList | None,
    built_by: dict[str, object],
) -> dict[str, Any]:
    """What ``export_handover`` needs to describe the table: settings, inputs, producers."""
    used_rules = sorted(
        {str((record.get("qc_partition") or {}).get("rules_sha256")) for record in annual_records}
    )
    return {
        "dataset": "AirKorea annual PM monitor means: provenance of the assembled table",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "producer": built_by,
        "stage_version": AGGREGATE_STAGE_VERSION,
        "table": {
            "parquet": annual_parquet_path.name,
            "csv": annual_csv_path.name,
            "rows": len(annual),
            "sha256": file_sha256(annual_parquet_path),
        },
        "config": _config_label(config_path),
        "config_sha256": file_sha256(config_path),
        "completeness_rule": config.completeness_rule(),
        "aggregation_method": aggregation_method(config),
        "qc": {
            "rules_by_sha256": {
                sha: rules_by_sha256[sha] for sha in used_rules if sha in rules_by_sha256
            }
        },
        "attributes": attributes,
        "dust_days": dust.record if dust is not None else None,
        "partitions": [
            {key: record.get(key) for key in _SIDECAR_PARTITION_KEYS} for record in annual_records
        ],
    }


def aggregate_qc_partitions(
    *,
    final_qc_dir: Path = DEFAULT_FINAL_QC_DIR,
    aggregate_dir: Path = DEFAULT_AGGREGATE_DIR,
    attributes_path: Path = DEFAULT_ATTRIBUTES_PARQUET,
    canonical_dir: Path = DEFAULT_CANONICAL_DIR,
    config_path: Path = DEFAULT_CONFIG,
    monthly_raw_path: Path = DEFAULT_MONTHLY_RAW,
    monthly_qc_path: Path = DEFAULT_MONTHLY_QC,
    annual_parquet_path: Path = DEFAULT_ANNUAL_PARQUET,
    annual_csv_path: Path = DEFAULT_ANNUAL_CSV,
    years: set[int] | None = None,
    pollutants: set[str] | None = None,
    overwrite: bool = False,
    dust_days_path: Path | None = None,
) -> Path:
    """Build, reuse or rebuild each selected partition, then assemble the tables.

    A partition is reused only when its record's stage_version and inputs_fingerprint
    match and its files exist. Otherwise it is rebuilt automatically. ``overwrite=True``
    forces the selected partitions. Partitions of other years and pollutants are left as
    they are and stay in the assembled tables while they are current. One built by older
    code is left out of them (``outdated_partitions``, with a warning) until its year is
    rebuilt. A selected pollutant-year that the QC
    stage no longer holds loses its partition (listed under ``removed_partitions``).
    ``dust_days_path`` names an official dust-day list (``load_dust_days``). Returns the
    aggregate manifest path.
    """
    final_manifest_path = final_qc_dir / "manifest.json"
    if not final_manifest_path.exists():
        raise FileNotFoundError(
            f"Final AirKorea QC manifest is absent: {final_manifest_path}; "
            "run the clean stage first"
        )
    config = load_aggregation_config(config_path)
    # Refuse an unusable dust-day list before any partition is built.
    dust = load_dust_days(dust_days_path) if dust_days_path is not None else None
    qc_manifest = json.loads(final_manifest_path.read_text(encoding="utf-8"))
    canonical_manifest = load_canonical_manifest(canonical_dir)
    canonical_parts = list(canonical_manifest.get("parts", []))
    archive_metadata = _archive_metadata(canonical_manifest)
    annual_pollutants = set(config.annual_pollutants)

    manifest_path = aggregate_dir / "manifest.json"
    prior_manifest = (
        json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    )
    records: dict[tuple[int, str], dict[str, Any]] = {
        (int(record["year"]), str(record["pollutant"])): record
        for record in prior_manifest.get("partitions", [])
    }
    rules_by_sha256: dict[str, Any] = dict(prior_manifest.get("rules_by_sha256") or {})
    rules_by_sha256.update(qc_manifest.get("rules_by_sha256") or {})
    removed: list[dict[str, Any]] = []

    def selected(year: int, pollutant: str) -> bool:
        return (years is None or year in years) and (pollutants is None or pollutant in pollutants)

    qc_records = {
        (int(record["year"]), str(record["pollutant"])): record
        for record in qc_manifest.get("partitions", [])
    }
    chosen = sorted(key for key in qc_records if selected(*key))
    if not chosen:
        raise ValueError("No AirKorea QC partitions matched the aggregation request")
    for key in sorted(records):
        if selected(*key) and key not in qc_records:
            # Derived output whose QC partition no longer exists.
            for path in _checkpoint_paths(aggregate_dir, *key).values():
                path.unlink(missing_ok=True)
            records.pop(key)
            removed.append({"year": key[0], "pollutant": key[1]})

    built_by: dict[str, object] | None = None

    def write_manifest(extra: dict[str, Any] | None = None) -> None:
        payload: dict[str, Any] = {
            "dataset": "AirKorea monthly and valid annual monitor summaries",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "storage": "partitioned_parquet",
            "partition_columns": ["year", "pollutant"],
            "stage_version": AGGREGATE_STAGE_VERSION,
            # config, config_sha256 and aggregation are the latest run's. Each partition
            # records the settings that built it.
            "latest_run": {
                "years": sorted({year for year, _ in chosen}),
                "pollutants": sorted({pollutant for _, pollutant in chosen}),
            },
            "config": _config_label(config_path),
            "config_sha256": file_sha256(config_path),
            "aggregation": config.as_dict(),
            "aggregation_method": aggregation_method(config),
            "dust_days": dust.record if dust is not None else None,
            "rules_by_sha256": rules_by_sha256,
            "partitions": sorted(
                records.values(), key=lambda item: (int(item["year"]), str(item["pollutant"]))
            ),
        }
        if removed:
            payload["removed_partitions"] = removed
        payload.update(extra or {})
        _atomic_json(manifest_path, payload)

    for year, pollutant in chosen:
        qc_record = qc_records[(year, pollutant)]
        _check_qc_partition(qc_manifest, qc_record, canonical_parts)
        annual_means = pollutant in annual_pollutants
        paths = _checkpoint_paths(aggregate_dir, year, pollutant)
        required = [paths["monthly_raw"], paths["monthly_qc"]]
        if annual_means:
            required.extend([paths["daily"], paths["quarterly"], paths["annual"]])
        fingerprint = _partition_fingerprint(qc_record, config, pollutant)
        prior = records.get((year, pollutant))
        current = (
            prior is not None
            and all(path.exists() for path in required)
            and prior.get("stage_version") == AGGREGATE_STAGE_VERSION
            and prior.get("inputs_fingerprint") == fingerprint
        )
        record: dict[str, Any]
        if current and not overwrite:
            record = dict(prior or {})
            record["status"] = "reused"
        else:
            if prior is None and not any(path.exists() for path in paths.values()):
                status = "written"
            elif current:
                status = "rebuilt_forced"
            else:
                status = "rebuilt_stale"
            if built_by is None:
                built_by = producer()
            source = _resolve_path(str(qc_record["output"]))
            _require_hourly_columns(pq.read_schema(source).names)
            collapsed = collapse_monitor_hours(pd.read_parquet(source, columns=HOURLY_COLUMNS))
            monthly_raw, monthly_qc = _monthly(collapsed)
            _atomic_parquet(monthly_raw, paths["monthly_raw"])
            _atomic_parquet(monthly_qc, paths["monthly_qc"])
            annual_rows = ready_rows = None
            if annual_means:
                daily, quarterly, annual = annual_pm_table(collapsed, config)
                _atomic_parquet(daily, paths["daily"])
                _atomic_parquet(quarterly, paths["quarterly"])
                _atomic_parquet(annual, paths["annual"])
                annual_rows, ready_rows = len(annual), int(annual["analysis_ready"].sum())
            else:
                for name in ("daily", "quarterly", "annual"):
                    paths[name].unlink(missing_ok=True)
            del collapsed
            record = {
                "year": year,
                "pollutant": pollutant,
                "unit": qc_record.get("unit"),
                "stage_version": AGGREGATE_STAGE_VERSION,
                "inputs_fingerprint": fingerprint,
                "aggregation": {**config.completeness_rule(), "annual_means": annual_means},
                "producer": built_by,
                "annual_rows": annual_rows,
                "analysis_ready": ready_rows,
                "status": status,
            }
        # Paths, the QC record and the source archive record are refreshed on every run.
        # For a reused partition the matching fingerprint vouches that they still
        # describe its inputs.
        record.update(
            {
                "monthly_raw": _portable_path(paths["monthly_raw"]),
                "monthly_qc": _portable_path(paths["monthly_qc"]),
                "daily": _portable_path(paths["daily"]) if annual_means else None,
                "quarterly": _portable_path(paths["quarterly"]) if annual_means else None,
                "annual": _portable_path(paths["annual"]) if annual_means else None,
                "qc_partition": _qc_snapshot(qc_record),
                "archive": _archive_record(canonical_parts, archive_metadata, year),
            }
        )
        records[(year, pollutant)] = record
        write_manifest()

    # The selected partitions are current now. Another year's may have been built by
    # older code and is not assembled with them.
    current_records: list[dict[str, Any]] = []
    outdated: list[dict[str, Any]] = []
    for record in sorted(
        records.values(), key=lambda item: (int(item["year"]), str(item["pollutant"]))
    ):
        reason = _outdated(record)
        if reason is None:
            current_records.append(record)
        else:
            outdated.append(
                {
                    "year": int(record["year"]),
                    "pollutant": str(record["pollutant"]),
                    "reason": reason,
                }
            )
    if outdated:
        warnings.warn(
            "Left out of the assembled tables because older code built them: "
            + ", ".join(
                f"{item['year']} {item['pollutant']} ({item['reason']})" for item in outdated
            )
            + ". Rebuild those years to include them.",
            stacklevel=2,
        )
    monthly_raw = pd.concat(
        [pd.read_parquet(_resolve_path(record["monthly_raw"])) for record in current_records],
        ignore_index=True,
    )
    monthly_qc = pd.concat(
        [pd.read_parquet(_resolve_path(record["monthly_qc"])) for record in current_records],
        ignore_index=True,
    )
    _atomic_parquet(monthly_raw, monthly_raw_path)
    _atomic_parquet(monthly_qc, monthly_qc_path)

    annual_records = [record for record in current_records if record.get("annual")]
    extra: dict[str, Any] = {
        "monthly_raw": _portable_path(monthly_raw_path),
        "monthly_qc": _portable_path(monthly_qc_path),
        "monthly_raw_rows": len(monthly_raw),
        "monthly_qc_rows": len(monthly_qc),
        "outdated_partitions": outdated,
        "annual_monitor_pm": None,
        "annual_rows": 0,
        "annual_analysis_ready_rows": 0,
    }
    if annual_records:
        annual = _assemble_annual(annual_records, attributes_path, dust, config)
        _atomic_parquet(annual, annual_parquet_path)
        _atomic_csv(annual, annual_csv_path)
        sidecar_path = annual_parquet_path.with_suffix(".json")
        _atomic_json(
            sidecar_path,
            _annual_sidecar(
                annual=annual,
                annual_parquet_path=annual_parquet_path,
                annual_csv_path=annual_csv_path,
                config=config,
                config_path=config_path,
                annual_records=annual_records,
                rules_by_sha256=rules_by_sha256,
                attributes=_attributes_record(attributes_path),
                dust=dust,
                built_by=built_by or producer(),
            ),
        )
        extra.update(
            {
                "annual_monitor_pm": _portable_path(annual_parquet_path),
                "annual_monitor_pm_provenance": _portable_path(sidecar_path),
                "annual_rows": len(annual),
                "annual_analysis_ready_rows": int(annual["analysis_ready"].sum()),
            }
        )
    write_manifest(extra)
    return manifest_path
