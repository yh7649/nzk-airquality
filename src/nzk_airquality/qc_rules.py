"""Transparent quality-control rules for AirKorea hourly observations.

AirKorea's archive is finalized by NIER, so these rules look only for what can still be
seen in finalized data. They give two kinds of result:

- Invalid row flags: a blank, NaN or sentinel value, an unparseable time, a negative
  value, a missing monitor id, or conflicting duplicates of one monitor-hour. Together
  with PM stuck instruments (``flag_stuck``), these are the only results that mask
  ``value_analysis`` (``qc.finalize_qc``). A run held at or above the upper-range floor
  is a reading at the instrument's ceiling, not a stuck instrument, and is never masked.
- Qualifier flags: duplicates, extreme values, flatlines, readings at the instrument range
  limit, one-hour spikes and dropouts, and PM2.5 above PM10. They are recorded and
  counted, and never mask.

Every time-series rule runs on one value per (reporting year, monitor, hour start), built
from the rows that are not invalid, and finds neighboring hours by exact offsets of
``observation_start`` (t - 1 h and t + 1 h), never by row position. Nothing is imputed, so
an hour whose neighboring hour is absent is not scored by a rule that needs that neighbor.
Values are cast to float64 before any comparison or difference, so the nullable
``Float64`` type of the canonical table gives the same flags as plain floats.
"""

from __future__ import annotations

from dataclasses import dataclass, field, fields
from hashlib import sha256
import json
from typing import Any, Mapping

import numpy as np
import pandas as pd

from nzk_airquality.canonical import POLLUTANTS

# Defaults mirror the packaged config/qc.yaml, which records the reason for each value.
DEFAULT_REVIEW_ABOVE: dict[str, float] = {
    "SO2": 2.0,
    "CO": 50.0,
    "O3": 2.0,
    "NO2": 2.0,
    "PM10": 2000.0,
    "PM25": 1000.0,
}
DEFAULT_RESOLUTION_FLOOR: dict[str, float] = {
    "SO2": 0.003,
    "CO": 0.3,
    "O3": 0.003,
    "NO2": 0.003,
    "PM10": 5.0,
    "PM25": 3.0,
}
DEFAULT_RANGE_REVIEW_FLOOR: dict[str, float] = {"PM10": 900.0, "PM25": 500.0}
DEFAULT_SPIKE_MIN_EXCURSION: dict[str, float] = {
    "SO2": 0.1,
    "CO": 5.0,
    "O3": 0.15,
    "NO2": 0.15,
    "PM10": 50.0,
    "PM25": 30.0,
}

# Row flags first, then the time-series flags, in the order the hourly QC table stores
# them. The labels make up qc_flags in the same order.
FLAG_LABELS: dict[str, str] = {
    "flag_missing": "missing",
    "flag_negative": "negative",
    "flag_extreme": "extreme",
    "flag_monitor_missing": "monitor_missing",
    "flag_duplicate": "duplicate",
    "flag_duplicate_conflict": "duplicate_conflict",
    "flag_flatline": "flatline",
    "flag_stuck": "stuck",
    "flag_range_limit": "range_limit",
    "flag_spike": "spike",
    "flag_dropout": "dropout",
    "flag_copollutant_checked": "copollutant_checked",
    "flag_spike_unconfirmed": "spike_unconfirmed",
    "flag_pm25_gt_pm10": "pm25_gt_pm10",
}
FLAG_COLUMNS = list(FLAG_LABELS)
# A row with any of these is invalid: value_analysis is masked and no series rule runs.
HARD_INVALID_FLAGS = (
    "flag_missing",
    "flag_negative",
    "flag_monitor_missing",
    "flag_duplicate_conflict",
)
# Any of these makes an otherwise valid hour 'review'. None of them masks.
REVIEW_FLAGS = (
    "flag_duplicate",
    "flag_extreme",
    "flag_flatline",
    "flag_range_limit",
    "flag_spike",
    "flag_dropout",
    "flag_pm25_gt_pm10",
)

# Keys of qc.yaml's rules section that 0.1.0 used and 0.2.0 replaced.
_REPLACED_RULE_KEYS = {
    "bounds": "invalid_below (masks) and review_above (flags only)",
    "jump_minimum": "spike_min_excursion",
    "jump_multiplier": "spike_ratio",
}

_HOUR_NS = np.int64(3_600_000_000_000)


@dataclass(frozen=True)
class CopollutantCheck:
    """The same station's other PM size fraction that can confirm a spike or dropout.

    The default checks PM2.5 against PM10 only. PM10 includes PM2.5, so a real PM2.5
    excursion shows in PM10, but a coarse burst moves PM10 alone (aq-Q5).
    """

    partner: str
    min_echo_fraction: float


DEFAULT_COPOLLUTANT: dict[str, CopollutantCheck] = {
    "PM25": CopollutantCheck(partner="PM10", min_echo_fraction=0.5),
}


@dataclass(frozen=True)
class RuleConfig:
    """Thresholds for the QC rules (config/qc.yaml records why each has its value)."""

    missing_sentinels: tuple[float, ...] = (-999.0, -9999.0)
    invalid_below: float = 0.0
    review_above: Mapping[str, float] = field(default_factory=lambda: dict(DEFAULT_REVIEW_ABOVE))
    resolution_floor: Mapping[str, float] = field(
        default_factory=lambda: dict(DEFAULT_RESOLUTION_FLOOR)
    )
    run_max_gap_hours: int = 6
    flatline_hours: int = 12
    stuck_pollutants: tuple[str, ...] = ("PM10", "PM25")
    stuck_hours: int = 24
    stuck_zero_hours: int = 72
    range_review_floor: Mapping[str, float] = field(
        default_factory=lambda: dict(DEFAULT_RANGE_REVIEW_FLOOR)
    )
    spike_min_excursion: Mapping[str, float] = field(
        default_factory=lambda: dict(DEFAULT_SPIKE_MIN_EXCURSION)
    )
    spike_ratio: float = 3.0
    copollutant: Mapping[str, CopollutantCheck] = field(
        default_factory=lambda: dict(DEFAULT_COPOLLUTANT)
    )
    pm25_gt_pm10_tolerance: float = 10.0

    def __post_init__(self) -> None:
        self.validate()

    @classmethod
    def from_mapping(cls, settings: Mapping[str, Any]) -> RuleConfig:
        """Build the config from qc.yaml's ``rules`` section. Omitted keys keep defaults."""
        known = {item.name for item in fields(cls)}
        unknown = sorted(set(settings).difference(known))
        if unknown:
            hints = [
                f"{key} (replaced by {_REPLACED_RULE_KEYS[key]})"
                for key in unknown
                if key in _REPLACED_RULE_KEYS
            ]
            raise ValueError(
                f"Unknown QC rule settings: {unknown}"
                + (f"; 0.2.0 replaced {', '.join(hints)}" if hints else "")
            )
        values: dict[str, Any] = dict(settings)
        for key in ("missing_sentinels", "stuck_pollutants"):
            if key in values:
                values[key] = tuple(values[key])
        for key in (
            "review_above",
            "resolution_floor",
            "range_review_floor",
            "spike_min_excursion",
        ):
            if key in values:
                values[key] = {str(name): float(value) for name, value in values[key].items()}
        if "copollutant" in values:
            values["copollutant"] = {
                str(name): CopollutantCheck(
                    partner=str(check["partner"]),
                    min_echo_fraction=float(check["min_echo_fraction"]),
                )
                for name, check in (values["copollutant"] or {}).items()
            }
        return cls(**values)

    def validate(self) -> None:
        """Raise ValueError for settings the rules cannot use."""
        for name in ("run_max_gap_hours", "flatline_hours", "stuck_hours", "stuck_zero_hours"):
            if int(getattr(self, name)) < 1:
                raise ValueError(f"QC rule {name} must be at least 1 hour")
        if self.spike_ratio <= 0:
            raise ValueError("QC rule spike_ratio must be positive")
        mappings = {
            "review_above": self.review_above,
            "resolution_floor": self.resolution_floor,
            "range_review_floor": self.range_review_floor,
            "spike_min_excursion": self.spike_min_excursion,
            "copollutant": self.copollutant,
            "stuck_pollutants": dict.fromkeys(self.stuck_pollutants),
        }
        for name, mapping in mappings.items():
            unknown = set(mapping).difference(POLLUTANTS)
            if unknown:
                raise ValueError(f"QC rule {name} names unknown pollutants: {sorted(unknown)}")
        for pollutant, excursion in self.spike_min_excursion.items():
            if excursion <= 0:
                raise ValueError(f"QC rule spike_min_excursion for {pollutant} must be positive")
        for pollutant, check in self.copollutant.items():
            if check.partner not in POLLUTANTS or check.partner == pollutant:
                raise ValueError(
                    f"QC rule copollutant for {pollutant} needs another pollutant as its "
                    f"partner, not {check.partner!r}"
                )
            if check.min_echo_fraction <= 0:
                raise ValueError(
                    f"QC rule copollutant min_echo_fraction for {pollutant} must be positive"
                )
        pm25_check = self.copollutant.get("PM25")
        if pm25_check is not None and pm25_check.partner != "PM10":
            raise ValueError(
                "PM25's partner in the PM2.5-PM10 consistency check must be PM10, "
                "from the same source row"
            )

    def partner(self, pollutant: str) -> str | None:
        """The partner pollutant read from the same source rows, if any."""
        check = self.copollutant.get(pollutant)
        if check is not None:
            return check.partner
        return "PM10" if pollutant == "PM25" else None

    def as_dict(self) -> dict[str, Any]:
        """The effective rules as plain JSON values, as recorded in the QC manifest."""

        def _sorted(mapping: Mapping[str, float]) -> dict[str, float]:
            return {key: float(mapping[key]) for key in sorted(mapping)}

        return {
            "missing_sentinels": [float(value) for value in self.missing_sentinels],
            "invalid_below": float(self.invalid_below),
            "review_above": _sorted(self.review_above),
            "resolution_floor": _sorted(self.resolution_floor),
            "run_max_gap_hours": int(self.run_max_gap_hours),
            "flatline_hours": int(self.flatline_hours),
            "stuck_pollutants": list(self.stuck_pollutants),
            "stuck_hours": int(self.stuck_hours),
            "stuck_zero_hours": int(self.stuck_zero_hours),
            "range_review_floor": _sorted(self.range_review_floor),
            "spike_min_excursion": _sorted(self.spike_min_excursion),
            "spike_ratio": float(self.spike_ratio),
            "copollutant": {
                key: {
                    "partner": self.copollutant[key].partner,
                    "min_echo_fraction": float(self.copollutant[key].min_echo_fraction),
                }
                for key in sorted(self.copollutant)
            },
            "pm25_gt_pm10_tolerance": float(self.pm25_gt_pm10_tolerance),
        }

    def sha256(self) -> str:
        """Checksum of ``as_dict()`` with sorted keys: equal rules give equal checksums."""
        encoded = json.dumps(self.as_dict(), sort_keys=True, ensure_ascii=False).encode()
        return sha256(encoded).hexdigest()


def _threshold(mapping: Mapping[str, float], pollutant: str, name: str) -> float:
    if pollutant not in mapping:
        raise ValueError(
            f"QC rule {name} has no value for {pollutant}; a missing threshold must not "
            "silently switch a rule off"
        )
    return float(mapping[pollutant])


def _as_float(values: pd.Series) -> np.ndarray:
    """float64 copy with NaN for missing, whatever the input dtype (Float64, object, int)."""
    return pd.to_numeric(values, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)


def _hour_index(observation_start: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """Whole hours since the epoch, and a mask of rows without a usable time."""
    times = pd.to_datetime(observation_start, errors="coerce").to_numpy(dtype="datetime64[ns]")
    unparsed = np.isnat(times)
    nanoseconds = times.view("int64")
    hours = np.zeros(len(times), dtype="int64")
    present = ~unparsed
    if (nanoseconds[present] % _HOUR_NS != 0).any():
        raise ValueError("observation_start must fall on whole hours for the hourly QC rules")
    hours[present] = nanoseconds[present] // _HOUR_NS
    return hours, unparsed


def _monitor_codes(station_id: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """Integer codes per monitor id, and a mask of rows whose id is missing or blank."""
    codes, uniques = pd.factorize(station_id, use_na_sentinel=True)
    missing = codes < 0
    blank = np.array([str(value).strip() == "" for value in uniques], dtype=bool)
    if blank.any():
        missing = missing | (blank[np.where(missing, 0, codes)] & ~missing)
    return codes, missing


def _series_keys(
    data: pd.DataFrame,
    hours: np.ndarray,
    monitor_codes: np.ndarray,
    usable: np.ndarray,
) -> tuple[np.ndarray, int]:
    """One int64 key per row for (reporting year, monitor, hour), -1 where unusable.

    Each (year, monitor) series owns a block of hour slots with an empty slot at both ends,
    so key - 1 and key + 1 are exactly the previous and next hour of the same series and
    can never reach into another series.
    """
    keys = np.full(len(data), -1, dtype="int64")
    if not usable.any():
        return keys, 1
    if "reporting_year" in data.columns:
        year_codes, _ = pd.factorize(data["reporting_year"], use_na_sentinel=False)
    else:
        year_codes = np.zeros(len(data), dtype="int64")
    first_hour = hours[usable].min()
    block = int(hours[usable].max() - first_hour) + 3
    monitors = int(monitor_codes.max()) + 1
    if (int(year_codes.max()) + 1) * monitors * block >= 2**62:
        raise ValueError("observation_start spans too many hours for the hourly QC rules")
    series = year_codes.astype("int64") * monitors + monitor_codes.astype("int64")
    keys[usable] = series[usable] * block + (hours[usable] - first_hour + 1)
    return keys, block


def _duplicate_flags(
    keys: np.ndarray, values: np.ndarray, counted: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    """Rows that share a key, and rows whose key holds more than one distinct value.

    Only rows with ``counted`` True (not missing, not negative) take part in the conflict
    test, so a blank or sentinel twin of a reported value is a duplicate, not a conflict.
    Rows without a key (missing station code or time) are never duplicates.
    """
    duplicate = np.zeros(len(keys), dtype=bool)
    conflict = np.zeros(len(keys), dtype=bool)
    keyed = keys >= 0
    if not keyed.any():
        return duplicate, conflict
    _, groups, counts = np.unique(keys[keyed], return_inverse=True, return_counts=True)
    duplicate[keyed] = counts[groups] > 1
    measured = counted[keyed]
    measured_groups = groups[measured]
    measured_values = values[keyed][measured]
    order = np.lexsort((measured_values, measured_groups))
    sorted_groups = measured_groups[order]
    sorted_values = measured_values[order]
    new_value = np.ones(order.size, dtype=bool)
    new_value[1:] = (sorted_groups[1:] != sorted_groups[:-1]) | (
        sorted_values[1:] != sorted_values[:-1]
    )
    distinct = np.bincount(sorted_groups[new_value], minlength=counts.size)
    conflict[keyed] = distinct[groups] > 1
    return duplicate, conflict


def _hourly_series(
    keys: np.ndarray, values: np.ndarray, valid: np.ndarray
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """One value per key from the valid rows: the first, since valid twins are identical.

    Returns the sorted unique keys, their values, and each valid row's position in them.
    """
    series_keys, first, position = np.unique(keys[valid], return_index=True, return_inverse=True)
    return series_keys, values[valid][first], position


def _lookup(series_keys: np.ndarray, series_values: np.ndarray, query: np.ndarray) -> np.ndarray:
    """The value at exactly ``query`` in a sorted series, or NaN where that hour is absent."""
    if series_keys.size == 0:
        return np.full(len(query), np.nan)
    position = np.minimum(np.searchsorted(series_keys, query), series_keys.size - 1)
    return np.where(series_keys[position] == query, series_values[position], np.nan)


def _run_hours(
    series_keys: np.ndarray, values: np.ndarray, block: int, max_gap: int
) -> np.ndarray:
    """For each series hour, the number of valid hours in its run of one repeated value.

    A run goes on while the value is unchanged and successive valid hours of the same
    series are at most ``max_gap`` hours apart, so up to max_gap - 1 missing or invalid
    hours between two equal values do not break it.
    """
    if series_keys.size == 0:
        return np.zeros(0, dtype="int64")
    starts = np.ones(series_keys.size, dtype=bool)
    same_series = (series_keys[1:] // block) == (series_keys[:-1] // block)
    close = (series_keys[1:] - series_keys[:-1]) <= max_gap
    starts[1:] = ~(same_series & close & (values[1:] == values[:-1]))
    run_id = np.cumsum(starts) - 1
    return np.bincount(run_id)[run_id]


def apply_rule_flags(
    data: pd.DataFrame,
    config: RuleConfig | None = None,
    *,
    pollutant: str | None = None,
) -> pd.DataFrame:
    """Every QC flag and ``run_hours`` for one pollutant, aligned to ``data``'s rows.

    ``data`` needs ``station_id``, ``observation_start`` (the hour start) and
    ``value_raw``, and either a ``pollutant`` column holding one pollutant or the
    ``pollutant`` argument. ``reporting_year`` separates series when present. For PM,
    ``partner_value_raw`` holds the same station's other PM value from the same source
    row (PM10 for PM2.5, PM2.5 for PM10). Without it the PM2.5-PM10 consistency check and
    PM2.5 > PM10 are not evaluated. ``data`` is not modified.
    """
    config = config or RuleConfig()
    required = {"station_id", "observation_start", "value_raw"}
    absent = required.difference(data.columns)
    if absent:
        raise ValueError(f"Rule QC is missing required columns: {sorted(absent)}")
    if pollutant is None:
        if "pollutant" not in data.columns:
            raise ValueError("Rule QC needs a pollutant column or argument")
        present = pd.unique(data["pollutant"].dropna())
        if len(present) != 1:
            raise ValueError(f"Rule QC runs on one pollutant at a time, got {list(present)}")
        pollutant = str(present[0])
    if pollutant not in POLLUTANTS:
        raise ValueError(f"Unknown AirKorea pollutant: {pollutant}")

    review_above = _threshold(config.review_above, pollutant, "review_above")
    floor = _threshold(config.resolution_floor, pollutant, "resolution_floor")
    excursion = _threshold(config.spike_min_excursion, pollutant, "spike_min_excursion")

    rows = len(data)
    hours, unparsed = _hour_index(data["observation_start"])
    monitor_codes, monitor_missing = _monitor_codes(data["station_id"])
    keys, block = _series_keys(data, hours, monitor_codes, ~unparsed & ~monitor_missing)
    sentinels = np.asarray(config.missing_sentinels, dtype="float64")

    def row_flags(values: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        missing = np.isnan(values) | np.isin(values, sentinels) | unparsed
        with np.errstate(invalid="ignore"):
            negative = ~missing & (values < config.invalid_below)
        duplicate, conflict = _duplicate_flags(keys, values, ~missing & ~negative)
        return missing, negative, duplicate, conflict

    value = _as_float(data["value_raw"])
    flag_missing, flag_negative, flag_duplicate, flag_conflict = row_flags(value)
    with np.errstate(invalid="ignore"):
        flag_extreme = ~flag_missing & (value > review_above)
    valid = ~(flag_missing | flag_negative | monitor_missing | flag_conflict)

    series_keys, v, position = _hourly_series(keys, value, valid)
    previous = _lookup(series_keys, v, series_keys - 1)
    following = _lookup(series_keys, v, series_keys + 1)
    both_neighbours = ~np.isnan(previous) & ~np.isnan(following)
    high = np.fmax(previous, following)
    low = np.fmin(previous, following)
    none = np.zeros(series_keys.size, dtype=bool)

    run_hours = _run_hours(series_keys, v, block, int(config.run_max_gap_hours))
    flatline = (run_hours >= config.flatline_hours) & (v > floor)
    # A value at or above the upper-range floor is a reading held at the instrument's
    # ceiling, whose true value is at least the reading. However long it is held, it stays
    # a range_limit qualifier flag and is never masked as stuck.
    ceiling = np.inf
    if pollutant in config.range_review_floor:
        ceiling = float(config.range_review_floor[pollutant])
    stuck = none
    if pollutant in config.stuck_pollutants:
        stuck = ((run_hours >= config.stuck_hours) & (v > floor) & (v < ceiling)) | (
            (v == 0) & (run_hours >= config.stuck_zero_hours)
        )

    range_limit = none
    if pollutant in config.range_review_floor:
        range_limit = (v >= ceiling) & ((previous == v) | (following == v))

    with np.errstate(invalid="ignore"):
        spike = both_neighbours & (v - high >= excursion) & (v >= config.spike_ratio * high)
        dropout = both_neighbours & (low - v >= excursion) & (config.spike_ratio * v <= low)

    checked = unconfirmed = pm25_gt_pm10 = none
    partner = config.partner(pollutant)
    if partner is not None and "partner_value_raw" in data.columns:
        # The partner series is built exactly like the pollutant's own: its invalid
        # values (missing, negative, conflicting) are left out and nothing is imputed.
        partner_value = _as_float(data["partner_value_raw"])
        p_missing, p_negative, _, p_conflict = row_flags(partner_value)
        partner_valid = ~(p_missing | p_negative | monitor_missing | p_conflict)
        p_keys, p_values, _ = _hourly_series(keys, partner_value, partner_valid)
        p_now = _lookup(p_keys, p_values, series_keys)
        if pollutant in config.copollutant:
            echo = float(config.copollutant[pollutant].min_echo_fraction)
            p_previous = _lookup(p_keys, p_values, series_keys - 1)
            p_following = _lookup(p_keys, p_values, series_keys + 1)
            partner_hours = ~np.isnan(p_previous) & ~np.isnan(p_now) & ~np.isnan(p_following)
            checked = (spike | dropout) & partner_hours
            with np.errstate(invalid="ignore"):
                # The partner's excursion in the same direction, against its own neighbors.
                echo_spike = p_now - np.fmax(p_previous, p_following) >= echo * (v - high)
                echo_dropout = np.fmin(p_previous, p_following) - p_now >= echo * (low - v)
            unconfirmed = checked & ~((spike & echo_spike) | (dropout & echo_dropout))
        if pollutant == "PM25" and partner == "PM10":
            with np.errstate(invalid="ignore"):
                pm25_gt_pm10 = v > p_now + config.pm25_gt_pm10_tolerance

    result = pd.DataFrame(
        {
            "flag_missing": flag_missing,
            "flag_negative": flag_negative,
            "flag_extreme": flag_extreme,
            "flag_monitor_missing": monitor_missing,
            "flag_duplicate": flag_duplicate,
            "flag_duplicate_conflict": flag_conflict,
        },
        index=data.index,
    )
    series_results = {
        "flag_flatline": flatline,
        "flag_stuck": stuck,
        "flag_range_limit": range_limit,
        "flag_spike": spike,
        "flag_dropout": dropout,
        "flag_copollutant_checked": checked,
        "flag_spike_unconfirmed": unconfirmed,
        "flag_pm25_gt_pm10": pm25_gt_pm10,
    }
    # Series results go back to every valid row of the monitor-hour, so twins share them.
    # Invalid rows get none.
    for column, series_flag in series_results.items():
        row_flag = np.zeros(rows, dtype=bool)
        row_flag[valid] = series_flag[position]
        result[column] = row_flag
    run_column = np.zeros(rows, dtype="int32")
    run_column[valid] = run_hours[position]
    result["run_hours"] = pd.arrays.IntegerArray(run_column, mask=~valid)
    return result[[*FLAG_COLUMNS, "run_hours"]]
