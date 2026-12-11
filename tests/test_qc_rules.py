from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import yaml

from nzk_airquality.config.paths import DEFAULT_QC_CONFIG
from nzk_airquality.qc_rules import FLAG_COLUMNS, RuleConfig, apply_rule_flags

START = pd.Timestamp("2021-03-01 00:00")


def _series(
    values: list[float],
    *,
    pollutant: str = "PM25",
    partner: list[float] | None = None,
    hours: list[int] | None = None,
    monitor: str = "A",
    dtype: str = "float64",
) -> pd.DataFrame:
    """One monitor's hourly rows, with observation_start at START + the given hour offsets."""
    offsets = hours if hours is not None else list(range(len(values)))
    frame = pd.DataFrame(
        {
            "reporting_year": 2021,
            "station_id": monitor,
            "observation_start": START + pd.to_timedelta(offsets, unit="h"),
            "pollutant": pollutant,
            "value_raw": pd.array(values, dtype=dtype),
        }
    )
    if partner is not None:
        frame["partner_value_raw"] = pd.array(partner, dtype=dtype)
    return frame


def _flagged(flags: pd.DataFrame, column: str) -> list[int]:
    return flags.index[flags[column]].tolist()


def test_one_hour_spike_flagged_and_sustained_onset_not_flagged() -> None:
    spike = apply_rule_flags(_series([10, 10, 10, 80, 10, 10]))
    onset = apply_rule_flags(_series([10, 10, 10, 80, 80, 80]))

    assert _flagged(spike, "flag_spike") == [3]
    assert not spike["flag_dropout"].any()
    assert not onset["flag_spike"].any()
    assert not onset["flag_dropout"].any()


def test_spike_needs_both_the_excursion_and_the_ratio() -> None:
    # 80 vs 30: excursion 50 >= 30 but 80 < 3 x 30. 35 vs 5: ratio met but excursion 30
    # is exactly the minimum, so it counts.
    assert not apply_rule_flags(_series([30, 80, 30]))["flag_spike"].any()
    assert _flagged(apply_rule_flags(_series([5, 35, 5])), "flag_spike") == [1]
    assert not apply_rule_flags(_series([5, 34, 5]))["flag_spike"].any()


def test_first_hour_after_gap_not_scored() -> None:
    # A blank hour before the excursion, and an hour with no row at all, both leave t-1
    # without a value: the hour is not scored, and nothing is imputed.
    blank_before = apply_rule_flags(_series([10, 10, np.nan, 80, 10, 10]))
    absent_before = apply_rule_flags(_series([10, 10, 80, 10, 10], hours=[0, 1, 3, 4, 5]))
    dropout_after_gap = apply_rule_flags(_series([60, 60, np.nan, 2, 60, 60]))

    for flags in (blank_before, absent_before, dropout_after_gap):
        assert not flags["flag_spike"].any()
        assert not flags["flag_dropout"].any()


def test_spike_echoed_by_partner_is_confirmed_and_unechoed_is_unconfirmed() -> None:
    # PM2.5 rises 70 above its neighbours, so PM10 must rise at least 0.5 x 70 = 35.
    echoed = apply_rule_flags(_series([10, 10, 80, 10, 10], partner=[20, 20, 55, 20, 20]))
    unechoed = apply_rule_flags(_series([10, 10, 80, 10, 10], partner=[20, 20, 54, 20, 20]))

    assert _flagged(echoed, "flag_spike") == [2]
    assert _flagged(echoed, "flag_copollutant_checked") == [2]
    assert not echoed["flag_spike_unconfirmed"].any()
    assert _flagged(unechoed, "flag_copollutant_checked") == [2]
    assert _flagged(unechoed, "flag_spike_unconfirmed") == [2]


def test_pm10_spike_uses_its_own_echo_fraction() -> None:
    # PM10 rises 100, so PM2.5 must rise at least 0.2 x 100 = 20.
    echoed = apply_rule_flags(
        _series([10, 10, 110, 10, 10], pollutant="PM10", partner=[5, 5, 25, 5, 5])
    )
    unechoed = apply_rule_flags(
        _series([10, 10, 110, 10, 10], pollutant="PM10", partner=[5, 5, 24, 5, 5])
    )

    assert _flagged(echoed, "flag_copollutant_checked") == [2]
    assert not echoed["flag_spike_unconfirmed"].any()
    assert _flagged(unechoed, "flag_spike_unconfirmed") == [2]


def test_partner_missing_means_not_checked() -> None:
    partner_gap = apply_rule_flags(_series([10, 10, 80, 10, 10], partner=[20, -999, 20, 20, 20]))
    no_partner_column = apply_rule_flags(_series([10, 10, 80, 10, 10]))

    for flags in (partner_gap, no_partner_column):
        assert _flagged(flags, "flag_spike") == [2]
        assert not flags["flag_copollutant_checked"].any()
        assert not flags["flag_spike_unconfirmed"].any()


def test_dropout_mirror_rule() -> None:
    # 60 -> 5 -> 60: 55 below both neighbours and 3 x 5 <= 60.
    echoed = apply_rule_flags(_series([60, 60, 5, 60, 60], partner=[80, 80, 30, 80, 80]))
    unechoed = apply_rule_flags(_series([60, 60, 5, 60, 60], partner=[80, 80, 79, 80, 80]))
    ratio_not_met = apply_rule_flags(_series([60, 60, 25, 60, 60]))
    step_down = apply_rule_flags(_series([60, 60, 5, 5, 5]))

    assert _flagged(echoed, "flag_dropout") == [2]
    assert not echoed["flag_spike"].any()
    assert _flagged(echoed, "flag_copollutant_checked") == [2]
    assert not echoed["flag_spike_unconfirmed"].any()
    assert _flagged(unechoed, "flag_spike_unconfirmed") == [2]
    assert not ratio_not_met["flag_dropout"].any()
    assert not step_down["flag_dropout"].any()


def test_partner_moving_the_other_way_does_not_confirm() -> None:
    # Only a same-direction excursion confirms: a partner that rises during a dropout, or
    # drops during a spike, by more than the own excursion leaves the hour unconfirmed.
    dropout = apply_rule_flags(_series([60, 60, 5, 60, 60], partner=[80, 80, 200, 80, 80]))
    spike = apply_rule_flags(_series([10, 10, 80, 10, 10], partner=[200, 200, 20, 200, 200]))

    assert _flagged(dropout, "flag_dropout") == [2]
    assert _flagged(dropout, "flag_spike_unconfirmed") == [2]
    assert _flagged(spike, "flag_spike") == [2]
    assert _flagged(spike, "flag_spike_unconfirmed") == [2]


def test_pm25_above_pm10_is_never_set_on_pm10() -> None:
    # PM10 well above PM2.5 (the usual case) and PM10 below PM2.5: the PM10 partition
    # never carries the PM2.5 > PM10 flag, which belongs to PM2.5.
    flags = apply_rule_flags(_series([50, 50, 20, 50], pollutant="PM10", partner=[10, 10, 40, 10]))

    assert not flags["flag_pm25_gt_pm10"].any()


def test_run_not_broken_by_gap_up_to_6h_and_broken_by_longer_gap() -> None:
    # Two 12-hour runs of 20 ug/m3 separated by blank hours. Valid hours 6 h apart (5 blank
    # hours) stay one 24-hour run, which is stuck. Valid hours 7 h apart (6 blank hours)
    # end the run, leaving two 12-hour flatlines.
    joined = apply_rule_flags(_series([20.0] * 12 + [np.nan] * 5 + [20.0] * 12))
    split = apply_rule_flags(_series([20.0] * 12 + [np.nan] * 6 + [20.0] * 12))

    joined_valid = joined["run_hours"].notna()
    assert joined.loc[joined_valid, "run_hours"].eq(24).all()
    assert joined.loc[joined_valid, "flag_stuck"].all()
    split_valid = split["run_hours"].notna()
    assert split.loc[split_valid, "run_hours"].eq(12).all()
    assert split.loc[split_valid, "flag_flatline"].all()
    assert not split["flag_stuck"].any()


def test_a_different_value_ends_a_run() -> None:
    flags = apply_rule_flags(_series([20.0] * 12 + [21.0] + [20.0] * 12))

    assert flags["run_hours"].tolist() == [12] * 12 + [1] + [12] * 12
    assert not flags["flag_stuck"].any()


def test_float64_and_Float64_inputs_give_identical_flags() -> None:
    values = [np.nan, *([5.0] * 12), np.nan, *([7.0] * 12)]
    plain = apply_rule_flags(_series(values, dtype="float64"))
    nullable = apply_rule_flags(_series(values, dtype="Float64"))

    pd.testing.assert_frame_equal(plain, nullable)
    assert int(plain["flag_flatline"].sum()) == 24
    assert _flagged(plain, "flag_missing") == [0, 13]
    assert not plain["flag_negative"].any()


def test_sentinel_next_to_real_value_creates_no_spike() -> None:
    # The 0.1.0 rate-of-change rule flagged the hour after every -999.
    around_sentinel = apply_rule_flags(_series([10, 10, -999, 10, 10, -9999, 12, 10]))
    spike_beside_sentinel = apply_rule_flags(_series([10, -999, 90, 10, 10]))
    # Negatives are removed before any difference too: 80 has no valid t-1 here.
    spike_beside_negative = apply_rule_flags(_series([-5, 80, 10]))

    assert _flagged(around_sentinel, "flag_missing") == [2, 5]
    assert _flagged(spike_beside_negative, "flag_negative") == [0]
    for flags in (around_sentinel, spike_beside_sentinel, spike_beside_negative):
        assert not flags["flag_spike"].any()
        assert not flags["flag_dropout"].any()


def test_range_limit_985_repeated_flagged() -> None:
    plateau = apply_rule_flags(_series([400, 985, 985, 985, 600], pollutant="PM10"))
    single = apply_rule_flags(_series([400, 985, 600], pollutant="PM10"))
    below_floor = apply_rule_flags(_series([400, 899, 899, 899, 600], pollutant="PM10"))
    pm25 = apply_rule_flags(_series([100, 600, 600, 100], pollutant="PM25"))

    assert _flagged(plateau, "flag_range_limit") == [1, 2, 3]
    assert not single["flag_range_limit"].any()
    assert not below_floor["flag_range_limit"].any()
    assert _flagged(pm25, "flag_range_limit") == [1, 2]


def test_ceiling_held_24h_is_a_range_limit_not_stuck() -> None:
    # Monitor 437371 in the dust storm of 2002-03-21: 565, then exactly 995 PM10 for 24
    # hours, then 550. A reading at the ceiling is a lower bound, kept however long it is
    # held. The same run below the range-limit floor is a stuck instrument.
    held = [13.0, 43.0, 565.0, *([995.0] * 24), 550.0, 397.0]
    ceiling = apply_rule_flags(_series(held, pollutant="PM10"))
    at_floor = apply_rule_flags(_series([565.0, *([900.0] * 24), 550.0], pollutant="PM10"))
    below = apply_rule_flags(_series([565.0, *([899.0] * 24), 550.0], pollutant="PM10"))
    pm25 = apply_rule_flags(_series([100.0, *([500.0] * 30), 100.0], pollutant="PM25"))

    plateau = list(range(3, 27))
    assert not ceiling["flag_stuck"].any()
    assert _flagged(ceiling, "flag_range_limit") == plateau
    assert _flagged(ceiling, "flag_flatline") == plateau
    assert ceiling.loc[plateau, "run_hours"].eq(24).all()
    assert not at_floor["flag_stuck"].any()
    assert at_floor["flag_range_limit"].sum() == 24
    assert _flagged(below, "flag_stuck") == list(range(1, 25))
    assert not below["flag_range_limit"].any()
    assert not pm25["flag_stuck"].any()
    assert pm25["flag_range_limit"].sum() == 30


def test_hour24_adjacency_uses_observation_start() -> None:
    # AirKorea's hour 24 of 31 December is 2022-01-01 00:00 hour-ending, i.e. the hour
    # starting 2021-12-31 23:00, right after hour 23.
    raw = ["2021123122", "2021123123", "2021123124"]
    hour_ending = pd.to_datetime(["2021-12-31 22:00", "2021-12-31 23:00", "2022-01-01 00:00"])
    frame = pd.DataFrame(
        {
            "reporting_year": 2021,
            "station_id": "A",
            "datetime": hour_ending,
            "observation_start": hour_ending - pd.Timedelta(hours=1),
            "measurement_datetime_raw": raw,
            "pollutant": "PM25",
            "value_raw": [10.0, 80.0, 10.0],
        }
    )

    assert _flagged(apply_rule_flags(frame), "flag_spike") == [1]


def test_flags_follow_time_not_row_order() -> None:
    frame = _series([10, 10, 10, 80, 10, 10, 60, 60, 5, 60, 60])
    shuffled = frame.sample(frac=1.0, random_state=3)

    in_order = apply_rule_flags(frame)
    out_of_order = apply_rule_flags(shuffled).sort_index()

    pd.testing.assert_frame_equal(in_order, out_of_order)
    assert _flagged(in_order, "flag_spike") == [3]
    assert _flagged(in_order, "flag_dropout") == [8]


def test_monitors_are_separate_series() -> None:
    frame = pd.concat(
        [_series([10, 10], monitor="A"), _series([80, 10], hours=[2, 3], monitor="B")],
        ignore_index=True,
    )
    # B's first hour follows A's last hour in time but belongs to another monitor.
    assert not apply_rule_flags(frame)["flag_spike"].any()


def test_gas_flatline_at_resolution_floor_not_flagged() -> None:
    at_floor = apply_rule_flags(_series([0.003] * 24, pollutant="SO2"))
    above_floor = apply_rule_flags(_series([0.004] * 12, pollutant="SO2"))
    co_at_floor = apply_rule_flags(_series([0.3] * 24, pollutant="CO"))

    assert not at_floor["flag_flatline"].any()
    assert above_floor["flag_flatline"].all()
    assert not co_at_floor["flag_flatline"].any()
    # Gases never get the stuck-instrument mask.
    assert not above_floor["flag_stuck"].any()


def test_pm25_above_pm10_flagged_beyond_tolerance() -> None:
    flags = apply_rule_flags(_series([50, 40, 50, 40], partner=[30, 30, np.nan, 50]))

    assert _flagged(flags, "flag_pm25_gt_pm10") == [0]


def test_dual_listed_station_twins_get_one_series_and_identical_flags() -> None:
    # 2023-2026 list four stations under two network types: every hour appears twice.
    single = _series([10, 10, 80, 10, 10])
    twins = pd.concat([single, single], ignore_index=True)

    flags = apply_rule_flags(twins)

    assert flags["flag_duplicate"].all()
    assert not flags["flag_duplicate_conflict"].any()
    assert _flagged(flags, "flag_spike") == [2, 7]
    assert flags["run_hours"].tolist() == [2, 2, 1, 2, 2] * 2


def test_hard_invalid_rows_get_no_series_flags() -> None:
    flags = apply_rule_flags(_series([20.0] * 12 + [-999.0] + [20.0] * 12 + [-5.0]))

    assert flags.loc[12, "run_hours"] is pd.NA
    assert not flags.loc[12, ["flag_flatline", "flag_stuck"]].any()
    assert flags.loc[25, "flag_negative"]
    assert flags.loc[25, "run_hours"] is pd.NA
    assert not flags.loc[25, ["flag_flatline", "flag_stuck"]].any()
    assert flags["run_hours"].dtype == "Int32"


def test_rules_need_a_threshold_for_the_pollutant() -> None:
    config = RuleConfig(spike_min_excursion={"PM10": 50.0})
    with pytest.raises(ValueError, match="spike_min_excursion has no value for PM25"):
        apply_rule_flags(_series([10, 10]), config)


def test_flag_columns_come_out_in_documented_order() -> None:
    flags = apply_rule_flags(_series([10, 10]))
    assert flags.columns.tolist() == [*FLAG_COLUMNS, "run_hours"]


def test_packaged_rules_match_rule_defaults() -> None:
    settings = yaml.safe_load(DEFAULT_QC_CONFIG.read_text(encoding="utf-8"))
    assert set(settings) == {"rules", "aggregation"}
    assert RuleConfig.from_mapping(settings["rules"]) == RuleConfig()


def test_replaced_rule_keys_are_refused_with_their_replacement() -> None:
    with pytest.raises(ValueError, match="bounds .*review_above"):
        RuleConfig.from_mapping({"bounds": {"PM10": [0.0, 2000.0]}})


def test_rules_checksum_follows_values_not_key_order() -> None:
    first = RuleConfig.from_mapping({"review_above": {"PM10": 2000.0, "PM25": 1000.0}})
    second = RuleConfig.from_mapping({"review_above": {"PM25": 1000.0, "PM10": 2000.0}})
    changed = RuleConfig.from_mapping({"review_above": {"PM25": 900.0, "PM10": 2000.0}})

    assert first.sha256() == second.sha256()
    assert first.sha256() != changed.sha256()
