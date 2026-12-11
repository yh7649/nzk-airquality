"""The canonical, attributes and QC stages run in sequence on what each one really writes.

Each stage's own tests build the other stages' inputs by hand. These tests instead run
``canonicalize_archives`` on small AirKorea-shaped archives and feed its parts to
``build_monitor_attributes`` and ``clean_qc_partitions``, checking the interfaces the
three stages rely on: ``observation_start`` (hour start) for every time rule, the
co-located instrument read from the same source row, one identity and one series for a
station listed under two network labels, the canonical part record that QC's reuse
fingerprint reads, ``pollutants_present`` deciding which QC partitions exist, and the
producer record both stage manifests carry.
"""

from __future__ import annotations

from io import BytesIO
import json
from pathlib import Path
from zipfile import ZipFile

import pandas as pd
import pytest

from nzk_airquality import __version__, provenance
from nzk_airquality.attributes import build_monitor_attributes
from nzk_airquality.canonical import _resolve_path, canonicalize_archives, load_canonical_manifest
from nzk_airquality.pipeline import _selected_years
from nzk_airquality.qc import OUTPUT_COLUMNS, clean_qc_partitions
from nzk_airquality.scrape.archives import file_sha256

RETRIEVED = "2026-07-01T00:53:58.264929+00:00"


def _archive(archive_dir: Path, year: int, rows: list[dict[str, object]]) -> Path:
    archive_dir.mkdir(parents=True, exist_ok=True)
    buffer = BytesIO()
    pd.DataFrame(rows).to_excel(buffer, index=False)
    path = archive_dir / f"airkorea_hourly_finalized_{year}.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr(f"{year}-01.xlsx", buffer.getvalue())
    return path


def _metadata(archive_dir: Path, paths: list[Path], *, provisional: bool = False) -> None:
    records = [
        {
            "year": int(path.stem.rsplit("_", 1)[-1]),
            "file": path.name,
            "sha256": file_sha256(path),
            "provisional": provisional,
        }
        for path in paths
    ]
    (archive_dir / "metadata.json").write_text(json.dumps({"files": records}), encoding="utf-8")


def _registry(tmp_path: Path, stations: dict[str, tuple[str, str]]) -> Path:
    """A registry snapshot listing each station's name and address, as data.go.kr does."""
    path = tmp_path / "stations" / "airkorea_station_registry_current.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "station_name": [name for name, _ in stations.values()],
            "address": [address for _, address in stations.values()],
            "latitude": [34.6 + index for index in range(len(stations))],
            "longitude": [126.1 + index for index in range(len(stations))],
            "network_name": ["국가배경농도"] * len(stations),
            "installation_year": [2010] * len(stations),
            "pollutants_reported": ["PM10, PM2.5"] * len(stations),
            "registry_retrieved_at_utc": [RETRIEVED] * len(stations),
        }
    ).to_csv(path, index=False)
    return path


def _attributes(tmp_path: Path, canonical_dir: Path, registry: Path) -> pd.DataFrame:
    return build_monitor_attributes(
        canonical_dir=canonical_dir,
        registry_path=registry,
        interim_crosswalk_path=tmp_path / "crosswalk.csv",
        attributes_parquet_path=tmp_path / "attributes.parquet",
        attributes_csv_path=tmp_path / "attributes.csv",
    )


def _clean(tmp_path: Path, canonical_dir: Path, pollutants: set[str]) -> dict:
    manifest = clean_qc_partitions(
        canonical_dir=canonical_dir, output_dir=tmp_path / "qc", pollutants=pollutants
    )
    return json.loads(manifest.read_text(encoding="utf-8"))


def _partition(tmp_path: Path, year: int, pollutant: str) -> pd.DataFrame:
    path = tmp_path / "qc" / f"year={year}" / f"pollutant={pollutant}"
    return pd.read_parquet(path / "air_quality_hourly_qc.parquet")


def _statuses(manifest: dict) -> dict[str, str]:
    return {record["pollutant"]: record["status"] for record in manifest["partitions"]}


def test_hour_24_spike_in_2004_form_is_scored_and_checked_against_the_same_row(
    tmp_path: Path,
) -> None:
    # 2004 writes 'YYYY-MM-DD HH'. Hour 24 of 1 January starts at 23:00 that day, so its
    # neighbours are hour 23 of 1 January and hour 01 of 2 January.
    stamps = [f"2004-01-{day:02d} {hour:02d}" for day in (1, 2) for hour in range(1, 25)]
    spike = stamps.index("2004-01-01 24")
    rows = []
    for station, echoed in (("111121", True), ("111122", False)):
        for index, stamp in enumerate(stamps):
            pm25 = 10.0 + (index % 5) * 0.2
            pm10 = 2 * pm25
            if index == spike:
                pm25 = 80.0
                pm10 = 150.0 if echoed else pm10
            rows.append(
                {
                    "지역": "서울",
                    "측정소코드": station,
                    "측정소명": station,
                    "측정일시": stamp,
                    "PM10": pm10,
                    "PM2.5": pm25,
                    "주소": f"서울 중구 덕수궁길 {station[-1]}",
                }
            )
    archive_dir = tmp_path / "raw"
    _metadata(archive_dir, [_archive(archive_dir, 2004, rows)])
    canonical_dir = tmp_path / "canonical"
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)
    (part,) = load_canonical_manifest(canonical_dir)["parts"]
    assert part["datetime_unparsed"] == 0
    canonical = pd.read_parquet(_resolve_path(part["output"]))

    _clean(tmp_path, canonical_dir, {"PM25", "PM10"})
    pm25 = _partition(tmp_path, 2004, "PM25")
    assert pm25.columns.tolist() == OUTPUT_COLUMNS
    assert pm25["value_raw"].equals(canonical["PM25"])
    at_spike = pm25[pm25["measurement_datetime_raw"] == "2004-01-01 24"].set_index("station_id")
    assert (at_spike["observation_start"] == pd.Timestamp("2004-01-01 23:00")).all()
    assert at_spike["flag_spike"].all()
    assert at_spike["flag_copollutant_checked"].all()
    assert at_spike["flag_spike_unconfirmed"].to_dict() == {"111121": False, "111122": True}
    # Qualifier flags never mask.
    assert at_spike["qc_status"].eq("review").all()
    assert at_spike["value_analysis"].eq(80.0).all()
    assert pm25["flag_spike"].sum() == 2
    assert not pm25["flag_dropout"].any()

    pm10 = _partition(tmp_path, 2004, "PM10")
    flagged = pm10[pm10["flag_spike"]]
    assert flagged["station_id"].tolist() == ["111121"]
    assert flagged["measurement_datetime_raw"].tolist() == ["2004-01-01 24"]
    assert not flagged["flag_spike_unconfirmed"].any()
    assert not pm10["flag_pm25_gt_pm10"].any()


def test_dual_listed_station_is_one_identity_and_one_hourly_series(tmp_path: Path) -> None:
    # From 2023 AirKorea lists four background stations twice an hour, once under
    # 교외대기 and once under 국가배경농도, with the same values.
    stamps = [f"20240101{hour:02d}" for hour in range(1, 25)]
    stations = {
        "238191": ("저구리", "경남 거제시 남부면 저구리 123"),
        "534461": ("파도리", "충남 태안군 소원면 파도리 456"),
    }
    rows = []
    for station, (name, address) in stations.items():
        for index, stamp in enumerate(stamps):
            for network in ("교외대기", "국가배경농도"):
                value: float | None = 8.0 + (index % 4)
                if station == "534461" and index == 5 and network == "국가배경농도":
                    value = None  # a blank twin is not a conflict
                if station == "534461" and index == 9 and network == "국가배경농도":
                    value = 30.0  # two different values for one hour are
                rows.append(
                    {
                        "지역": "경남" if station == "238191" else "충남",
                        "망": network,
                        "측정소코드": station,
                        "측정소명": name,
                        "측정일시": stamp,
                        "PM10": 2 * (8.0 + (index % 4)),
                        "PM2.5": value,
                        "주소": address,
                    }
                )
    archive_dir = tmp_path / "raw"
    _metadata(archive_dir, [_archive(archive_dir, 2024, rows)])
    canonical_dir = tmp_path / "canonical"
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)

    attributes = _attributes(tmp_path, canonical_dir, _registry(tmp_path, stations))
    assert len(attributes) == 2
    for record in attributes.to_dict("records"):
        assert record["coordinate_match_method"] == "address_exact"
        assert record["station_type"] == "background"
        assert record["station_area"] == "rural"
        assert record["historical_network_type"] == "교외대기 | 국가배경농도"
        assert pd.notna(record["latitude"])

    _clean(tmp_path, canonical_dir, {"PM25"})
    qc = _partition(tmp_path, 2024, "PM25")
    assert qc["flag_duplicate"].all()
    clean_station = qc[qc["station_id"] == "238191"]
    assert not clean_station["flag_duplicate_conflict"].any()
    assert clean_station["qc_status"].eq("review").all()
    assert clean_station["value_analysis"].equals(clean_station["value_raw"])
    # Twins share every series result, so a run counts each hour once.
    per_hour = clean_station.groupby("observation_start")
    assert per_hour[["flag_flatline", "flag_spike", "run_hours"]].nunique().max().max() == 1

    other = qc[qc["station_id"] == "534461"].set_index(["measurement_datetime_raw", "qc_status"])
    blank_hour = other.loc["2024010106"]
    assert sorted(blank_hour.index) == ["invalid", "review"]
    assert blank_hour.loc["review", "value_analysis"] == 9.0
    conflict_hour = qc[(qc["station_id"] == "534461") & qc["flag_duplicate_conflict"]]
    assert conflict_hour["measurement_datetime_raw"].tolist() == ["2024010110"] * 2
    assert conflict_hour["qc_status"].eq("invalid").all()
    assert conflict_hour["value_analysis"].isna().all()


def test_restored_metadata_rebuilds_canonical_and_then_qc(tmp_path: Path) -> None:
    rows = [
        {
            "지역": "서울",
            "망": "도시대기",
            "측정소코드": "111121",
            "측정소명": "중구",
            "측정일시": f"20210101{hour:02d}",
            "PM10": 30.0 + hour,
            "PM2.5": 15.0 + hour,
            "주소": "서울 중구 덕수궁길 15",
        }
        for hour in range(1, 25)
    ]
    archive_dir = tmp_path / "raw"
    archive = _archive(archive_dir, 2021, rows)
    canonical_dir = tmp_path / "canonical"
    with pytest.warns(UserWarning, match="No metadata.json record"):
        canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)
    first = _clean(tmp_path, canonical_dir, {"PM25", "PM10"})
    assert _statuses(first) == {"PM10": "written", "PM25": "written"}
    assert _partition(tmp_path, 2021, "PM25")["archive_provisional"].all()

    # The same bytes, now recorded as final: canonical rebuilds its part, so QC must too.
    _metadata(archive_dir, [archive], provisional=False)
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)
    (part,) = load_canonical_manifest(canonical_dir)["parts"]
    assert part["status"] == "rebuilt_stale"
    assert part["archive_provisional"] is False
    second = _clean(tmp_path, canonical_dir, {"PM25", "PM10"})
    assert _statuses(second) == {"PM10": "rebuilt_stale", "PM25": "rebuilt_stale"}
    assert not _partition(tmp_path, 2021, "PM25")["archive_provisional"].any()

    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)
    third = _clean(tmp_path, canonical_dir, {"PM25", "PM10"})
    assert load_canonical_manifest(canonical_dir)["parts"][0]["status"] == "reused"
    assert _statuses(third) == {"PM10": "reused", "PM25": "reused"}


def test_empty_pm25_column_gives_no_pm25_partition(tmp_path: Path) -> None:
    # 2014's workbooks have a PM2.5 header over an empty column.
    rows = [
        {
            "지역": "서울",
            "망": "도시대기",
            "측정소코드": "111121",
            "측정소명": "중구",
            "측정일시": f"20140101{hour:02d}",
            "PM10": 40.0 + hour,
            "PM2.5": None,
            "주소": "서울 중구 덕수궁길 15",
        }
        for hour in range(1, 25)
    ]
    archive_dir = tmp_path / "raw"
    _metadata(archive_dir, [_archive(archive_dir, 2014, rows)])
    canonical_dir = tmp_path / "canonical"
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)
    assert load_canonical_manifest(canonical_dir)["parts"][0]["pollutants_present"] == ["PM10"]

    manifest = _clean(tmp_path, canonical_dir, {"PM25", "PM10"})
    assert _statuses(manifest) == {"PM10": "written"}
    assert not (tmp_path / "qc" / "year=2014" / "pollutant=PM25").exists()
    pm10 = _partition(tmp_path, 2014, "PM10")
    assert pm10["qc_status"].eq("pass").all()
    assert not pm10["flag_copollutant_checked"].any()


def test_build_selects_the_years_the_canonical_stage_reads(tmp_path: Path) -> None:
    archive_dir = tmp_path / "raw"
    rows = [{"측정소코드": "111121", "측정일시": "2021010101", "PM10": 40.0}]
    archive = _archive(archive_dir, 2021, rows)
    _metadata(archive_dir, [archive])
    # A hand-made backup and an unrelated ZIP are ignored, as the canonical stage ignores them.
    (archive_dir / "airkorea_hourly_finalized_2021_backup.zip").write_bytes(archive.read_bytes())
    (archive_dir / "notes.zip").write_bytes(b"not an archive")

    assert _selected_years(archive_dir, 2021, 2021) == {2021}
    assert _selected_years(archive_dir, 2020, 2020) == set()
    assert _selected_years(archive_dir, None, None) is None


class _LocalInstall:
    """What importlib.metadata reports for an editable install from a local checkout."""

    def __init__(self, checkout: Path, version: str = __version__) -> None:
        self.version = version
        self._direct_url = json.dumps({"url": checkout.as_uri(), "dir_info": {"editable": True}})

    def read_text(self, name: str) -> str | None:
        return self._direct_url if name == "direct_url.json" else None


def test_stage_manifests_name_a_local_checkout_without_its_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkout = tmp_path / "home" / "someone" / "nzk-airquality"
    monkeypatch.setattr(provenance.metadata, "distribution", lambda name: _LocalInstall(checkout))
    rows = [
        {
            "지역": "서울",
            "망": "도시대기",
            "측정소코드": "111121",
            "측정소명": "중구",
            "측정일시": f"20210101{hour:02d}",
            "PM10": 30.0 + hour,
            "PM2.5": 15.0 + hour,
            "주소": "서울 중구 덕수궁길 15",
        }
        for hour in range(1, 25)
    ]
    archive_dir = tmp_path / "raw"
    _metadata(archive_dir, [_archive(archive_dir, 2021, rows)])
    canonical_dir = tmp_path / "canonical"
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)
    _attributes(
        tmp_path, canonical_dir, _registry(tmp_path, {"111121": ("중구", "서울 중구 덕수궁길 15")})
    )
    qc = _clean(tmp_path, canonical_dir, {"PM25"})

    sidecar = json.loads((tmp_path / "attributes.json").read_text(encoding="utf-8"))
    for record in (sidecar["producer"], qc["partitions"][0]["producer"]):
        assert record["source"] == "nzk-airquality"
        assert str(checkout) not in json.dumps(record)


def test_producer_records_the_running_version_when_the_install_is_stale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # An editable install made before the version bump still says 0.1.0 in its metadata.
    stale = _LocalInstall(tmp_path / "nzk-airquality", version="0.1.0")
    monkeypatch.setattr(provenance.metadata, "distribution", lambda name: stale)
    with pytest.warns(UserWarning, match="Reinstall"):
        record = provenance.producer()
    assert record["version"] == __version__
    assert record["installed_version"] == "0.1.0"

    current = _LocalInstall(tmp_path / "nzk-airquality")
    monkeypatch.setattr(provenance.metadata, "distribution", lambda name: current)
    record = provenance.producer()
    assert record["version"] == __version__
    assert "installed_version" not in record

    def not_installed(name: str) -> None:
        raise provenance.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(provenance.metadata, "distribution", not_installed)
    assert provenance.producer()["version"] == __version__
