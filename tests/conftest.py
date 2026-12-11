"""Point the workspace at a throwaway folder before nzk_airquality is imported.

Module defaults resolve against NZK_AIRQUALITY_HOME when the package is first imported,
so a test that relies on them must never write into the checkout or a real workspace.
This overrides the variable even when the Makefile exports it.

Tests that run ``pipeline.build`` with its default paths take the ``workspace`` fixture,
which empties the throwaway workspace's ``data/`` before and after the test, so no test
sees another's archives or partitions. ``make_archive``, ``make_registry`` and
``pm_rows`` build small AirKorea-shaped inputs.
"""

import atexit
from io import BytesIO
import json
import math
import os
from pathlib import Path
import shutil
import tempfile
from zipfile import ZipFile

import pandas as pd
import pytest

_WORKSPACE = tempfile.mkdtemp(prefix="nzk-airquality-tests-")
os.environ["NZK_AIRQUALITY_HOME"] = _WORKSPACE
atexit.register(shutil.rmtree, _WORKSPACE, ignore_errors=True)

DOWNLOADED_AT = "2026-07-01T01:02:03+00:00"
REGISTRY_RETRIEVED = "2026-07-01T00:53:58+00:00"


@pytest.fixture
def workspace() -> Path:
    """The throwaway workspace root, with an empty data/ folder."""
    from nzk_airquality.config.paths import DATA_DIR, WORKSPACE_ROOT

    assert WORKSPACE_ROOT == Path(_WORKSPACE).resolve()
    shutil.rmtree(DATA_DIR, ignore_errors=True)
    yield WORKSPACE_ROOT
    shutil.rmtree(DATA_DIR, ignore_errors=True)


@pytest.fixture
def pm_rows():
    """Hourly AirKorea rows for January: ``stations`` maps code -> (name, address, offset)."""

    def rows(
        year: int,
        stations: dict[str, tuple[str, str, float]],
        *,
        days: int = 2,
        network: str = "도시대기",
    ) -> list[dict[str, object]]:
        result = []
        for code, (name, address, offset) in stations.items():
            for day in range(1, days + 1):
                for hour in range(1, 25):
                    index = (day - 1) * 24 + hour
                    result.append(
                        {
                            "지역": "서울",
                            "망": network,
                            "측정소코드": code,
                            "측정소명": name,
                            "측정일시": f"{year}01{day:02d}{hour:02d}",
                            "PM10": 40 + offset + 2 * math.sin(index / 4),
                            "PM2.5": 20 + offset + math.sin(index / 4),
                            "주소": address,
                        }
                    )
        return result

    return rows


@pytest.fixture
def make_archive():
    """Write ``airkorea_hourly_finalized_<year>.zip`` and, by default, its metadata record."""
    from nzk_airquality.scrape.archives import file_sha256

    def make(
        archive_dir: Path,
        year: int,
        rows: list[dict[str, object]],
        *,
        record: bool = True,
        provisional: bool = False,
    ) -> Path:
        archive_dir.mkdir(parents=True, exist_ok=True)
        buffer = BytesIO()
        pd.DataFrame(rows).to_excel(buffer, index=False)
        path = archive_dir / f"airkorea_hourly_finalized_{year}.zip"
        with ZipFile(path, "w") as archive:
            archive.writestr(f"{year}-01.xlsx", buffer.getvalue())
        if record:
            metadata_path = archive_dir / "metadata.json"
            payload = (
                json.loads(metadata_path.read_text(encoding="utf-8"))
                if metadata_path.exists()
                else {"files": []}
            )
            files = [item for item in payload["files"] if int(item["year"]) != year]
            files.append(
                {
                    "year": year,
                    "file": path.name,
                    "sha256": file_sha256(path),
                    "provisional": provisional,
                    "downloaded_at_utc": DOWNLOADED_AT,
                    "url": f"https://www.airkorea.or.kr/jfile/readDownloadFile.do?year={year}",
                }
            )
            payload["files"] = sorted(files, key=lambda item: int(item["year"]))
            metadata_path.write_text(json.dumps(payload), encoding="utf-8")
        return path

    return make


@pytest.fixture
def make_registry():
    """Write a registry snapshot and its .metadata.json: name -> (address, lat, lon)."""
    from nzk_airquality.scrape.archives import file_sha256

    def make(path: Path, stations: dict[str, tuple[str, float, float]]) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            {
                "station_name": list(stations),
                "address": [address for address, _, _ in stations.values()],
                "latitude": [latitude for _, latitude, _ in stations.values()],
                "longitude": [longitude for _, _, longitude in stations.values()],
                "network_name": ["도시대기"] * len(stations),
                "installation_year": [2000] * len(stations),
                "pollutants_reported": ["PM10, PM2.5"] * len(stations),
                "registry_retrieved_at_utc": [REGISTRY_RETRIEVED] * len(stations),
            }
        ).to_csv(path, index=False)
        path.with_suffix(".metadata.json").write_text(
            json.dumps(
                {
                    "retrieved_at_utc": REGISTRY_RETRIEVED,
                    "rows": len(stations),
                    "sha256": file_sha256(path),
                }
            ),
            encoding="utf-8",
        )
        return path

    return make


STATIONS = {
    "111121": ("중구", "서울 중구 덕수궁길 15", 0.0),
    "111123": ("종로구", "서울 종로구 종로35가길 19", 1.0),
}


@pytest.fixture
def stage_chain(make_archive, make_registry, pm_rows):
    """Run canonicalize, attributes and clean on small archives under ``root``.

    Returns the keyword arguments ``aggregate_qc_partitions`` needs for that chain, with
    the QC config at ``config_path`` (the packaged one unless given).
    """
    from nzk_airquality.attributes import build_monitor_attributes
    from nzk_airquality.canonical import canonicalize_archives
    from nzk_airquality.qc import DEFAULT_CONFIG, clean_qc_partitions

    def run(
        root: Path,
        years: tuple[int, ...] = (2024,),
        *,
        config_path: Path | None = None,
        pollutants: frozenset[str] = frozenset({"PM10", "PM25"}),
    ) -> dict[str, object]:
        archive_dir = root / "raw"
        for year in years:
            make_archive(archive_dir, year, pm_rows(year, STATIONS))
        registry = make_registry(
            root / "stations" / "airkorea_station_registry_current.csv",
            {
                name: (address, 37.56 + offset / 100, 126.97 + offset / 100)
                for name, address, offset in STATIONS.values()
            },
        )
        canonical_dir = root / "canonical"
        canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)
        attributes_path = root / "attributes.parquet"
        build_monitor_attributes(
            canonical_dir=canonical_dir,
            registry_path=registry,
            interim_crosswalk_path=root / "crosswalk.csv",
            attributes_parquet_path=attributes_path,
            attributes_csv_path=root / "attributes.csv",
        )
        config = config_path or DEFAULT_CONFIG
        clean_qc_partitions(
            canonical_dir=canonical_dir,
            output_dir=root / "qc",
            config_path=config,
            pollutants=set(pollutants),
        )
        return {
            "final_qc_dir": root / "qc",
            "aggregate_dir": root / "aggregates",
            "attributes_path": attributes_path,
            "canonical_dir": canonical_dir,
            "config_path": config,
            "monthly_raw_path": root / "monthly_raw.parquet",
            "monthly_qc_path": root / "monthly_qc.parquet",
            "annual_parquet_path": root / "annual.parquet",
            "annual_csv_path": root / "annual.csv",
        }

    return run
