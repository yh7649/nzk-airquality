from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path

import pandas as pd
import pytest

from nzk_airquality.attributes import ATTRIBUTES_STAGE_VERSION, build_monitor_attributes

RETRIEVED = "2026-07-01T00:53:58.264929+00:00"

# Station identity as canonical parts carry it. The part has no datetime column: the
# attributes stage reads only the identity columns.
IDENTITIES = [
    # 238122 is Ulsan's 부곡동, and Busan's 221251 has the same name once normalized.
    ("238122", 2021, "부곡동(울산)", "울산 남구 처용로 260-37", "울산 남구", "도시대기"),
    ("221251", 2021, "부곡동", "부산 금정구 부곡로156번길 7", "부산 금정구", "도시대기"),
    # The registry's 태전동 site was installed in 2023.
    (
        "422155",
        2021,
        "태전동",
        "대구 북구 태전동 1076-5 (태암초등학교)",
        "대구 북구",
        "도시대기",
    ),
    ("324124", 2021, "노대동", "광주광역시 남구 덕남길 7", "광주 남구", "도시대기"),
    ("336112", 2021, "부흥동", "전남 목포시 삼향천로 28(옥암동)", "전남 목포시", "도시대기"),
    ("324124", 2005, "노대동", "광주 남구 노대동", "광주", pd.NA),
]

REGISTRY = pd.DataFrame(
    {
        "latitude": [35.497, 35.923, 35.100, 34.804],
        "pollutants_reported": ["PM10, PM2.5"] * 4,
        "network_name": ["도시대기"] * 4,
        "installation_year": [2000, 2023, 2019, 2013],
        "address": [
            "울산 남구 처용로 260-37 대경기계기술",
            "대구 북구 태전동 1076-5 (태암초등학교) 태암초등학교 남관 4층 옥상",
            "전남광주통합특별시 남구 덕남길 7 문화관 근처 (노대동)",
            "전남광주통합특별시 목포시 삼향천로 28(옥암동) 부흥동주민센터",
        ],
        "station_name": ["부곡동(울산)", "태전동", "노대동", "부흥동"],
        "longitude": [129.339, 128.556, 126.897, 126.435],
        "registry_retrieved_at_utc": [RETRIEVED] * 4,
    }
)


def _canonical(tmp_path: Path) -> Path:
    canonical_dir = tmp_path / "canonical"
    part = canonical_dir / "year=2021" / "part-0000.parquet"
    part.parent.mkdir(parents=True)
    frame = pd.DataFrame(
        IDENTITIES,
        columns=[
            "station_id",
            "reporting_year",
            "station_name",
            "address",
            "region",
            "network_type",
        ],
    )
    frame["reporting_year"] = frame["reporting_year"].astype("Int64")
    frame.to_parquet(part, index=False)
    (canonical_dir / "manifest.json").write_text(
        json.dumps({"parts": [{"output": str(part)}]}), encoding="utf-8"
    )
    return canonical_dir


def _registry(tmp_path: Path, *, metadata: bool) -> Path:
    path = tmp_path / "stations" / "airkorea_station_registry_current.csv"
    path.parent.mkdir(parents=True)
    REGISTRY.to_csv(path, index=False, encoding="utf-8-sig")
    if metadata:
        path.with_suffix(".metadata.json").write_text(
            json.dumps(
                {
                    "retrieved_at_utc": "2026-07-01T00:53:58.275653+00:00",
                    "rows": len(REGISTRY),
                    "sha256": sha256(path.read_bytes()).hexdigest(),
                }
            ),
            encoding="utf-8",
        )
    return path


def _build(tmp_path: Path, registry: Path, **kwargs: object) -> pd.DataFrame:
    out = tmp_path / "out"
    return build_monitor_attributes(
        canonical_dir=_canonical(tmp_path),
        registry_path=registry,
        interim_crosswalk_path=out / "crosswalk.csv",
        attributes_parquet_path=out / "attributes.parquet",
        attributes_csv_path=out / "attributes.csv",
        **kwargs,  # type: ignore[arg-type]
    )


def test_registry_attributes_not_joined_through_name_only_candidate(tmp_path: Path) -> None:
    attributes = _build(tmp_path, _registry(tmp_path, metadata=True))
    rows = attributes[attributes["year"] == 2021].set_index("station_id")

    busan = rows.loc["221251"]
    assert busan["coordinate_match_method"] == "name_only_with_address_change"
    assert busan["current_registry_address"] == "울산 남구 처용로 260-37 대경기계기술"
    registry_columns = [column for column in rows if column.startswith("registry_")]
    assert "registry_latitude" in registry_columns
    for column in registry_columns:
        assert pd.isna(busan[column]), column
    # matched_by_address decides the join. It stays in the interim crosswalk, not the table.
    assert "matched_by_address" not in attributes
    crosswalk = pd.read_csv(tmp_path / "out" / "crosswalk.csv", dtype={"station_id": str})
    flags = crosswalk[crosswalk["year"] == 2021].set_index("station_id")["matched_by_address"]
    assert flags.to_dict() == {
        "221251": False,
        "238122": True,
        "324124": True,
        "336112": True,
        "422155": True,
    }

    ulsan = rows.loc["238122"]
    assert ulsan["coordinate_match_method"] == "name_address_prefix"
    assert ulsan["registry_latitude"] == pytest.approx(35.497)
    assert ulsan["registry_station_name"] == "부곡동(울산)"

    # Installed after the data year: the registry row is shown, its coordinates are not used.
    late = rows.loc["422155"]
    assert late["coordinate_match_method"] == "site_installed_after_year"
    assert pd.isna(late["latitude"])
    assert late["registry_installation_year"] == 2023
    assert late["registry_latitude"] == pytest.approx(35.923)


def test_attributes_sidecar_records_registry_sha_and_counts(tmp_path: Path) -> None:
    registry = _registry(tmp_path, metadata=True)
    historical = tmp_path / "historical.csv"
    pd.DataFrame(
        {"station_id": ["324124"], "year": [2005], "latitude": [35.1], "longitude": [126.9]}
    ).to_csv(historical, index=False)
    attributes = _build(tmp_path, registry, historical_stations_path=historical)

    sidecar = json.loads((tmp_path / "out" / "attributes.json").read_text(encoding="utf-8"))
    assert sidecar["stage_version"] == ATTRIBUTES_STAGE_VERSION == 3
    assert sidecar["registry"] == {
        "file": "airkorea_station_registry_current.csv",
        "sha256": sha256(registry.read_bytes()).hexdigest(),
        "retrieved_at_utc": "2026-07-01T00:53:58.275653+00:00",
        "rows": 4,
        "metadata_file": "airkorea_station_registry_current.metadata.json",
    }
    assert sidecar["historical_stations"] == {
        "file": "historical.csv",
        "sha256": sha256(historical.read_bytes()).hexdigest(),
    }
    assert sidecar["table"]["rows"] == len(attributes) == 6
    year_2021 = sidecar["years"]["2021"]
    assert year_2021["monitor_years"] == 5
    assert year_2021["located"] == 3
    assert year_2021["by_method"] == {
        "name_address_prefix": 3,
        "name_only_with_address_change": 1,
        "site_installed_after_year": 1,
    }
    assert year_2021["by_confidence"] == {"high": 3, "unresolved": 2}
    assert year_2021["by_admin_region"] == {
        "KR-26": {"monitor_years": 1, "located": 0},
        "KR-27": {"monitor_years": 1, "located": 0},
        "KR-29": {"monitor_years": 1, "located": 1},
        "KR-31": {"monitor_years": 1, "located": 1},
        "KR-46": {"monitor_years": 1, "located": 1},
    }
    assert sidecar["years"]["2005"]["by_method"] == {"annual_report_station_code": 1}
    assert sidecar["years"]["2005"]["by_confidence"] == {"authoritative": 1}
    assert "/" not in str(sidecar["producer"].get("source") or "")


def test_attributes_sidecar_recomputes_registry_record_without_metadata(tmp_path: Path) -> None:
    registry = _registry(tmp_path, metadata=False)
    _build(tmp_path, registry)
    sidecar = json.loads((tmp_path / "out" / "attributes.json").read_text(encoding="utf-8"))
    assert sidecar["registry"]["sha256"] == sha256(registry.read_bytes()).hexdigest()
    assert sidecar["registry"]["retrieved_at_utc"] == RETRIEVED
    assert sidecar["registry"]["rows"] == 4
    assert sidecar["registry"]["metadata_file"] is None
    assert sidecar["historical_stations"] is None


def test_registry_whose_sha256_differs_from_its_metadata_is_refused(tmp_path: Path) -> None:
    registry = _registry(tmp_path, metadata=True)
    registry.write_text(registry.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="sha256"):
        _build(tmp_path, registry)


def test_registry_whose_row_count_differs_from_its_metadata_is_refused(tmp_path: Path) -> None:
    registry = _registry(tmp_path, metadata=True)
    metadata_path = registry.with_suffix(".metadata.json")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["rows"] = len(REGISTRY) + 1
    metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
    with pytest.raises(ValueError, match="rows"):
        _build(tmp_path, registry)
