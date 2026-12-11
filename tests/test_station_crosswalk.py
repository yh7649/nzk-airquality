from __future__ import annotations

import pandas as pd
import pytest

from nzk_airquality.scrape import stations
from nzk_airquality.station_crosswalk import (
    address_tokens,
    admin_region_code,
    build_station_crosswalk,
    is_building_level,
    station_type_from_labels,
)

RETRIEVED = "2026-07-01T00:53:58.264929+00:00"


def _identity(
    station_id: str,
    station_name: str,
    address: str,
    *,
    year: int = 2021,
    network_type: object = "도시대기",
    region: object = pd.NA,
) -> dict[str, object]:
    return {
        "station_id": station_id,
        "reporting_year": year,
        "station_name": station_name,
        "address": address,
        "region": region,
        "network_type": network_type,
    }


def _station(
    station_name: str,
    address: str,
    latitude: float,
    longitude: float = 127.0,
    *,
    installation_year: float = 2000,
    network_name: str = "도시대기",
) -> dict[str, object]:
    return {
        "station_name": station_name,
        "address": address,
        "latitude": latitude,
        "longitude": longitude,
        "installation_year": installation_year,
        "network_name": network_name,
        "registry_retrieved_at_utc": RETRIEVED,
    }


def _crosswalk(
    identities: list[dict[str, object]], registry: list[dict[str, object]]
) -> pd.DataFrame:
    return build_station_crosswalk(pd.DataFrame(identities), pd.DataFrame(registry)).set_index(
        "station_id"
    )


def test_unmatched_station_does_not_drop_registry_coordinate_columns():
    hourly = pd.DataFrame(
        {
            "station_id": ["historic-only"],
            "datetime": pd.to_datetime(["2010-01-01 01:00"]),
            "station_name": ["없는측정소"],
            "address": ["과거주소"],
        }
    )
    registry = pd.DataFrame(
        {
            "station_name": ["현재측정소"],
            "address": ["현재주소"],
            "latitude": [37.0],
            "longitude": [127.0],
        }
    )

    crosswalk = build_station_crosswalk(hourly, registry)

    assert crosswalk.loc[0, "coordinate_match_method"] == "unmatched"
    assert crosswalk.loc[0, "coordinate_match_confidence"] == "unresolved"
    assert crosswalk.loc[0, "coordinate_source"] == "none"


class JsonResponse:
    status_code = 200

    def json(self) -> dict[str, object]:
        return {
            "response": {
                "header": {"resultCode": "00", "resultMsg": "NORMAL SERVICE"},
                "body": {
                    "totalCount": 1,
                    "items": [
                        {
                            "stationName": "중구",
                            "addr": "서울 중구 덕수궁길 15",
                            "year": "1995",
                            "mangName": "도시대기",
                            "item": "SO2,CO,O3,NO2,PM10,PM25",
                            "dmX": "37.564",
                            "dmY": "126.975",
                        }
                    ],
                },
            }
        }


class JsonSession:
    def get(self, endpoint: str, params: dict[str, object], timeout: int) -> JsonResponse:
        assert "serviceKey" in params
        return JsonResponse()


def test_fetch_registry_maps_documented_wgs84_fields() -> None:
    result = stations.fetch_registry("secret", session=JsonSession())  # type: ignore[arg-type]
    assert result.loc[0, "latitude"] == pytest.approx(37.564)
    assert result.loc[0, "longitude"] == pytest.approx(126.975)
    assert result.loc[0, "station_name"] == "중구"


def _hourly() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "station_id": ["111121", "111122"],
            "datetime": pd.to_datetime(["2022-01-01 01:00", "2005-01-01 01:00"]),
            "station_name": ["중구", "이동측정소"],
            "address": ["서울 중구 덕수궁길 15", "서울 종로구 옛주소 1"],
            "pollutant": ["PM10", "PM10"],
            "value_raw": [30.0, 40.0],
        }
    )


def _registry() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "station_name": ["중구", "이동측정소"],
            "address": ["서울 중구 덕수궁길 15", "서울 종로구 새주소 2"],
            "latitude": [37.564, 37.58],
            "longitude": [126.975, 127.0],
        }
    )


def test_crosswalk_matches_exact_address_but_rejects_relocation_guess() -> None:
    result = build_station_crosswalk(_hourly(), _registry()).set_index("station_id")
    assert result.at["111121", "coordinate_match_confidence"] == "high"
    assert result.at["111121", "latitude"] == pytest.approx(37.564)
    assert result.at["111122", "coordinate_match_method"] == "name_only_with_address_change"
    assert pd.isna(result.at["111122", "latitude"])


def test_annual_report_override_has_priority() -> None:
    historical = pd.DataFrame(
        {"station_id": ["111122"], "year": [2005], "latitude": [37.57], "longitude": [126.99]}
    )
    crosswalk = build_station_crosswalk(_hourly(), _registry(), historical)
    moved = crosswalk.set_index("station_id").loc["111122"]
    assert moved["coordinate_match_method"] == "annual_report_station_code"
    assert moved["coordinate_match_confidence"] == "authoritative"
    assert moved["coordinate_source"] == "annual_report"
    assert moved["coordinate_vintage"] == "2005"
    assert moved["latitude"] == pytest.approx(37.57)
    assert len(crosswalk) == 2


# Real pairs: the archive's spelling of the province, then the 2026-07-01 registry's.
PROVINCE_PAIRS = [
    (
        "영해면",
        "경상북도 영덕군 영해면 예주3길 7",
        "경북 영덕군 영해면 예주3길 7 영해면행정복지센터 옥상",
    ),
    (
        "부흥동",
        "전남 목포시 삼향천로 28(옥암동)",
        "전남광주통합특별시 목포시 삼향천로 28(옥암동) 부흥동주민센터",
    ),
    (
        "노대동",
        "광주광역시 남구 덕남길 7",
        "전남광주통합특별시 남구 덕남길 7 문화관 근처 (노대동)",
    ),
    (
        "사정동",
        "전라북도 군산시 번영로 329",
        "전북특별자치도 군산시 번영로 329 개정작은도서관 옥상 (사정동)",
    ),
    (
        "탄천면",
        "충청남도 공주시 탄천면 안터새말길 34",
        "충남 공주시 탄천면 안터새말길 34 안영1리 경로당 옥상",
    ),
]


@pytest.mark.parametrize(("name", "archive", "registry"), PROVINCE_PAIRS)
def test_province_long_short_and_renamed_forms_match(
    name: str, archive: str, registry: str
) -> None:
    result = _crosswalk([_identity("1", name, archive)], [_station(name, registry, 35.5)])
    row = result.loc["1"]
    assert row["coordinate_match_method"] == "name_address_prefix"
    assert row["coordinate_match_confidence"] == "high"
    assert row["latitude"] == pytest.approx(35.5)
    assert row["coordinate_source"] == "registry"
    assert row["coordinate_vintage"] == "2026-07-01"
    assert row["current_registry_address"] == registry


def test_province_keys_cover_long_short_and_renamed_spellings() -> None:
    assert address_tokens("서울특별시 강남구 학동로 426")[0] == "서울"
    assert address_tokens("경기도 수원시")[0] == address_tokens("경기 수원시")[0]
    assert address_tokens("강원특별자치도 춘천시")[0] == address_tokens("강원도 춘천시")[0]
    assert address_tokens("전남광주통합특별시 남구")[0] == address_tokens("광주 남구")[0]
    assert address_tokens("전남광주통합특별시 목포시")[0] == address_tokens("전라남도 목포시")[0]
    # Parenthesized and bracketed notes go, but '-' stays inside a lot number.
    assert address_tokens("경기 안산시 산 2169-1 (원곡동) [옥상]") == (
        "경기",
        "안산시",
        "산",
        "2169-1",
    )


def test_incheon_2026_district_rename_matches() -> None:
    registry = [
        _station(
            "신흥",
            "인천 제물포구 서해대로 471(신흥동 2가) 인천보건환경연구원 옥상",
            37.46,
        ),
        _station("검단", "인천 검단구 검단로502번길 15(마전동) 검단출장소 옥상", 37.59),
        _station("송도", "인천 제물포구 갯벌로 12", 37.38),
        _station("청라", "인천 제물포구 크리스탈로 131", 37.53),
        _station("송림", "인천 제물포구 금곡로 67(송림동) 동구의회 옥상", 37.47),
        _station("연희", "인천 서해구 심곡로 98(심곡동) 인천광역시 인재개발원 옥상", 37.55),
    ]
    result = _crosswalk(
        [
            _identity("823611", "신흥", "인천 중구 서해대로 471(신흥동 2가)"),
            _identity("823652", "검단", "인천 서구 검단로502번길 15(마전동)"),
            # 연수구 was not renamed, and 서구 did not become 제물포구.
            _identity("823706", "송도", "인천 연수구 갯벌로 12"),
            _identity("823705", "청라", "인천 서구 크리스탈로 131"),
            # The district was renamed this way, but the street does not match (2001).
            _identity("823621", "송림", "인천 동구 송림동", year=2001),
            _identity("823651", "연희", "인천 서구 심곡동", year=2001),
        ],
        registry,
    )
    for station_id, latitude in (("823611", 37.46), ("823652", 37.59)):
        assert result.at[station_id, "coordinate_match_method"] == "name_address_district_renamed"
        assert result.at[station_id, "coordinate_match_confidence"] == "high"
        assert result.at[station_id, "latitude"] == pytest.approx(latitude)
    for station_id in ("823706", "823705", "823621", "823651"):
        assert result.at[station_id, "coordinate_match_method"] == "name_only_with_address_change"
        assert pd.isna(result.at[station_id, "latitude"])


def test_same_name_other_city_stays_unresolved() -> None:
    # The registry writes Ulsan's station as 부곡동(울산), which normalizes to 부곡동.
    result = _crosswalk(
        [_identity("221251", "부곡동", "부산 금정구 부곡로156번길 7")],
        [_station("부곡동(울산)", "울산 남구 처용로 260-37 대경기계기술", 35.497)],
    )
    row = result.loc["221251"]
    assert row["coordinate_match_method"] == "name_only_with_address_change"
    assert row["coordinate_match_confidence"] == "unresolved"
    assert pd.isna(row["latitude"]) and pd.isna(row["longitude"])
    assert row["current_registry_address"] == "울산 남구 처용로 260-37 대경기계기술"
    assert not row["matched_by_address"]
    assert row["coordinate_source"] == "none"


def test_relocated_address_stays_unresolved() -> None:
    result = _crosswalk(
        [_identity("131115", "천천동", "경기 수원시 장안구 서부로 2066")],
        [_station("천천동", "경기도 수원시 장안구 일월천로 77 (천천동) 일월도서관  옥상", 37.28)],
    )
    assert result.at["131115", "coordinate_match_method"] == "name_only_with_address_change"
    assert pd.isna(result.at["131115", "latitude"])


def test_name_address_prefix_needs_three_shared_tokens() -> None:
    result = _crosswalk(
        [
            _identity("131451", "관인면", "경기 포천시"),
            _identity("131452", "관인면2", "경기 포천시 관인면"),
        ],
        [
            _station("관인면", "경기 포천시 관인면 사정리 140", 38.12),
            _station("관인면2", "경기 포천시 관인면 사정리 141", 38.13),
        ],
    )
    # Province and city alone are not a site.
    assert result.at["131451", "coordinate_match_method"] == "name_only_with_address_change"
    assert pd.isna(result.at["131451", "latitude"])
    assert result.at["131452", "coordinate_match_method"] == "name_address_prefix"
    assert result.at["131452", "latitude"] == pytest.approx(38.13)


def test_token_prefix_rejects_number_prefix() -> None:
    result = _crosswalk(
        [
            _identity("1", "중구", "서울 중구 덕수궁길1"),
            _identity("2", "중구2", "서울 중구 덕수궁길 1"),
        ],
        [
            _station("중구", "서울 중구 덕수궁길15", 37.56),
            _station("중구2", "서울 중구 덕수궁길 15 시청서소문별관 3동", 37.57),
        ],
    )
    for station_id in ("1", "2"):
        assert result.at[station_id, "coordinate_match_method"] == "name_only_with_address_change"
        assert pd.isna(result.at[station_id, "latitude"])


def test_village_level_address_is_medium() -> None:
    result = _crosswalk(
        [
            _identity("131451", "관인면", "경기 포천시 관인면", network_type="교외대기"),
            _identity("238126", "신정동", "울산 남구 신정2동(문수로)"),
        ],
        [
            _station("관인면", "경기 포천시 관인면 사정리 140", 38.12),
            _station("신정동", "울산 남구 신정2동(문수로) 1674(436 학성고등학교)", 35.53),
        ],
    )
    for station_id in ("131451", "238126"):
        assert result.at[station_id, "coordinate_match_method"] == "name_address_prefix"
        assert result.at[station_id, "coordinate_match_confidence"] == "medium"
        assert pd.notna(result.at[station_id, "latitude"])


def test_building_number_address_is_high() -> None:
    result = _crosswalk(
        [
            _identity("238127", "신정동", "울산 남구 봉월로 20번길 9"),
            _identity("823641", "부평", "인천 부평구 부평대로88번길19"),
        ],
        [
            _station("신정동", "울산 남구 봉월로 20번길 9 신정2동주민센터 옥상", 35.53),
            _station("부평", "인천광역시 부평구 부평대로88번길19 부평구청", 37.50),
        ],
    )
    for station_id in ("238127", "823641"):
        assert result.at[station_id, "coordinate_match_method"] == "name_address_prefix"
        assert result.at[station_id, "coordinate_match_confidence"] == "high"
    for tokens, building in [
        (("울산", "남구", "봉월로", "20번길", "9"), True),
        (("경남", "거제시", "아주동", "산164-1"), True),
        (("인천", "옹진군", "덕적면", "울도리", "85번지"), True),
        (("인천", "부평구", "부평대로88번길19"), True),
        # Building or lot numbers written straight onto a road, 동 or 지하 (2021 archives).
        (("대구", "남구", "성당로30길55", "성명초등학교별관3층옥상"), True),
        (("경북", "포항시", "남구", "대송면", "장동홍계길19"), True),
        (("대전", "서구", "월평동160-5"), True),
        (("인천", "부평구", "광장로", "지하15"), True),
        (("경기", "포천시", "관인면"), False),
        (("대구", "서구", "평리3동"), False),
        (("울산", "남구", "신정2동"), False),
        (("충남", "서산시", "대산읍", "독곶리", "송현1리"), False),
        (("세종", "조치원읍", "군청6길"), False),
        (("경기", "고양시", "중앙로", "136번길"), False),
        (("서울", "123", "중구"), False),
    ]:
        assert is_building_level(tokens) is building, tokens
    compact = _crosswalk(
        [_identity("525173", "월평동", "대전 서구 월평동160-5")],
        [_station("월평동", "대전 서구 월평동160-5 도로변(월평자동차종합시장앞)", 36.35)],
    )
    assert compact.at["525173", "coordinate_match_method"] == "name_address_prefix"
    assert compact.at["525173", "coordinate_match_confidence"] == "high"


def test_installation_year_after_data_year_is_unresolved() -> None:
    address = "대구 북구 태전동 1076-5 (태암초등학교)(칠곡중앙대로 52길 56)"
    registry = [
        _station(
            "태전동",
            f"{address} 태암초등학교 남관 4층 옥상",
            35.92,
            installation_year=2023,
        )
    ]
    result = build_station_crosswalk(
        pd.DataFrame(
            [_identity("422155", "태전동", address, year=year) for year in (2021, 2023, 2024)]
        ),
        pd.DataFrame(registry),
    ).set_index("year")
    early = result.loc[2021]
    assert early["coordinate_match_method"] == "site_installed_after_year"
    assert early["coordinate_match_confidence"] == "unresolved"
    assert pd.isna(early["latitude"]) and pd.isna(early["longitude"])
    assert early["coordinate_source"] == "none"
    assert early["matched_by_address"]
    for year in (2023, 2024):
        assert result.at[year, "coordinate_match_method"] == "name_address_prefix"
        assert result.at[year, "latitude"] == pytest.approx(35.92)


def test_installed_after_year_row_takes_no_station_type_from_the_registry() -> None:
    # Before 2014 the archive has no 망 label. The registry's label describes the site
    # installed later, so it is not used for the earlier year.
    result = _crosswalk(
        [_identity("422155", "태전동", "대구 북구 태전동 1076-5", year=2005, network_type=pd.NA)],
        [
            _station(
                "태전동", "대구 북구 태전동 1076-5 태암초등학교", 35.92, installation_year=2023
            )
        ],
    )
    row = result.loc["422155"]
    assert row["coordinate_match_method"] == "site_installed_after_year"
    assert (row["station_type"], row["station_area"], row["station_type_source"]) == (
        "unknown",
        "unknown",
        "none",
    )


def test_multiple_identities_within_year_unresolved_even_if_each_resolves() -> None:
    registry = [
        _station("동홍동", "제주 서귀포시 동홍동 453-1", 33.25),
        _station("서귀동", "제주특별자치도 서귀포시 태평로439번길 17", 33.24),
        _station("저구리", "경남 거제시 남부면 저구리 산 116번지", 34.71),
    ]
    result = _crosswalk(
        [
            # Both addresses resolve, to different registry rows.
            _identity("339121", "동홍동", "제주 서귀포시 동홍동 453-1", year=2025),
            _identity("339121", "서귀동", "제주 서귀포시 태평로439번길 17", year=2025),
            # One address resolves and the other does not.
            _identity("999", "동홍동", "제주 서귀포시 동홍동 453-1", year=2010),
            _identity("999", "동홍동", "제주 서귀포시 옛길 1", year=2010),
            # One identity under two network types and two province spellings.
            _identity(
                "238191",
                "저구리",
                "경남 거제시 남부면 저구리",
                year=2025,
                network_type="교외대기",
            ),
            _identity(
                "238191",
                "저구리",
                "경상남도 거제시 남부면 저구리",
                year=2025,
                network_type="국가배경농도",
            ),
        ],
        registry,
    )
    for station_id in ("339121", "999"):
        row = result.loc[station_id]
        assert row["coordinate_match_method"] == "multiple_identities_within_year"
        assert row["coordinate_match_confidence"] == "unresolved"
        assert row["coordinate_candidate_count"] == 2
        assert pd.isna(row["latitude"]) and pd.isna(row["current_registry_address"])
    assert result.at["238191", "latitude"] == pytest.approx(34.71)


def test_renaming_at_one_address_within_year_is_a_second_identity() -> None:
    # 541111 was 신흥동 in January 2025 and 조치원읍 in December, at one address.
    address = "세종 조치원읍 군청로 87-16(신흥동)"
    registry = [_station("조치원읍", f"{address} 세종특별자치시 조치원청사 옥상", 36.59)]
    result = build_station_crosswalk(
        pd.DataFrame(
            [
                _identity("541111", "신흥동", address, year=2025),
                _identity("541111", "조치원읍", address, year=2025),
                _identity("541111", "조치원읍", address, year=2026),
            ]
        ),
        pd.DataFrame(registry),
    ).set_index("year")
    renamed = result.loc[2025]
    assert renamed["coordinate_match_method"] == "multiple_identities_within_year"
    assert renamed["coordinate_candidate_count"] == 2
    assert pd.isna(renamed["latitude"])
    assert renamed["historical_station_name"] == "신흥동 | 조치원읍"
    assert result.at[2026, "coordinate_match_method"] == "name_address_prefix"
    assert result.at[2026, "latitude"] == pytest.approx(36.59)


def test_station_type_mapping_including_dual_listed_background_station_and_empty_string_is_na():
    assert station_type_from_labels(["도시대기"]) == ("background", "urban")
    assert station_type_from_labels(["도로변대기"]) == ("traffic", "urban")
    assert station_type_from_labels(["교외대기"]) == ("background", "suburban")
    assert station_type_from_labels(["국가배경농도"]) == ("background", "rural")
    assert station_type_from_labels(["국가배경농도(도서)"]) == ("background", "rural")
    assert station_type_from_labels(["항만"]) == ("industrial", "unknown")
    assert station_type_from_labels(["교외대기", "국가배경농도"]) == ("background", "rural")
    assert station_type_from_labels(["도시대기", "도로변대기"]) == ("unknown", "unknown")
    assert station_type_from_labels(["대기오염집중측정소"]) == ("unknown", "unknown")

    registry = [
        _station("파도리", "충남 태안군 소원면 파도길 51-19", 36.74, network_name="교외대기"),
        _station("항구", "부산 중구 충장대로 1", 35.1, network_name="항만"),
        _station("관인면", "경기 포천시 관인면 사정리 140", 38.12, network_name="교외대기"),
        _station(
            "섬", "인천 옹진군 덕적면 진리 산 35-4번지", 37.23, network_name="국가배경농도(도서)"
        ),
        _station("부곡동(울산)", "울산 남구 처용로 260-37", 35.5, network_name="도시대기"),
    ]
    result = _crosswalk(
        [
            _identity("534461", "파도리", "충남 태안군 소원면 파도길", network_type="교외대기"),
            _identity(
                "534461", "파도리", "충남 태안군 소원면 파도길", network_type="국가배경농도"
            ),
            _identity("1", "항구", "부산 중구 충장대로 1", network_type="항만"),
            # Archives before 2014 have no 망 column: the canonical value is NA or ''.
            _identity("131451", "관인면", "경기 포천시 관인면", year=2005, network_type=""),
            _identity("831491", "섬", "인천 옹진군 덕적면 진리", year=2005, network_type=pd.NA),
            _identity(
                "221251", "부곡동", "부산 금정구 부곡로156번길 7", year=2005, network_type=""
            ),
        ],
        registry,
    )
    dual = result.loc["534461"]
    assert dual["historical_network_type"] == "교외대기 | 국가배경농도"
    assert (dual["station_type"], dual["station_area"], dual["station_type_source"]) == (
        "background",
        "rural",
        "archive",
    )
    port = result.loc["1"]
    assert (port["station_type"], port["station_area"]) == ("industrial", "unknown")
    for station_id, expected in (
        ("131451", ("background", "suburban")),
        ("831491", ("background", "rural")),
    ):
        row = result.loc[station_id]
        assert pd.isna(row["historical_network_type"])
        assert (row["station_type"], row["station_area"]) == expected
        assert row["station_type_source"] == "registry_current"
    # A name-only candidate never supplies a site type.
    unlocated = result.loc["221251"]
    assert (
        unlocated["station_type"],
        unlocated["station_area"],
        unlocated["station_type_source"],
    ) == (
        "unknown",
        "unknown",
        "none",
    )
    assert pd.isna(result.at["131451", "historical_network_type"])


def test_admin_region_iso_codes_keep_gwangju_and_jeonnam_separate() -> None:
    cases = {
        "광주광역시 남구 덕남길 7": "KR-29",
        "광주 북구 우치로 1": "KR-29",
        "전남 목포시 삼향천로 28": "KR-46",
        "전라남도 신안군 안좌면 중부로 860": "KR-46",
        "전남광주통합특별시 남구 덕남길 7": "KR-29",
        "전남광주통합특별시 목포시 삼향천로 28": "KR-46",
        "서울특별시 강남구 학동로 426": "KR-11",
        "부산광역시 동구 충장대로 314": "KR-26",
        "대구 북구": "KR-27",
        "인천 중구 서해대로 471": "KR-28",
        "대전광역시 서구": "KR-30",
        "울산 남구": "KR-31",
        "세종특별자치시 조치원읍": "KR-50",
        "경기도 수원시": "KR-41",
        "강원특별자치도 춘천시": "KR-42",
        "강원도 춘천시": "KR-42",
        "충청북도 청주시": "KR-43",
        "충남 서산시": "KR-44",
        "전북특별자치도 군산시": "KR-45",
        "전라북도 군산시": "KR-45",
        "경상북도 구미시": "KR-47",
        "경남 창원시": "KR-48",
        "제주특별자치도 서귀포시": "KR-49",
    }
    for address, code in cases.items():
        assert admin_region_code(address) == code, address
    # The address's first token decides, and the region is the fallback.
    assert admin_region_code("주소 A", "서울") == "KR-11"
    assert admin_region_code(pd.NA, "경기 안산시") == "KR-41"
    assert admin_region_code("주소 A", pd.NA) is None
    # 군위군 moved from 경북 to 대구 on 2023-07-01, but the 2020-2022 archives already
    # write 대구 (a 2023 address snapshot).
    gunwi = "대구광역시 군위군 군위읍 군청로 158"
    assert admin_region_code(gunwi) == "KR-27"
    assert admin_region_code(gunwi, year=2022) == "KR-47"
    assert admin_region_code(gunwi, year=2023) == "KR-27"
    assert admin_region_code(pd.NA, "대구 군위군", year=2020) == "KR-47"
    assert admin_region_code("경북 군위군 군위읍", year=2020) == "KR-47"
    assert admin_region_code("대구 북구 태전동", year=2020) == "KR-27"

    result = _crosswalk(
        [
            _identity("324124", "노대동", "광주광역시 남구 덕남길 7"),
            _identity("336112", "부흥동", "전남 목포시 삼향천로 28(옥암동)"),
            _identity("9", "어딘가", "주소 A", region="서울"),
            _identity("437561", "군위읍", gunwi, region="대구 군위군"),
            _identity("422212", "군위읍", gunwi, year=2024, region="대구 군위군"),
        ],
        [_station("노대동", "전남광주통합특별시 남구 덕남길 7", 35.1)],
    )
    assert result.at["324124", "admin_region"] == "KR-29"
    assert result.at["336112", "admin_region"] == "KR-46"
    assert result.at["9", "admin_region"] == "KR-11"
    assert result.at["437561", "admin_region"] == "KR-47"
    assert result.at["422212", "admin_region"] == "KR-27"
