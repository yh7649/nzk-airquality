"""Locate each AirKorea station-year by matching its archive identity to the station registry.

The hourly archives carry a station code, name and address but no coordinates. The
current registry (data.go.kr 15073877) carries coordinates but no station code. A
station-year is matched on whole address tokens, after each province is written one
way, and nothing is guessed. The first rule that gives exactly one coordinate wins:

1. ``address_exact``: the token lists are equal.
2. ``name_address_prefix``: the same station name, and one token list is a whole-token
   prefix of the other with at least 3 shared tokens.
3. ``name_address_district_renamed``: the same station name and province, an Incheon
   district renamed on 2026-07-01, and the rest of the address a whole-token prefix.

Anything else stays unresolved, with no coordinates: a same-name candidate at another
address (``name_only_with_address_change``), no candidate (``unmatched``), a registry
site installed after the data year (``site_installed_after_year``), or a station-year
listed under more than one identity (``multiple_identities_within_year``). An identity
is a station name with an address, so a renaming at an unchanged address counts too.

Confidence is ``high`` for an exact match, and for rules 2 and 3 when the shorter address
names a building (a lot or building number). Otherwise it is ``medium`` (a village- or
road-level address). Annual-report coordinates, when supplied, are ``authoritative``.

Each station-year also gets its station type from the archive's 망 labels and the ISO
3166-2:KR code of its province in the data year (``admin_region``).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
import re
import unicodedata

import pandas as pd

# Every spelling of a province, mapped to one key used only for matching addresses.
# Archive years and the registry write a province in long form (서울특별시), short form
# (서울) or a renamed form:
# - 강원도 became 강원특별자치도 in June 2023.
# - 전라북도 became 전북특별자치도 in January 2024.
# - The registry retrieved on 2026-07-01 writes every Gwangju and Jeonnam station
#   under 전남광주통합특별시.
# Gwangju, Jeonnam and 전남광주통합특별시 share the key 광주전남. That is safe because
# Gwangju's 구 names and Jeonnam's 시/군 names do not overlap, so the district token that
# follows still tells them apart.
_PROVINCE_SPELLINGS: dict[str, tuple[str, ...]] = {
    "서울": ("서울특별시", "서울시", "서울"),
    "부산": ("부산광역시", "부산시", "부산"),
    "대구": ("대구광역시", "대구시", "대구"),
    "인천": ("인천광역시", "인천시", "인천"),
    "광주전남": ("광주광역시", "광주시", "광주", "전라남도", "전남", "전남광주통합특별시"),
    "대전": ("대전광역시", "대전시", "대전"),
    "울산": ("울산광역시", "울산시", "울산"),
    "세종": ("세종특별자치시", "세종시", "세종"),
    "경기": ("경기도", "경기"),
    "강원": ("강원도", "강원", "강원특별자치도"),
    "충북": ("충청북도", "충북"),
    "충남": ("충청남도", "충남"),
    "전북": ("전라북도", "전북", "전북특별자치도"),
    "경북": ("경상북도", "경북"),
    "경남": ("경상남도", "경남"),
    "제주": ("제주특별자치도", "제주도", "제주"),
}
PROVINCE_MATCH_KEY: dict[str, str] = {
    spelling: key for key, spellings in _PROVINCE_SPELLINGS.items() for spelling in spellings
}

# Incheon reorganized its districts on 2026-07-01. Archives keep the old district, and the
# registry writes the new one. Keyed by (province match key, archive district).
DISTRICT_RENAMES: dict[tuple[str, str], frozenset[str]] = {
    ("인천", "중구"): frozenset({"제물포구", "영종구"}),
    ("인천", "동구"): frozenset({"제물포구"}),
    ("인천", "서구"): frozenset({"서해구", "검단구"}),
}

# ISO 3166-2:KR code of the province an archive address names. Unlike the match key,
# Gwangju (KR-29) and Jeonnam (KR-46) stay separate here.
_ISO_PROVINCE_SPELLINGS: dict[str, tuple[str, ...]] = {
    "KR-11": ("서울특별시", "서울시", "서울"),
    "KR-26": ("부산광역시", "부산시", "부산"),
    "KR-27": ("대구광역시", "대구시", "대구"),
    "KR-28": ("인천광역시", "인천시", "인천"),
    "KR-29": ("광주광역시", "광주시", "광주"),
    "KR-30": ("대전광역시", "대전시", "대전"),
    "KR-31": ("울산광역시", "울산시", "울산"),
    "KR-50": ("세종특별자치시", "세종시", "세종"),
    "KR-41": ("경기도", "경기"),
    "KR-42": ("강원도", "강원", "강원특별자치도"),
    "KR-43": ("충청북도", "충북"),
    "KR-44": ("충청남도", "충남"),
    "KR-45": ("전라북도", "전북", "전북특별자치도"),
    "KR-46": ("전라남도", "전남"),
    "KR-47": ("경상북도", "경북"),
    "KR-48": ("경상남도", "경남"),
    "KR-49": ("제주특별자치도", "제주도", "제주"),
}
ADMIN_REGION_ISO: dict[str, str] = {
    spelling: code for code, spellings in _ISO_PROVINCE_SPELLINGS.items() for spelling in spellings
}
# 전남광주통합특별시 covers both provinces. Its Gwangju districts are these five 구.
_MERGED_GWANGJU_JEONNAM = "전남광주통합특별시"
_GWANGJU_DISTRICTS = frozenset({"동구", "서구", "남구", "북구", "광산구"})

# Districts that moved to another province, keyed by (the code the address gives today,
# district token): (first data year in that province, code before it). The 2014-2022
# archives carry an address snapshot from December 2023 or later, so they write the new
# province for years before the move.
# - 군위군 moved from 경북 (KR-47) to 대구 (KR-27) on 2023-07-01. Its station 437561
#   reads '대구광역시 군위군' in the 2020-2022 archives. 2023 is counted with 대구, which
#   held it for the larger half of the year.
PROVINCE_TRANSFERS: dict[tuple[str, str], tuple[int, str]] = {
    ("KR-27", "군위군"): (2023, "KR-47"),
}

# Station type and area from the archive's 망 (network) labels for the year. Any other
# label, or any other combination of labels, is unknown.
STATION_TYPE_BY_NETWORK: dict[frozenset[str], tuple[str, str]] = {
    frozenset({"도시대기"}): ("background", "urban"),
    frozenset({"도로변대기"}): ("traffic", "urban"),
    frozenset({"교외대기"}): ("background", "suburban"),
    frozenset({"국가배경농도"}): ("background", "rural"),
    frozenset({"항만"}): ("industrial", "unknown"),
    # 238191 저구리, 534461 파도리, 831481 석모리 and 831491 덕적도 are listed twice per
    # hour, under both labels, in the 2023-2026 archives.
    frozenset({"국가배경농도", "교외대기"}): ("background", "rural"),
}

# A building-level address token: a lot or building number on its own (2169-1, 산164-1,
# 85번지), or written straight onto the word before it, a road, 동 or 지하 (underground):
# 검단로502번길15, 성당로30길55, 월평동160-5, 지하15. A token that ends in a Hangul
# syllable other than 번지 (평리3동, 송현1리, 군청6길, 136번길) is a village or a road.
BUILDING_LEVEL_TOKEN = re.compile(r"^(산)?\d+(-\d+)?(번지)?$|[가-힣]\d+(-\d+)?$")

# Rules that locate a station-year from the registry by its address.
ADDRESS_MATCH_METHODS = frozenset(
    {"address_exact", "name_address_prefix", "name_address_district_renamed"}
)
MIN_PREFIX_TOKENS = 3

# Columns each match writes. matched_by_address is true when rule 1, 2 or 3 found the
# registry row, even if the coordinates were then withheld (site_installed_after_year).
# Only those rows get registry fields joined in attributes.py.
_MATCH_COLUMNS = [
    "latitude",
    "longitude",
    "coordinate_match_method",
    "coordinate_match_confidence",
    "coordinate_candidate_count",
    "current_registry_address",
    "matched_by_address",
]
# Fields of the matched registry row, used inside this module only.
_REGISTRY_FIELDS = {
    "installation_year": "_installation_year",
    "network_name": "_network_name",
    "registry_retrieved_at_utc": "_registry_retrieved_at",
}


def normalize_korean_text(value: object) -> str:
    """Normalize provider text for deterministic matching, without fuzzy guesses."""
    if value is None or pd.isna(value):
        return ""
    text = unicodedata.normalize("NFKC", str(value)).lower().strip()
    text = re.sub(r"\([^)]*\)|\[[^]]*\]", "", text)
    return re.sub(r"[^0-9a-z가-힣]", "", text)


def _raw_tokens(value: object) -> list[str]:
    if value is None or pd.isna(value):
        return []
    text = unicodedata.normalize("NFKC", str(value)).lower().strip()
    # Parenthesized and bracketed notes are not part of the address. A group left open
    # runs to the end of the text.
    text = re.sub(r"\([^)]*\)|\[[^]]*\]", " ", text)
    text = re.sub(r"[(\[].*$", " ", text)
    # Punctuation goes, except '-', which joins lot numbers such as 2169-1.
    tokens = (re.sub(r"[^0-9a-z가-힣-]", "", token) for token in text.split())
    return [token for token in tokens if token.strip("-")]


def address_tokens(value: object) -> tuple[str, ...]:
    """Whole address tokens, with the province written as its match key."""
    tokens = _raw_tokens(value)
    if tokens:
        tokens[0] = PROVINCE_MATCH_KEY.get(tokens[0], tokens[0])
    return tuple(tokens)


def admin_region_code(
    address: object, region: object = None, *, year: object = None
) -> str | None:
    """ISO 3166-2:KR code from the address's first token, else from the region's.

    With ``year``, a district that moved province after that year (PROVINCE_TRANSFERS)
    gets the code of the province it was in.
    """
    for text in (address, region):
        tokens = _raw_tokens(text)
        if not tokens:
            continue
        if tokens[0] == _MERGED_GWANGJU_JEONNAM:
            if len(tokens) > 1:
                return "KR-29" if tokens[1] in _GWANGJU_DISTRICTS else "KR-46"
            continue
        code = ADMIN_REGION_ISO.get(tokens[0])
        if code is None:
            continue
        if len(tokens) > 1 and year is not None and not pd.isna(year):
            transfer = PROVINCE_TRANSFERS.get((code, tokens[1]))
            if transfer is not None and int(year) < transfer[0]:
                return transfer[1]
        return code
    return None


def station_type_from_labels(labels: Iterable[object]) -> tuple[str, str]:
    """(station_type, station_area) for a year's 망 labels, or unknown when the set is not mapped.

    Labels are compared without parenthesized notes, so the registry's
    '국가배경농도(도서)' maps like the archive's '국가배경농도'.
    """
    key = frozenset(label for label in map(normalize_korean_text, labels) if label)
    return STATION_TYPE_BY_NETWORK.get(key, ("unknown", "unknown"))


def _present_labels(values: Iterable[object]) -> list[str]:
    labels = set()
    for value in values:
        if value is None or pd.isna(value):
            continue
        text = str(value).strip()
        if text:
            labels.add(text)
    return sorted(labels)


def _joined(values: Iterable[object], separator: str) -> object:
    labels = _present_labels(values)
    return separator.join(labels) if labels else pd.NA


def historical_station_identities(hourly: pd.DataFrame) -> pd.DataFrame:
    """Extract station identity as reported in each annual finalized archive."""
    required = {"station_id", "station_name", "address"}
    missing = required.difference(hourly.columns)
    if missing:
        raise ValueError(f"Hourly AirKorea data lacks station identity columns: {sorted(missing)}")
    if "reporting_year" not in hourly and "datetime" not in hourly:
        raise ValueError("Hourly AirKorea data needs reporting_year or datetime")
    optional = [column for column in ("region", "network_type") if column in hourly]
    columns = ["station_id", "station_name", "address", *optional]
    if "reporting_year" in hourly:
        history = hourly[[*columns, "reporting_year"]].copy()
        history["year"] = pd.to_numeric(history.pop("reporting_year"), errors="coerce").astype(
            "Int64"
        )
    else:
        history = hourly[[*columns, "datetime"]].copy()
        history["year"] = history.pop("datetime").dt.year.astype("Int64")
    history = history.drop_duplicates().dropna(subset=["year"])
    history["station_name_key"] = history["station_name"].map(normalize_korean_text)
    # Tokens never contain spaces, so the joined key splits back into the same list.
    history["address_key"] = history["address"].map(lambda value: " ".join(address_tokens(value)))
    return history.reset_index(drop=True)


def _prepare_registry(registry: pd.DataFrame) -> pd.DataFrame:
    required = {"station_name", "address", "latitude", "longitude"}
    missing = required.difference(registry.columns)
    if missing:
        raise ValueError(f"Current station registry lacks columns: {sorted(missing)}")
    current = registry.copy()
    current["station_name_key"] = current["station_name"].map(normalize_korean_text)
    current["address_tokens"] = current["address"].map(address_tokens)
    current["latitude"] = pd.to_numeric(current["latitude"], errors="coerce")
    current["longitude"] = pd.to_numeric(current["longitude"], errors="coerce")
    if "installation_year" in current:
        current["installation_year"] = pd.to_numeric(current["installation_year"], errors="coerce")
    return current.dropna(subset=["latitude", "longitude"]).reset_index(drop=True)


def _one_coordinate(candidates: pd.DataFrame) -> tuple[float, float] | None:
    coordinates = candidates[["latitude", "longitude"]].drop_duplicates()
    if len(coordinates) != 1:
        return None
    return float(coordinates.iloc[0, 0]), float(coordinates.iloc[0, 1])


def _whole_token_prefix(left: Sequence[str], right: Sequence[str]) -> int:
    """Shared tokens when one list is a whole-token prefix of the other, or 0 otherwise."""
    size = min(len(left), len(right))
    return size if tuple(left[:size]) == tuple(right[:size]) else 0


def _district_renamed(archive: Sequence[str], registry: Sequence[str]) -> bool:
    if len(archive) < 3 or len(registry) < 3 or archive[0] != registry[0]:
        return False
    if registry[1] not in DISTRICT_RENAMES.get((archive[0], archive[1]), frozenset()):
        return False
    return _whole_token_prefix(archive[2:], registry[2:]) >= 1


def is_building_level(tokens: Sequence[str]) -> bool:
    """Whether an address token list has a building-level token after its first two."""
    return any(BUILDING_LEVEL_TOKEN.search(token) for token in tokens[2:])


def _prefix_confidence(archive: Sequence[str], registry: Sequence[str]) -> str:
    # The shorter address is what both agree on. A village or road alone is 'medium'.
    shorter = archive if len(archive) <= len(registry) else registry
    return "high" if is_building_level(shorter) else "medium"


def _rows(frame: pd.DataFrame, keep: Iterable[bool]) -> pd.DataFrame:
    # `.loc` with a boolean list keeps this a row selection even when `frame` is empty.
    # An empty object Series used as a selector is read as a column list.
    return frame.loc[list(keep)]


def _unresolved(method: str, candidate_count: int, candidate_address: object) -> dict[str, object]:
    record: dict[str, object] = {
        "latitude": pd.NA,
        "longitude": pd.NA,
        "coordinate_match_method": method,
        "coordinate_match_confidence": "unresolved",
        "coordinate_candidate_count": candidate_count,
        "current_registry_address": candidate_address,
        "matched_by_address": False,
    }
    record.update(dict.fromkeys(_REGISTRY_FIELDS.values(), pd.NA))
    return record


def _match_identity(row: pd.Series, registry: pd.DataFrame) -> dict[str, object]:
    tokens = tuple(str(row["address_key"]).split())
    name = row["station_name_key"]
    if name:
        same_name = _rows(registry, registry["station_name_key"].eq(name).to_list())
    else:
        same_name = registry.iloc[0:0]

    attempts: list[tuple[str, pd.DataFrame]] = []
    if tokens:
        exact = _rows(registry, (candidate == tokens for candidate in registry["address_tokens"]))
        attempts.append(("address_exact", exact))
    if tokens and name:
        prefix = _rows(
            same_name,
            (
                _whole_token_prefix(tokens, candidate) >= MIN_PREFIX_TOKENS
                for candidate in same_name["address_tokens"]
            ),
        )
        renamed = _rows(
            same_name,
            (_district_renamed(tokens, candidate) for candidate in same_name["address_tokens"]),
        )
        attempts.extend(
            [("name_address_prefix", prefix), ("name_address_district_renamed", renamed)]
        )

    for method, candidates in attempts:
        coordinate = _one_coordinate(candidates)
        if coordinate is None:
            continue
        selected = candidates.iloc[0]
        confidence = (
            "high"
            if method == "address_exact"
            else _prefix_confidence(tokens, selected["address_tokens"])
        )
        record: dict[str, object] = {
            "latitude": coordinate[0],
            "longitude": coordinate[1],
            "coordinate_match_method": method,
            "coordinate_match_confidence": confidence,
            "coordinate_candidate_count": len(candidates),
            "current_registry_address": selected["address"],
            "matched_by_address": True,
        }
        record.update(
            {internal: selected.get(field, pd.NA) for field, internal in _REGISTRY_FIELDS.items()}
        )
        return record

    if _one_coordinate(same_name) is not None:
        # A same-name station at another address may have moved, or may be another
        # city's station. Record the candidate's address, never its coordinates.
        return _unresolved(
            "name_only_with_address_change", len(same_name), same_name.iloc[0]["address"]
        )
    return _unresolved("unmatched", len(same_name), pd.NA)


def _match_identities(history: pd.DataFrame, registry: pd.DataFrame) -> pd.DataFrame:
    """Match each distinct identity once, then apply the installation-year rule per year."""
    keys = ["station_name_key", "address_key"]
    distinct = history[keys].drop_duplicates().reset_index(drop=True)
    matches = pd.DataFrame(
        [_match_identity(row, registry) for _, row in distinct.iterrows()], index=distinct.index
    )
    identities = history.merge(pd.concat([distinct, matches], axis=1), on=keys, how="left")

    # The 2014-2022 archives carry an address snapshot from 2023 or later, so a registry
    # site installed after the data year is the only dated evidence that the station has
    # moved since. Such a match keeps its registry row but loses its coordinates.
    installed = pd.to_numeric(identities["_installation_year"], errors="coerce")
    late = identities["matched_by_address"].astype(bool) & (
        installed > identities["year"].astype("float64")
    )
    identities.loc[late, ["latitude", "longitude"]] = pd.NA
    identities.loc[late, "coordinate_match_method"] = "site_installed_after_year"
    identities.loc[late, "coordinate_match_confidence"] = "unresolved"
    return identities


def _identity_rows(group: pd.DataFrame) -> pd.DataFrame:
    """Distinct (name, province-keyed address) identities of one station-year.

    A row with neither a name nor an address says nothing about the site and is ignored,
    as is a difference in network type or region alone.
    """
    informative = group[(group["station_name_key"] != "") | (group["address_key"] != "")]
    candidates = informative if len(informative) else group
    return candidates.drop_duplicates(["station_name_key", "address_key"])


def _station_type(group: pd.DataFrame, selected: pd.Series | None) -> dict[str, object]:
    labels = _present_labels(group["network_type"]) if "network_type" in group else []
    if labels:
        station_type, station_area = station_type_from_labels(labels)
        source = "archive"
    elif (
        selected is not None
        and selected["coordinate_match_method"] in ADDRESS_MATCH_METHODS
        and pd.notna(selected["_network_name"])
    ):
        # Archives before 2014 have no 망 column. The registry's label describes the station
        # at the matched address today, so it is used only for a located address match.
        station_type, station_area = station_type_from_labels([selected["_network_name"]])
        source = "registry_current"
    else:
        station_type, station_area, source = "unknown", "unknown", "none"
    return {
        "station_type": station_type,
        "station_area": station_area,
        "station_type_source": source,
    }


def _admin_region(group: pd.DataFrame) -> object:
    regions = group["region"] if "region" in group else pd.Series(pd.NA, index=group.index)
    year = group["year"].iloc[0]
    codes = {
        code
        for address, region in zip(group["address"], regions, strict=True)
        if (code := admin_region_code(address, region, year=year)) is not None
    }
    return codes.pop() if len(codes) == 1 else pd.NA


def _registry_date(value: object) -> object:
    if value is None or pd.isna(value):
        return pd.NA
    parsed = pd.to_datetime(value, errors="coerce", utc=True)
    return pd.NA if pd.isna(parsed) else parsed.strftime("%Y-%m-%d")


def _monitor_year(group: pd.DataFrame) -> dict[str, object]:
    first = group.iloc[0]
    record: dict[str, object] = {
        "station_id": first["station_id"],
        "year": first["year"],
        "historical_station_name": _joined(group["station_name"], " | "),
        "historical_address": _joined(group["address"], " | "),
    }
    if "region" in group:
        record["historical_region"] = _joined(group["region"], " | ")
    if "network_type" in group:
        record["historical_network_type"] = _joined(group["network_type"], " | ")

    identities = _identity_rows(group)
    selected: pd.Series | None = None
    if len(identities) > 1:
        # A move within the year: one point cannot stand for the annual mean, even when
        # each identity resolves on its own. A renaming at an unchanged address is left
        # unresolved too, although the site may not have moved (541111, 신흥동 then
        # 조치원읍 in 2025): any change of name or address counts as a second identity.
        match = _unresolved("multiple_identities_within_year", len(identities), pd.NA)
    else:
        selected = identities.iloc[0]
        match = selected.to_dict()
    record.update({column: match[column] for column in _MATCH_COLUMNS})
    located = pd.notna(record["latitude"]) and pd.notna(record["longitude"])
    record.update(
        {
            "coordinate_source": "registry" if located else "none",
            "coordinate_vintage": (
                _registry_date(match["_registry_retrieved_at"]) if located else pd.NA
            ),
            "admin_region": _admin_region(group),
        }
    )
    record.update(_station_type(group, selected))
    return record


def _apply_historical_reference(
    crosswalk: pd.DataFrame, historical_reference: pd.DataFrame
) -> pd.DataFrame:
    """Prefer code/year coordinates transcribed from annual-report appendices."""
    required = {"station_id", "year", "latitude", "longitude"}
    missing = required.difference(historical_reference.columns)
    if missing:
        raise ValueError(f"Historical station reference lacks columns: {sorted(missing)}")
    reference = historical_reference.copy()
    reference["station_id"] = reference["station_id"].astype("string").str.strip()
    reference["year"] = pd.to_numeric(reference["year"], errors="coerce").astype("Int64")
    if reference.duplicated(["station_id", "year"]).any():
        raise ValueError("Historical station reference has duplicate station_id/year rows")
    # A year's annual report gives that year's sites, unless the file names the report.
    report_year = (
        pd.to_numeric(reference["report_year"], errors="coerce").astype("Int64")
        if "report_year" in reference
        else reference["year"]
    )
    reference = pd.DataFrame(
        {
            "station_id": reference["station_id"],
            "year": reference["year"],
            "historical_latitude": pd.to_numeric(reference["latitude"], errors="coerce"),
            "historical_longitude": pd.to_numeric(reference["longitude"], errors="coerce"),
            "historical_report_year": report_year.astype("string"),
        }
    )
    result = crosswalk.merge(reference, on=["station_id", "year"], how="left", validate="m:1")
    has_historical = result["historical_latitude"].notna() & result["historical_longitude"].notna()
    result.loc[has_historical, "latitude"] = result.loc[has_historical, "historical_latitude"]
    result.loc[has_historical, "longitude"] = result.loc[has_historical, "historical_longitude"]
    result.loc[has_historical, "coordinate_match_method"] = "annual_report_station_code"
    result.loc[has_historical, "coordinate_match_confidence"] = "authoritative"
    result.loc[has_historical, "coordinate_source"] = "annual_report"
    result["coordinate_vintage"] = (
        result["historical_report_year"]
        .where(has_historical, result["coordinate_vintage"].astype("string"))
        .astype("string")
    )
    return result.drop(
        columns=["historical_latitude", "historical_longitude", "historical_report_year"]
    )


def build_station_crosswalk(
    hourly: pd.DataFrame,
    current_registry: pd.DataFrame,
    historical_reference: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Resolve coordinates by station-year while exposing every uncertain match."""
    history = historical_station_identities(hourly)
    if history.empty:
        raise ValueError("Hourly AirKorea data has no station-year identities")
    registry = _prepare_registry(current_registry)
    for field in _REGISTRY_FIELDS:
        if field not in registry:
            registry[field] = pd.NA
    identities = _match_identities(history, registry)
    crosswalk = pd.DataFrame(
        [_monitor_year(group) for _, group in identities.groupby(["station_id", "year"])]
    )
    for column in ("latitude", "longitude"):
        crosswalk[column] = pd.to_numeric(crosswalk[column], errors="coerce").astype("float64")
    crosswalk["year"] = crosswalk["year"].astype("Int64")
    crosswalk["coordinate_candidate_count"] = crosswalk["coordinate_candidate_count"].astype(
        "Int64"
    )
    crosswalk["matched_by_address"] = crosswalk["matched_by_address"].astype(bool)
    crosswalk["coordinate_vintage"] = crosswalk["coordinate_vintage"].astype("string")
    if historical_reference is not None:
        crosswalk = _apply_historical_reference(crosswalk, historical_reference)
    return crosswalk.sort_values(["year", "station_id"], kind="stable").reset_index(drop=True)
