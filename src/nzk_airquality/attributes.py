"""Station-year attributes for AirKorea observations: coordinates, station type and region.

The table is rebuilt on every run, from the station identities in the canonical parts
and the frozen registry snapshot (it takes seconds). Besides the table it writes a JSON
sidecar that records the registry snapshot's sha256 and retrieval time, any
annual-report coordinates used, and how many station-years each rule located.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

import pandas as pd

from nzk_airquality.canonical import (
    DEFAULT_OUTPUT_DIR as DEFAULT_CANONICAL_DIR,
)
from nzk_airquality.canonical import (
    _resolve_path,
    load_canonical_manifest,
)
from nzk_airquality.config.paths import AIRKOREA_INTERIM_DIR, AIRKOREA_PROCESSED_DIR
from nzk_airquality.provenance import producer
from nzk_airquality.scrape.archives import file_sha256
from nzk_airquality.scrape.stations import DEFAULT_OUTPUT as DEFAULT_REGISTRY
from nzk_airquality.station_crosswalk import (
    ADDRESS_MATCH_METHODS,
    build_station_crosswalk,
)

# Bump when the table's columns or the matching rules change.
ATTRIBUTES_STAGE_VERSION = 3

DEFAULT_INTERIM_CROSSWALK = AIRKOREA_INTERIM_DIR / "airkorea_station_crosswalk.csv"
DEFAULT_ATTRIBUTES_PARQUET = AIRKOREA_PROCESSED_DIR / "airkorea_monitor_year_attributes.parquet"
DEFAULT_ATTRIBUTES_CSV = AIRKOREA_PROCESSED_DIR / "airkorea_monitor_year_attributes.csv"
DEFAULT_ATTRIBUTES_MANIFEST = AIRKOREA_PROCESSED_DIR / "airkorea_monitor_year_attributes.json"

# The canonical columns that identify a station in a year. Nothing hourly is read.
IDENTITY_COLUMNS = [
    "station_id",
    "reporting_year",
    "station_name",
    "address",
    "region",
    "network_type",
]

# Registry fields joined to a station-year located from the registry by its address.
REGISTRY_ATTRIBUTE_COLUMNS = {
    "station_name": "registry_station_name",
    "network_name": "registry_network_name",
    "installation_year": "registry_installation_year",
    "pollutants_reported": "registry_pollutants_reported",
    "registry_retrieved_at_utc": "registry_retrieved_at_utc",
    "address": "registry_address",
    "latitude": "registry_latitude",
    "longitude": "registry_longitude",
}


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


def _canonical_identities(canonical_dir: Path) -> pd.DataFrame:
    manifest = load_canonical_manifest(canonical_dir)
    parts: list[pd.DataFrame] = []
    for record in manifest.get("parts", []):
        frame = pd.read_parquet(_resolve_path(str(record["output"])), columns=IDENTITY_COLUMNS)
        parts.append(frame.drop_duplicates())
    if not parts:
        raise ValueError("Canonical AirKorea dataset has no identity records")
    return pd.concat(parts, ignore_index=True).drop_duplicates().reset_index(drop=True)


def _registry_attributes(
    crosswalk: pd.DataFrame,
    registry: pd.DataFrame,
) -> pd.DataFrame:
    """Add the registry row's fields to station-years matched to it by address.

    A name-only candidate is never joined: it may be another city's station (in 2021,
    Busan's 부곡동 and Chungbuk's 송정동 would get Ulsan stations). For those rows
    `current_registry_address` still shows the candidate's address.

    The crosswalk's `matched_by_address` decides the join and is then dropped: the
    output carries every column of this table, and that one is not among its documented
    columns. It stays in the interim crosswalk. In the table, a non-missing
    `registry_address` marks the rows that were joined.
    """
    if "matched_by_address" in crosswalk:
        matched = crosswalk["matched_by_address"].astype(bool)
    else:
        matched = crosswalk["coordinate_match_method"].isin(
            ADDRESS_MATCH_METHODS | {"site_installed_after_year"}
        )
    available = {
        source: target
        for source, target in REGISTRY_ATTRIBUTE_COLUMNS.items()
        if source in registry
    }
    current = registry.dropna(subset=["address"])
    # An address listed twice cannot name one row.
    current = current[~current["address"].duplicated(keep=False)]
    lookup = current[list(available)].rename(columns=available)
    result = crosswalk.copy()
    result["_registry_join"] = result["current_registry_address"].where(matched)
    result = result.merge(
        lookup,
        left_on="_registry_join",
        right_on="registry_address",
        how="left",
        validate="m:1",
    ).drop(columns="_registry_join")
    for column in ("registry_latitude", "registry_longitude"):
        if column in result:
            result[column] = pd.to_numeric(result[column], errors="coerce").astype("float64")
    if "registry_installation_year" in result:
        result["registry_installation_year"] = pd.to_numeric(
            result["registry_installation_year"], errors="coerce"
        ).astype("Int64")
    return result.drop(columns="matched_by_address", errors="ignore")


def registry_snapshot(registry_path: Path, registry: pd.DataFrame) -> dict[str, Any]:
    """File name, sha256, retrieval time and rows of the registry snapshot used.

    The retrieval time comes from the snapshot's ``.metadata.json``. The sha256 and row
    count are always recomputed and must agree with that file when it exists.
    """
    digest = file_sha256(registry_path)
    rows = len(registry)
    retrieved_at: str | None = None
    metadata_path = registry_path.with_suffix(".metadata.json")
    metadata_file: str | None = None
    if metadata_path.exists():
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata_file = metadata_path.name
        if metadata.get("sha256") not in (None, digest):
            raise ValueError(
                f"Station registry {registry_path.name} does not match the sha256 recorded in "
                f"{metadata_path.name}; restore the archived snapshot"
            )
        if metadata.get("rows") not in (None, rows):
            raise ValueError(
                f"Station registry {registry_path.name} has {rows} rows; "
                f"{metadata_path.name} records {metadata['rows']}"
            )
        retrieved_at = metadata.get("retrieved_at_utc")
    if retrieved_at is None and "registry_retrieved_at_utc" in registry:
        stamps = registry["registry_retrieved_at_utc"].dropna().astype(str)
        retrieved_at = str(stamps.max()) if len(stamps) else None
    return {
        "file": registry_path.name,
        "sha256": digest,
        "retrieved_at_utc": retrieved_at,
        "rows": rows,
        "metadata_file": metadata_file,
    }


def _counts(values: pd.Series) -> dict[str, int]:
    counts = values.astype("string").fillna("none").value_counts().sort_index()
    return {str(key): int(count) for key, count in counts.items()}


def coverage_by_year(attributes: pd.DataFrame) -> dict[str, Any]:
    """Per year: station-years, located, counts by method and confidence, and by region."""
    years: dict[str, Any] = {}
    located = attributes["latitude"].notna() & attributes["longitude"].notna()
    regions = attributes["admin_region"].astype("string").fillna("unknown")
    for year, frame in attributes.groupby("year", sort=True):
        year_located = located.loc[frame.index]
        by_region = {
            str(region): {
                "monitor_years": int(len(part)),
                "located": int(year_located.loc[part.index].sum()),
            }
            for region, part in frame.groupby(regions.loc[frame.index], sort=True)
        }
        years[str(int(year))] = {
            "monitor_years": int(len(frame)),
            "located": int(year_located.sum()),
            "by_method": _counts(frame["coordinate_match_method"]),
            "by_confidence": _counts(frame["coordinate_match_confidence"]),
            "by_admin_region": by_region,
        }
    return years


def build_monitor_attributes(
    *,
    canonical_dir: Path = DEFAULT_CANONICAL_DIR,
    registry_path: Path = DEFAULT_REGISTRY,
    historical_stations_path: Path | None = None,
    interim_crosswalk_path: Path = DEFAULT_INTERIM_CROSSWALK,
    attributes_parquet_path: Path = DEFAULT_ATTRIBUTES_PARQUET,
    attributes_csv_path: Path = DEFAULT_ATTRIBUTES_CSV,
    attributes_manifest_path: Path | None = None,
) -> pd.DataFrame:
    """Build the full station-year dimension used by every partition.

    The sidecar goes to ``attributes_manifest_path``, by default next to the Parquet
    table with a ``.json`` suffix (``DEFAULT_ATTRIBUTES_MANIFEST`` for the default table).
    """
    if not registry_path.exists():
        raise FileNotFoundError(
            f"AirKorea station registry is absent: {registry_path}; "
            "run `python -m nzk_airquality.scrape.stations`"
        )
    identities = _canonical_identities(canonical_dir)
    registry = pd.read_csv(registry_path, dtype={"station_name": "string"})
    registry_record = registry_snapshot(registry_path, registry)
    historical = None
    historical_record: dict[str, Any] | None = None
    if historical_stations_path is not None:
        if not historical_stations_path.exists():
            raise FileNotFoundError(
                f"Historical AirKorea station reference is absent: {historical_stations_path}"
            )
        historical = pd.read_csv(
            historical_stations_path,
            dtype={"station_id": "string"},
        )
        historical_record = {
            "file": historical_stations_path.name,
            "sha256": file_sha256(historical_stations_path),
        }
    crosswalk = build_station_crosswalk(identities, registry, historical)
    attributes = _registry_attributes(crosswalk, registry)
    _atomic_csv(crosswalk, interim_crosswalk_path)
    _atomic_parquet(attributes, attributes_parquet_path)
    _atomic_csv(attributes, attributes_csv_path)

    manifest_path = attributes_manifest_path or attributes_parquet_path.with_suffix(".json")
    _atomic_json(
        manifest_path,
        {
            "dataset": "AirKorea station-year attributes: coordinates, station type and region",
            "stage_version": ATTRIBUTES_STAGE_VERSION,
            "producer": producer(),
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "table": {
                "parquet": attributes_parquet_path.name,
                "csv": attributes_csv_path.name,
                "rows": len(attributes),
                "sha256": file_sha256(attributes_parquet_path),
            },
            "registry": registry_record,
            "historical_stations": historical_record,
            "years": coverage_by_year(attributes),
        },
    )
    return attributes
