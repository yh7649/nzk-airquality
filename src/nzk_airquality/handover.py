"""The annual monitor table APHIAM reads to compare InMAP with station measurements
(``aphiam/airquality-obs/2``).

APHIAM never reads AirKorea files or this package's intermediate tables. It reads one
manifest and the table it points to, so an air quality package for another region
can write the same output without APHIAM knowing where the observations came from.

The table holds only the requested years and pollutants. Besides the keys of the first
release, the manifest says what the table covers (``coverage``), the rule behind
``analysis_ready`` (``completeness_rule``), how the hourly data were checked (``qc``),
which source files it was built from, with checksums (``inputs``), and which commits
built its partitions (``partition_producers``). These come from the sidecar the
aggregate stage writes next to the annual table. Version 2 renamed monitor_id
and the site_* columns to station_id and station_*.

``export_handover`` refuses a table the contract cannot describe: a pollutant other than
PM10 or PM25, a unit other than ug/m3, or a completeness rule other than 75% of hours,
75% of days and four valid quarters, which is what ``analysis_ready`` and ``annual_mean``
mean in version 2.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Iterable, Mapping

import pandas as pd

from nzk_airquality.aggregation import DEFAULT_ANNUAL_PARQUET, HOUR_COUNT_COLUMNS
from nzk_airquality.config.paths import HANDOVER_DIR
from nzk_airquality.provenance import DISTRIBUTION, portable_url, producer
from nzk_airquality.scrape.archives import SOURCE_PAGE_URL, file_sha256
from nzk_airquality.scrape.stations import SOURCE_PAGE as REGISTRY_PAGE_URL

SCHEMA = "aphiam/airquality-obs/2"
MANIFEST_NAME = "manifest.json"
TABLE_NAME = "annual_monitor_means.parquet"
REGION = "South Korea"

# One row per monitor, year and pollutant. APHIAM relies on these columns. The rest of the
# table is provenance (completeness, station identity, coordinate match) it may ignore.
REQUIRED_COLUMNS = [
    "station_id",
    "year",
    "pollutant",
    "unit",
    "annual_mean",
    "analysis_ready",
    "latitude",
    "longitude",
]

# What version 2 promises about the required columns (docs/handover.md). A table outside
# these needs a new schema version agreed with APHIAM.
CONTRACT_POLLUTANTS = ("PM10", "PM25")
CONTRACT_UNIT = "ug/m3"
CONTRACT_COMPLETENESS = {
    "daily_min_fraction": 0.75,
    "quarterly_min_fraction": 0.75,
    "required_valid_quarters": 4,
}
MASKING = "invalid values and stuck instruments only; every other QC result is a flag"

SOURCES = [
    {
        "name": "AirKorea finalized hourly air quality data (최종확정 측정자료)",
        "publisher": "National Institute of Environmental Research (NIER)",
        "url": SOURCE_PAGE_URL,
    },
    {
        "name": "AirKorea station information, data.go.kr dataset 15073877",
        "publisher": "Korea Environment Corporation",
        "url": REGISTRY_PAGE_URL,
    },
]


class HandoverError(ValueError):
    """The annual monitor table cannot be expressed in the handover schema."""


def check_completeness_rule(rule: Mapping[str, Any], *, source: str = "aggregation") -> None:
    """Raise HandoverError unless ``rule`` is version 2's 0.75 / 0.75 / 4 quarters."""
    departures = []
    for key, expected in CONTRACT_COMPLETENESS.items():
        value = rule.get(key)
        try:
            same = value is not None and float(value) == float(expected)
        except (TypeError, ValueError):
            same = False
        if not same:
            departures.append(f"{key} {value!r} (contract: {expected})")
    if departures:
        raise HandoverError(
            f"The {source} settings depart from the completeness rule that defines "
            f"analysis_ready and annual_mean in {SCHEMA}: {', '.join(departures)}. "
            "A different rule needs a new schema version agreed with APHIAM."
        )


def annual_mean_text(rule: Mapping[str, Any]) -> str:
    """The manifest's description of annual_mean, written from the completeness rule."""
    return (
        "Missing unless analysis_ready, which requires "
        f"{int(rule['required_valid_quarters'])} valid quarters of 4 and a finalized "
        "(non-provisional) source archive. A quarter is valid when at least "
        f"{float(rule['quarterly_min_fraction']):.0%} of its days are valid, and a day when at "
        f"least {float(rule['daily_min_fraction']):.0%} of its 24 hours have a value after QC. "
        "annual_mean is the mean of the four quarterly means (40 CFR 50 Appendix N "
        "structure)."
    )


def handover_table(annual: pd.DataFrame) -> pd.DataFrame:
    """Rename the annual summaries to the handover columns, required columns first."""
    table = annual.rename(columns={"reporting_year": "year"})
    missing = [column for column in REQUIRED_COLUMNS if column not in table]
    if missing:
        raise HandoverError(f"Annual monitor table lacks handover columns: {missing}")
    pollutants = table["pollutant"].astype("string")
    other = sorted(set(pollutants.fillna("<missing>")).difference(CONTRACT_POLLUTANTS))
    if other:
        raise HandoverError(f"{SCHEMA} holds PM10 and PM25 only; the table also has {other}")
    units = table["unit"].astype("string")
    other_units = sorted(set(units.fillna("<missing>")).difference({CONTRACT_UNIT}))
    if other_units:
        raise HandoverError(
            f"{SCHEMA} gives every mean in {CONTRACT_UNIT}; the table also has {other_units}"
        )
    table["station_id"] = table["station_id"].astype("string")
    table["year"] = table["year"].astype("int64")
    table["analysis_ready"] = table["analysis_ready"].astype(bool)
    for column in ("annual_mean", "latitude", "longitude"):
        table[column] = pd.to_numeric(table[column], errors="coerce").astype(float)
    if table.duplicated(["station_id", "year", "pollutant"]).any():
        raise HandoverError("Annual monitor table repeats a station_id/year/pollutant key")
    extras = [column for column in table if column not in REQUIRED_COLUMNS]
    return (
        table[REQUIRED_COLUMNS + extras]
        .sort_values(["year", "pollutant", "station_id"], kind="stable")
        .reset_index(drop=True)
    )


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".part")
    partial.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    partial.replace(path)


def _read_provenance(annual_path: Path) -> dict[str, Any]:
    """The aggregate stage's sidecar for the annual table, checked against the table."""
    path = annual_path.with_suffix(".json")
    if not path.exists():
        raise HandoverError(
            f"{annual_path.name} has no provenance record {path.name}; run the aggregate "
            "stage, which writes both"
        )
    sidecar = json.loads(path.read_text(encoding="utf-8"))
    if (sidecar.get("table") or {}).get("sha256") != file_sha256(annual_path):
        raise HandoverError(
            f"{annual_path.name} does not match the sha256 in {path.name}; rerun the "
            "aggregate stage"
        )
    return sidecar


def _in_scope(
    annual: pd.DataFrame, years: Iterable[int] | None, pollutants: Iterable[str] | None
) -> pd.DataFrame:
    year_column = "reporting_year" if "reporting_year" in annual else "year"
    keep = pd.Series(True, index=annual.index)
    if years is not None:
        keep &= annual[year_column].isin(sorted(int(year) for year in years)).fillna(False)
    if pollutants is not None:
        keep &= annual["pollutant"].isin(sorted(str(name) for name in pollutants)).fillna(False)
    return annual.loc[keep.to_numpy(dtype=bool)]


def _used_partitions(sidecar: dict[str, Any], table: pd.DataFrame) -> list[dict[str, Any]]:
    by_key = {
        (int(record["year"]), str(record["pollutant"])): record
        for record in sidecar.get("partitions") or []
    }
    keys = sorted(
        {(int(year), str(name)) for year, name in zip(table["year"], table["pollutant"])}
    )
    missing = [key for key in keys if key not in by_key]
    if missing:
        raise HandoverError(
            f"The provenance record names no aggregate partition for {missing}; rerun the "
            "aggregate stage"
        )
    return [by_key[key] for key in keys]


def _single(values: Iterable[Any]) -> Any:
    """The one distinct value, or the sorted distinct values when they differ."""
    distinct = sorted({value for value in values if value is not None}, key=str)
    if not distinct:
        return None
    return distinct[0] if len(distinct) == 1 else distinct


def coverage(table: pd.DataFrame) -> list[dict[str, Any]]:
    """Counts per year and pollutant, as APHIAM's check-package recomputes them.

    ``located`` counts rows with both coordinates, and ``usable`` the analysis-ready ones
    among them. ``ready_unlocated_share`` is ready-but-unlocated over analysis-ready
    (None when nothing is ready). ``by_admin_region`` and ``by_station_type`` count the
    analysis-ready rows (``ready``) and those of them with coordinates (``located``).
    Rows without a value are counted under ``unknown``.
    """
    located = table["latitude"].notna() & table["longitude"].notna()
    entries = []
    for (year, pollutant), rows in table.groupby(["year", "pollutant"], sort=True):
        ready = rows["analysis_ready"].astype(bool)
        row_located = located.loc[rows.index]
        ready_count = int(ready.sum())
        unlocated = int((ready & ~row_located).sum())
        entry: dict[str, Any] = {
            "year": int(year),
            "pollutant": str(pollutant),
            "rows": len(rows),
            "analysis_ready": ready_count,
            "located": int(row_located.sum()),
            "usable": int((ready & row_located).sum()),
            "ready_unlocated": unlocated,
            "ready_unlocated_share": unlocated / ready_count if ready_count else None,
        }
        for column, key in (
            ("admin_region", "by_admin_region"),
            ("station_type", "by_station_type"),
        ):
            if column not in rows:
                continue
            labels = rows.loc[ready, column].astype("string").fillna("").str.strip()
            labels = labels.mask(labels.eq(""), "unknown")
            ready_located = row_located.loc[labels.index]
            entry[key] = {
                str(label): {
                    "ready": len(members),
                    "located": int(ready_located.loc[members.index].sum()),
                }
                for label, members in labels.groupby(labels, sort=True)
            }
        entries.append(entry)
    return entries


def _qc_summary(
    sidecar: dict[str, Any], partitions: list[dict[str, Any]], table: pd.DataFrame
) -> dict[str, Any]:
    qc_records = [record.get("qc_partition") or {} for record in partitions]
    shas = sorted({str(record.get("rules_sha256")) for record in qc_records})
    if len(shas) > 1:
        raise HandoverError(
            f"The requested years were checked with different QC rules ({shas}); rerun the "
            "clean and aggregate stages for them with one config"
        )
    rules_sha256 = qc_records[0].get("rules_sha256") if qc_records else None
    rules = ((sidecar.get("qc") or {}).get("rules_by_sha256") or {}).get(str(rules_sha256))
    hour_columns = [column for column in HOUR_COUNT_COLUMNS if column in table]
    hours = (
        table.groupby(["year", "pollutant"], sort=True)[hour_columns].sum()
        if hour_columns
        else None
    )
    flag_counts = []
    for record, qc_record in zip(partitions, qc_records, strict=True):
        year, pollutant = int(record["year"]), str(record["pollutant"])
        entry: dict[str, Any] = {
            "year": year,
            "pollutant": pollutant,
            "source_rows": qc_record.get("rows"),
            "qc_status_counts": qc_record.get("qc_status_counts"),
            # Row counts in the hourly QC partition: a twin row of a dual-listed station
            # counts twice here, once in hours.
            "flag_rows": qc_record.get("flag_counts"),
        }
        if hours is not None and (year, pollutant) in hours.index:
            entry["hours"] = {
                column: int(value) for column, value in hours.loc[(year, pollutant)].items()
            }
        flag_counts.append(entry)
    return {
        "config_sha256": sidecar.get("config_sha256"),
        "rules_sha256": rules_sha256,
        "rules": rules,
        "stage_versions": {
            "canonical": _single(
                (record.get("archive") or {}).get("canonical_stage_version")
                for record in partitions
            ),
            "attributes": (sidecar.get("attributes") or {}).get("stage_version"),
            "qc": _single(record.get("stage_version") for record in qc_records),
            "aggregate": _single(record.get("stage_version") for record in partitions),
        },
        "masking": MASKING,
        "flag_counts": flag_counts,
    }


def _inputs(sidecar: dict[str, Any], partitions: list[dict[str, Any]]) -> dict[str, Any]:
    archives: dict[int, dict[str, Any]] = {}
    for record in partitions:
        archive = record.get("archive")
        if archive:
            archives[int(archive["year"])] = {
                key: archive.get(key)
                for key in (
                    "year",
                    "file",
                    "sha256",
                    "provisional",
                    "provisional_source",
                    "downloaded_at_utc",
                    "url",
                )
            }
            archives[int(archive["year"])]["url"] = portable_url(archive.get("url"))
    attributes = sidecar.get("attributes") or {}
    registry = attributes.get("registry")
    historical = attributes.get("historical_stations")
    return {
        "archives": [archives[year] for year in sorted(archives)],
        "registry": (
            {key: registry.get(key) for key in ("file", "sha256", "retrieved_at_utc", "rows")}
            if registry
            else None
        ),
        "historical_stations": (
            {key: historical.get(key) for key in ("file", "sha256")} if historical else None
        ),
        "dust_days": sidecar.get("dust_days"),
    }


def _partition_producers(
    sidecar: dict[str, Any], partitions: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Each distinct producer behind the table, with what it built."""
    groups: dict[tuple[Any, ...], dict[str, Any]] = {}

    def add(record: Any, label: str) -> None:
        if not isinstance(record, dict):
            return
        key = (record.get("version"), record.get("commit"), record.get("uncommitted_changes"))
        entry = groups.setdefault(
            key,
            {
                "package": record.get("package") or DISTRIBUTION,
                "version": record.get("version"),
                "commit": record.get("commit"),
                "uncommitted_changes": record.get("uncommitted_changes"),
                "built": [],
            },
        )
        entry["built"].append(label)

    for record in partitions:
        name = f"{int(record['year'])} {record['pollutant']}"
        add((record.get("qc_partition") or {}).get("producer"), f"qc {name}")
        add(record.get("producer"), f"aggregate {name}")
    add((sidecar.get("attributes") or {}).get("producer"), "attributes")
    add(sidecar.get("producer"), "annual table")
    return sorted(groups.values(), key=lambda item: (str(item["version"]), str(item["commit"])))


def _citations(inputs: dict[str, Any]) -> list[dict[str, Any]]:
    """The sources in APHIAM's citation format (APHIAM docs/schemas/README.md)."""
    observations: dict[str, Any] = {
        "title": "AirKorea finalized hourly air quality measurements",
        "authors": ["National Institute of Environmental Research"],
        "url": SOURCE_PAGE_URL,
        "type": "dataset",
    }
    downloads = [
        str(archive["downloaded_at_utc"])
        for archive in inputs["archives"]
        if archive.get("downloaded_at_utc")
    ]
    if downloads:
        observations["year"] = max(int(stamp[:4]) for stamp in downloads)
    registry: dict[str, Any] = {
        "title": "AirKorea station information (data.go.kr 15073877)",
        "authors": ["Korea Environment Corporation"],
        "url": REGISTRY_PAGE_URL,
        "type": "dataset",
    }
    retrieved = (inputs.get("registry") or {}).get("retrieved_at_utc")
    if retrieved:
        registry["year"] = int(str(retrieved)[:4])
    return [observations, registry]


def export_handover(
    annual_path: Path = DEFAULT_ANNUAL_PARQUET,
    output_dir: Path = HANDOVER_DIR,
    years: Iterable[int] | None = None,
    pollutants: Iterable[str] | None = None,
) -> Path:
    """Write the handover table and its manifest, and return the manifest path.

    ``years`` and ``pollutants`` limit the table to what was requested (None: every row
    of the annual table). The manifest records them as ``requested_years`` and
    ``requested_pollutants``. Raises HandoverError when the table or the settings that
    built it fall outside the contract, or when the annual table does not match the
    provenance sidecar the aggregate stage wrote beside it.
    """
    if not annual_path.exists():
        raise FileNotFoundError(
            f"Annual AirKorea monitor table is absent: {annual_path}; "
            "run the aggregate stage first"
        )
    requested_years = sorted({int(year) for year in years}) if years is not None else None
    requested_pollutants = (
        sorted({str(name) for name in pollutants}) if pollutants is not None else None
    )
    if requested_pollutants is not None:
        other = sorted(set(requested_pollutants).difference(CONTRACT_POLLUTANTS))
        if other:
            raise HandoverError(f"{SCHEMA} holds PM10 and PM25 only, not {other}")
    sidecar = _read_provenance(annual_path)
    check_completeness_rule(sidecar.get("completeness_rule") or {})
    annual = _in_scope(pd.read_parquet(annual_path), requested_years, requested_pollutants)
    table = handover_table(annual)
    if table.empty:
        raise HandoverError(
            f"The annual table has no rows for years {requested_years} and pollutants "
            f"{requested_pollutants}"
        )
    partitions = _used_partitions(sidecar, table)
    for record in partitions:
        check_completeness_rule(
            record.get("aggregation") or {},
            source=f"{int(record['year'])} {record['pollutant']} partition's aggregation",
        )
    rule = {key: sidecar["completeness_rule"][key] for key in CONTRACT_COMPLETENESS}
    qc = _qc_summary(sidecar, partitions, table)
    inputs = _inputs(sidecar, partitions)

    output_dir.mkdir(parents=True, exist_ok=True)
    table_path = output_dir / TABLE_NAME
    partial = table_path.with_suffix(".parquet.part")
    table.to_parquet(partial, index=False)
    partial.replace(table_path)

    located = table["latitude"].notna() & table["longitude"].notna()
    units = table[["pollutant", "unit"]].drop_duplicates().sort_values("pollutant")
    methods = (
        sorted(table["aggregation_method"].dropna().unique().tolist())
        if "aggregation_method" in table
        else []
    )
    sources = [dict(source) for source in SOURCES]
    dust = inputs["dust_days"]
    if dust:
        sources.append(
            {
                "name": f"Asian dust (황사) day list {dust.get('file')}",
                "publisher": dust.get("publisher"),
                "url": dust.get("url"),
            }
        )
    manifest: dict[str, Any] = {
        "schema": SCHEMA,
        "producer": producer(),
        "dataset": "AirKorea annual monitor means for comparison with InMAP",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "region": REGION,
        "path_resolution": "relative_to_this_manifest",
        "table": {
            "path": TABLE_NAME,
            "format": "parquet",
            "rows": len(table),
            "sha256": file_sha256(table_path),
        },
        "required_columns": REQUIRED_COLUMNS,
        "pollutant_units": dict(zip(units["pollutant"], units["unit"], strict=True)),
        "years": sorted(int(year) for year in table["year"].unique()),
        "requested_years": requested_years,
        "requested_pollutants": requested_pollutants,
        "coordinates": (
            "WGS84 decimal degrees (EPSG:4326); missing where the station could not be "
            "located for that year"
        ),
        "annual_mean": annual_mean_text(rule),
        "annual_mean_method": methods,
        "completeness_rule": rule,
        # Over the rows of this table, i.e. the requested years and pollutants.
        "rows_analysis_ready": int(table["analysis_ready"].sum()),
        "rows_located": int(located.sum()),
        "rows_usable": int((table["analysis_ready"] & located).sum()),
        "coverage": coverage(table),
        "qc": qc,
        "inputs": inputs,
        "partition_producers": _partition_producers(sidecar, partitions),
        "source": {
            "provider": "National Institute of Environmental Research via AirKorea",
            "url": SOURCE_PAGE_URL,
        },
        "sources": sources,
        "citations": _citations(inputs),
    }
    manifest_path = output_dir / MANIFEST_NAME
    _atomic_json(manifest_path, manifest)
    return manifest_path
