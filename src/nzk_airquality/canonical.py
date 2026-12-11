"""Canonical, row-preserving ingestion of AirKorea annual workbooks.

Each XLSX workbook in a year's archive becomes one Parquet part with a fixed set of
columns and exactly the workbook's rows. Time follows AirKorea. ``datetime`` is the end
of the observation hour in Korea Standard Time (UTC+9, no daylight saving since 1988),
stored without a time zone, so AirKorea's hour 24 is 00:00 of the next day.
``observation_start`` is the start of the same hour (``datetime`` minus one hour), and
later stages group days, months and quarters on it.

A part is reused only while its stage version, its archive's sha256 and its
provisional flag still match. Otherwise it is rebuilt without ``--overwrite``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any
import unicodedata
import warnings
from zipfile import BadZipFile, ZipFile, ZipInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from nzk_airquality.config.paths import (
    AIRKOREA_ARCHIVE_DIR,
    AIRKOREA_INTERIM_DIR,
    WORKSPACE_ROOT,
)
from nzk_airquality.scrape.archives import METADATA_NAME, file_sha256

SCHEMA_VERSION = "2.0.0"
# Bump whenever the parts' values or columns can change, so stale parts rebuild.
# 3: monitor_id renamed station_id (schema 2.0.0, airquality-obs/2).
CANONICAL_STAGE_VERSION = 3
DEFAULT_ARCHIVE_DIR = AIRKOREA_ARCHIVE_DIR
DEFAULT_OUTPUT_DIR = AIRKOREA_INTERIM_DIR / "raw_merged"
MANIFEST_NAME = "manifest.json"
# Only archives named the way scrape names them are read, and superseded/ never is.
ARCHIVE_NAME_PATTERN = re.compile(r"^airkorea_hourly_finalized_(\d{4})\.zip$")
# Each part carries its own manifest record, so a part whose manifest was lost can be
# checked before it is reused.
PART_RECORD_KEY = b"nzk_airquality.canonical_part"

POLLUTANTS = ("SO2", "CO", "O3", "NO2", "PM10", "PM25")
POLLUTANT_ALIASES = {
    "SO2": ("SO2", "아황산가스"),
    "CO": ("CO", "일산화탄소"),
    "O3": ("O3", "오존"),
    "NO2": ("NO2", "이산화질소"),
    "PM10": ("PM10", "미세먼지"),
    "PM25": ("PM25", "PM2.5", "초미세먼지"),
}
POLLUTANT_UNITS = {
    "SO2": "ppm",
    "CO": "ppm",
    "O3": "ppm",
    "NO2": "ppm",
    "PM10": "ug/m3",
    "PM25": "ug/m3",
}

CANONICAL_WIDE_COLUMNS = [
    "schema_version",
    "source_record_id",
    "reporting_year",
    "station_id",
    "datetime",
    "observation_start",
    "measurement_datetime_raw",
    "region",
    "network_type",
    "station_name",
    "address",
    *POLLUTANTS,
    "source_archive",
    "source_member",
    "source_row_number",
    "archive_sha256",
    "archive_provisional",
]
NONNUMERIC_COLUMNS = ["source_record_id", "pollutant", "source_text"]

TIME_CONVENTION = {
    "datetime": (
        "end of the observation hour, Korea Standard Time (UTC+9, no daylight saving since "
        "1988), stored without a time zone; AirKorea's hour 24 is 00:00 of the next day"
    ),
    "observation_start": "start of the observation hour (datetime minus one hour), same clock",
    "source_forms": ["YYYYMMDDHH", "YYYY-MM-DD HH"],
    "source_hours": "01-24 (hour-ending); hour 00 is rejected, other forms become NaT",
}

# A unit in a header is either in parentheses, e.g. 'PM10(㎍/㎥)', or one of these tokens
# after NFKC normalization (which turns '㎍/㎥' and 'μg/m³' into 'μg/m3').
UNIT_IN_PARENTHESES = re.compile(r"\(([^)]*)\)")
UNIT_TOKEN = re.compile(r"μg/m3|ug/m3|mg/m3|ppm|ppb", flags=re.IGNORECASE)

COMPACT_TIMESTAMP = r"\d{10}"
DASHED_TIMESTAMP = r"\d{4}-\d{2}-\d{2} \d{2}"


def _split_label(value: object) -> tuple[str, str | None]:
    """Split a header into its name and the unit label it carries, if any."""
    text = unicodedata.normalize("NFKC", str(value)).strip()
    unit: str | None = None
    parenthesized = UNIT_IN_PARENTHESES.search(text)
    if parenthesized:
        unit = parenthesized.group(1).strip() or None
        text = UNIT_IN_PARENTHESES.sub("", text)
    else:
        token = UNIT_TOKEN.search(text)
        if token:
            unit = token.group(0)
            text = text[: token.start()] + text[token.end() :]
    return text, unit


def _normalize_unit(unit: str) -> str:
    text = unicodedata.normalize("NFKC", unit).strip().lower().replace(" ", "")
    return text.replace("μ", "u").replace("µ", "u")


def _clean_label(value: object) -> str:
    return _split_label(value)[0].upper().replace(" ", "")


def _datetime_parts(values: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Parse AirKorea timestamps and return (hour-ending datetime, rows written at hour 00).

    Exactly two forms are accepted after a trailing '.0' is dropped: ``YYYYMMDDHH``
    (every year but 2004) and ``YYYY-MM-DD HH`` (2004). Both mean the date plus HH hours,
    with HH from 01 to 24, so hour 24 is 00:00 of the next day. Anything else, including
    HH = 00 or HH > 24, becomes NaT. There is no free-form fallback.
    """
    text = values.astype("string").str.strip().str.replace(r"\.0$", "", regex=True)
    compact = text.str.fullmatch(COMPACT_TIMESTAMP).fillna(False).astype(bool)
    dashed = text.str.fullmatch(DASHED_TIMESTAMP).fillna(False).astype(bool)
    shaped = compact | dashed
    digits = text.str.replace(r"[- ]", "", regex=True).where(shaped)
    hour = (
        pd.to_numeric(digits.str[8:10], errors="coerce")
        .astype("Float64")
        .to_numpy(dtype="float64", na_value=np.nan)
    )
    base = pd.to_datetime(digits.str[:8], format="%Y%m%d", errors="coerce")
    hours = np.where((hour >= 1) & (hour <= 24), hour, np.nan)
    parsed = base + pd.Series(pd.to_timedelta(hours, unit="h"), index=values.index)
    # One resolution for every part, even one whose timestamps are all unparsed.
    parsed = parsed.astype("datetime64[us]")
    hour_00 = pd.Series(shaped.to_numpy() & (hour == 0), index=values.index)
    return parsed, hour_00


def _parse_airkorea_datetime(values: pd.Series) -> pd.Series:
    """Parse AirKorea's hour-ending timestamps, including hour 24 (see ``_datetime_parts``)."""
    return _datetime_parts(values)[0]


def _portable_path(path: Path) -> str:
    resolved = path.resolve()
    try:
        return str(resolved.relative_to(WORKSPACE_ROOT))
    except ValueError:
        # Outside the workspace a relative path would be re-read against the workspace
        # root by _resolve_path, so record the absolute one.
        return str(resolved)


def _resolve_path(path: str) -> Path:
    candidate = Path(path)
    return candidate if candidate.is_absolute() else WORKSPACE_ROOT / candidate


def load_canonical_manifest(canonical_dir: Path = DEFAULT_OUTPUT_DIR) -> dict[str, Any]:
    path = canonical_dir / MANIFEST_NAME
    if not path.exists():
        raise FileNotFoundError(
            f"Canonical AirKorea manifest is absent: {path}; run the canonicalize stage first"
        )
    return json.loads(path.read_text(encoding="utf-8"))


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".part")
    partial.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    partial.replace(path)


def _column_lookup(frame: pd.DataFrame) -> dict[str, list[object]]:
    lookup: dict[str, list[object]] = {}
    for column in frame.columns:
        lookup.setdefault(_clean_label(column), []).append(column)
    return lookup


def _find_column(
    lookup: dict[str, list[object]],
    aliases: tuple[str, ...],
    *,
    required: bool,
) -> object | None:
    """Return the one column named by the first alias that matches any header."""
    for alias in aliases:
        cleaned = _clean_label(alias).replace("PM2.5", "PM25")
        matches = [
            original
            for label, originals in lookup.items()
            if label.replace("PM2.5", "PM25") == cleaned
            for original in originals
        ]
        if len(matches) > 1:
            raise ValueError(f"AirKorea workbook has several columns matching {alias}: {matches}")
        if matches:
            return matches[0]
    if required:
        raise ValueError(f"AirKorea workbook is missing a column matching {aliases}")
    return None


def _string_column(frame: pd.DataFrame, source: object | None) -> pd.Series:
    if source is None:
        return pd.Series(pd.NA, index=frame.index, dtype="string")
    return frame[source].astype("string").str.strip()


def _clean_station_ids(values: pd.Series) -> pd.Series:
    return values.astype("string").str.strip().str.replace(r"\.0$", "", regex=True)


def _member_name(member: ZipInfo) -> str:
    """The member's name as AirKorea wrote it.

    AirKorea's ZIPs store Korean names in cp949 without the UTF-8 flag (bit 0x800), and
    Python decodes such names as cp437, which turns '2025년 12월.xlsx' into
    '2025│Γ 12┐∙.xlsx'. Re-encoding as cp437 recovers the bytes.
    """
    if member.flag_bits & 0x800:
        return member.filename
    try:
        return member.filename.encode("cp437").decode("cp949", errors="replace")
    except UnicodeEncodeError:
        return member.filename


@dataclass
class _Member:
    """One standardized workbook and what the manifest records about it."""

    frame: pd.DataFrame
    pollutants_present: list[str]
    source_columns: list[str]
    source_unit_labels: dict[str, str] = field(default_factory=dict)
    nonnumeric: pd.DataFrame = field(
        default_factory=lambda: pd.DataFrame(columns=NONNUMERIC_COLUMNS)
    )
    nonnumeric_cells: dict[str, int] = field(default_factory=dict)
    datetime_unparsed: int = 0
    hour_00_rows: int = 0


def _numeric_values(
    values: pd.Series, record_ids: pd.Series, pollutant: str
) -> tuple[pd.Series, pd.DataFrame]:
    """Convert one pollutant column, keeping the text of every cell that is not a number."""
    numeric = pd.to_numeric(values, errors="coerce")
    if pd.api.types.is_numeric_dtype(values.dtype):
        empty = pd.DataFrame({column: [] for column in NONNUMERIC_COLUMNS}, dtype="string")
        return numeric.astype("Float64"), empty
    text = values.astype("string").str.strip()
    failed = (numeric.isna() & text.notna() & text.ne("")).fillna(False).astype(bool)
    nonnumeric = pd.DataFrame(
        {
            "source_record_id": record_ids[failed],
            "pollutant": pd.Series(pollutant, index=values.index, dtype="string")[failed],
            "source_text": text[failed],
        }
    )
    return numeric.astype("Float64"), nonnumeric


def _standardize_member(
    frame: pd.DataFrame,
    *,
    reporting_year: int,
    source_archive: str,
    source_member: str,
    member_index: int,
    archive_sha256: str,
    archive_provisional: bool,
) -> _Member:
    lookup = _column_lookup(frame)
    station_code = _find_column(
        lookup,
        ("측정소코드", "측정소 코드", "station_code"),
        required=False,
    )
    station_name = _find_column(
        lookup,
        ("측정소명", "측정소", "station_name"),
        required=station_code is None,
    )
    datetime_column = _find_column(
        lookup,
        (
            "측정일시",
            "측정 일시",
            "측정시간",
            "datetime",
            "data_tine",
        ),
        required=True,
    )
    region = _find_column(lookup, ("지역", "region"), required=False)
    network = _find_column(lookup, ("망", "측정망", "network", "network_type"), required=False)
    address = _find_column(
        lookup,
        ("주소", "측정소주소", "address"),
        required=False,
    )

    pollutant_columns = {
        pollutant: _find_column(lookup, aliases, required=False)
        for pollutant, aliases in POLLUTANT_ALIASES.items()
    }
    if all(column is None for column in pollutant_columns.values()):
        raise ValueError("AirKorea workbook contains no recognized pollutant columns")

    unit_labels: dict[str, str] = {}
    for pollutant, column in pollutant_columns.items():
        if column is None:
            continue
        unit = _split_label(column)[1]
        if unit is None:
            continue
        unit_labels[pollutant] = unit
        if _normalize_unit(unit) != POLLUTANT_UNITS[pollutant]:
            raise ValueError(
                f"{source_member}: the {pollutant} column {str(column)!r} is in {unit!r}, but "
                f"the canonical table stores {pollutant} in {POLLUTANT_UNITS[pollutant]}"
            )

    measurement_raw = (
        frame[datetime_column].astype("string").str.strip().str.replace(r"\.0$", "", regex=True)
    )
    parsed, hour_00 = _datetime_parts(measurement_raw)
    if hour_00.any():
        first = measurement_raw[hour_00].iloc[0]
        raise ValueError(
            f"{source_archive} {source_member}: {int(hour_00.sum())} row(s) are stamped hour 00 "
            f"(first {first!r}). Every AirKorea archive from 2001 to 2026 numbers hours 01-24 "
            "(hour-ending), so hour 00 is an unknown convention; the archive is not converted."
        )

    monitor_source = station_code if station_code is not None else station_name
    row_numbers = pd.Series(range(2, len(frame) + 2), index=frame.index, dtype="Int64")
    record_prefix = f"{reporting_year}:{member_index:02d}:"

    result = pd.DataFrame(index=frame.index)
    result["schema_version"] = SCHEMA_VERSION
    result["source_record_id"] = record_prefix + row_numbers.astype("string")
    result["reporting_year"] = pd.Series(reporting_year, index=frame.index, dtype="Int64")
    result["station_id"] = _clean_station_ids(_string_column(frame, monitor_source))
    result["datetime"] = parsed
    result["observation_start"] = parsed - pd.Timedelta(hours=1)
    result["measurement_datetime_raw"] = measurement_raw
    result["region"] = _string_column(frame, region)
    result["network_type"] = _string_column(frame, network)
    result["station_name"] = _string_column(frame, station_name)
    result["address"] = _string_column(frame, address)
    nonnumeric_frames: list[pd.DataFrame] = []
    nonnumeric_cells: dict[str, int] = {}
    for pollutant, source in pollutant_columns.items():
        if source is None:
            result[pollutant] = pd.Series(pd.NA, index=frame.index, dtype="Float64")
            continue
        values, failed = _numeric_values(frame[source], result["source_record_id"], pollutant)
        result[pollutant] = values
        nonnumeric_cells[pollutant] = len(failed)
        if len(failed):
            nonnumeric_frames.append(failed)
    result["source_archive"] = source_archive
    result["source_member"] = source_member
    result["source_row_number"] = row_numbers
    result["archive_sha256"] = archive_sha256
    result["archive_provisional"] = bool(archive_provisional)

    if len(result) != len(frame):
        raise RuntimeError("Canonical AirKorea conversion changed the source row count")
    # A pollutant counts as present only where its column holds at least one number.
    # A header over an empty column (PM25 in 2014) does not.
    pollutants_present = [
        pollutant
        for pollutant, column in pollutant_columns.items()
        if column is not None and result[pollutant].notna().any()
    ]
    nonnumeric = (
        pd.concat(nonnumeric_frames, ignore_index=True)
        if nonnumeric_frames
        else pd.DataFrame({column: [] for column in NONNUMERIC_COLUMNS}, dtype="string")
    )
    return _Member(
        frame=result[CANONICAL_WIDE_COLUMNS],
        pollutants_present=pollutants_present,
        source_columns=[str(column) for column in frame.columns],
        source_unit_labels=unit_labels,
        nonnumeric=nonnumeric.astype("string").reset_index(drop=True),
        nonnumeric_cells=nonnumeric_cells,
        datetime_unparsed=int(parsed.isna().sum()),
        hour_00_rows=int(hour_00.sum()),
    )


def standardize_wide_frame(
    frame: pd.DataFrame,
    *,
    reporting_year: int,
    source_archive: str,
    source_member: str,
    member_index: int,
    archive_sha256: str,
    archive_provisional: bool,
) -> tuple[pd.DataFrame, list[str]]:
    """Return a fixed-schema wide table without removing source rows.

    The second value lists the pollutants whose column holds at least one number. Raises
    ValueError for a workbook stamped at hour 00 or with a unit other than the canonical one.
    """
    member = _standardize_member(
        frame,
        reporting_year=reporting_year,
        source_archive=source_archive,
        source_member=source_member,
        member_index=member_index,
        archive_sha256=archive_sha256,
        archive_provisional=archive_provisional,
    )
    return member.frame, member.pollutants_present


def _archive_candidates(
    archive_dir: Path,
) -> tuple[dict[int, dict[str, Any]], dict[int, list[Path]]]:
    """metadata.json's records by year, and every archive path that maps to each year.

    With metadata.json, the files its records name are candidates. Archives named
    ``airkorea_hourly_finalized_YYYY.zip`` are candidates too, for their year. Nothing
    else is: not versioned copies, not other ZIPs, not superseded/. Whether a candidate
    exists on disk is not checked here.
    """
    records: dict[int, dict[str, Any]] = {}
    candidates: dict[int, list[Path]] = {}
    metadata_path = archive_dir / METADATA_NAME
    if metadata_path.exists():
        payload = json.loads(metadata_path.read_text(encoding="utf-8"))
        for record in payload.get("files", []):
            year = int(record["year"])
            name = str(record["file"])
            if Path(name).name != name or name in {"", ".", ".."}:
                raise ValueError(
                    f"{METADATA_NAME} names {name!r} for {year}; only archives directly in "
                    f"{archive_dir} are read"
                )
            if year in records:
                raise RuntimeError(
                    f"Two archives map to {year} in {METADATA_NAME}: "
                    f"{records[year]['file']} and {name}"
                )
            records[year] = record
            candidates[year] = [archive_dir / name]
    for path in sorted(archive_dir.glob("*.zip")):
        match = ARCHIVE_NAME_PATTERN.fullmatch(path.name)
        if match is None:
            continue
        year = int(match.group(1))
        listed = candidates.setdefault(year, [])
        if path not in listed:
            listed.append(path)
    return records, candidates


def _archive_inventory(
    archive_dir: Path, years: set[int] | None
) -> list[tuple[int, Path, dict[str, Any] | None]]:
    """The one archive per selected year, with its metadata.json record if there is one.

    The candidates are those of ``_archive_candidates``. Archives for years without a
    record are read as provisional. Only the selected years are checked: two archives for
    one year, or a recorded archive missing on disk, raise for those years alone.
    """
    records, candidates = _archive_candidates(archive_dir)
    selected: list[tuple[int, Path, dict[str, Any] | None]] = []
    for year in sorted(candidates):
        if years is not None and year not in years:
            continue
        paths = candidates[year]
        if len(paths) > 1:
            raise RuntimeError(
                f"Two archives map to {year}: {', '.join(path.name for path in paths)}. "
                f"Keep one, and record it in {METADATA_NAME}."
            )
        if not paths[0].exists():
            raise FileNotFoundError(
                f"{METADATA_NAME} lists {paths[0].name} for {year}, but it is not in {archive_dir}"
            )
        selected.append((year, paths[0], records.get(year)))
    return selected


def archived_years(
    archive_dir: Path, start_year: int | None = None, end_year: int | None = None
) -> set[int]:
    """The years ``canonicalize_archives`` would read from ``archive_dir``, within a range.

    These are the years ``metadata.json`` records plus strictly named archives, limited to
    ``start_year``-``end_year`` (inclusive, and None leaves that end open). A stray ZIP such
    as a hand-made backup is ignored here just as the canonical stage ignores it. Raises
    like the canonical stage does when two archives map to one of these years or a
    recorded archive of one of them is missing. Years outside the range are not checked,
    so deleting old archives to free space does not stop a build of other years.
    """
    _, candidates = _archive_candidates(archive_dir)
    in_range = {
        year
        for year in candidates
        if (start_year is None or year >= start_year) and (end_year is None or year <= end_year)
    }
    return {year for year, _, _ in _archive_inventory(archive_dir, in_range)}


def _load_manifest(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _write_manifest(
    output_dir: Path,
    archive_dir: Path,
    records: list[dict[str, Any]],
    removed_parts: list[dict[str, Any]],
) -> Path:
    records = sorted(records, key=lambda item: (int(item["year"]), int(item["member_index"])))
    payload = {
        "dataset": "AirKorea canonical row-preserving raw merged dataset",
        "schema_version": SCHEMA_VERSION,
        "stage_version": CANONICAL_STAGE_VERSION,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_directory": _portable_path(archive_dir),
        "output_directory": _portable_path(output_dir),
        "storage": "partitioned_parquet",
        "partition_columns": ["year"],
        "canonical_columns": CANONICAL_WIDE_COLUMNS,
        "pollutant_units": POLLUTANT_UNITS,
        "time_convention": TIME_CONVENTION,
        "parts": records,
        "removed_parts": removed_parts,
        "total_rows": sum(int(record["rows"]) for record in records),
        "years": sorted({int(record["year"]) for record in records}),
    }
    manifest_path = output_dir / MANIFEST_NAME
    _atomic_json(manifest_path, payload)
    return manifest_path


def _part_name(member_index: int) -> str:
    return f"part-{member_index:04d}.parquet"


def _nonnumeric_name(member_index: int) -> str:
    return f"nonnumeric-{member_index:04d}.parquet"


def _remove_extra_parts(
    year_dir: Path,
    year: int,
    member_count: int,
    records: dict[tuple[int, int], dict[str, Any]],
) -> list[dict[str, Any]]:
    """Delete parts left from an archive with more workbooks. They are derived files."""
    expected = {_part_name(index) for index in range(member_count)}
    expected |= {_nonnumeric_name(index) for index in range(member_count)}
    removed: list[dict[str, Any]] = []
    for path in sorted([*year_dir.glob("part-*.parquet"), *year_dir.glob("nonnumeric-*.parquet")]):
        if path.name in expected:
            continue
        removed.append(
            {
                "year": year,
                "output": _portable_path(path),
                "removed_at_utc": datetime.now(timezone.utc).isoformat(),
                "reason": f"the {year} archive now has {member_count} workbook(s)",
            }
        )
        path.unlink()
    for key in [key for key in records if key[0] == year and key[1] >= member_count]:
        records.pop(key)
    return removed


def _embedded_record(path: Path) -> dict[str, Any] | None:
    try:
        metadata = pq.read_schema(path).metadata or {}
        payload = metadata.get(PART_RECORD_KEY)
        return json.loads(payload) if payload else None
    except (OSError, pa.ArrowException, ValueError):
        return None


def _part_archive_hashes(path: Path) -> set[str] | None:
    """The archive_sha256 values in a part's first row group (None if unreadable)."""
    try:
        parquet = pq.ParquetFile(path)
        if parquet.metadata.num_row_groups == 0:
            return set()
        column = parquet.read_row_group(0, columns=["archive_sha256"]).column(0)
        return {str(value) for value in column.unique().to_pylist()}
    except (OSError, pa.ArrowException, KeyError):
        return None


def _reusable_record(
    destination: Path,
    prior: dict[str, Any] | None,
    expected: dict[str, Any],
) -> dict[str, Any] | None:
    """The record to keep for an existing part, or None when the part must be rebuilt."""
    candidate = prior if prior is not None else _embedded_record(destination)
    if candidate is None:
        return None
    if any(candidate.get(key) != value for key, value in expected.items()):
        return None
    # Never stamp a new hash on an old part: the part's own column must agree.
    hashes = _part_archive_hashes(destination)
    if hashes is None or not hashes <= {expected["archive_sha256"]}:
        return None
    if (
        sum(candidate.get("nonnumeric_cells", {}).values())
        and not (destination.parent / _nonnumeric_name(int(candidate["member_index"]))).exists()
    ):
        return None
    record = dict(candidate)
    record["status"] = "reused" if prior is not None else "reused_without_prior_manifest"
    return record


def _check_member_year(frame: pd.DataFrame, year: int, archive: str, member: str) -> None:
    """Every hour in a workbook must start in the archive's year.

    Hour 24 of 31 December ends at 00:00 on 1 January of the next year, but starts at
    23:00 on 31 December, so it passes.
    """
    starts = frame["observation_start"].dropna()
    if starts.empty:
        if len(frame):
            raise ValueError(
                f"{archive} {member}: no timestamp is in the YYYYMMDDHH or 'YYYY-MM-DD HH' form; "
                "the workbook layout may have changed"
            )
        return
    first, last = starts.min(), starts.max()
    if first.year != year or last.year != year:
        raise ValueError(
            f"{archive} {member} holds hours starting {first} to {last}, outside {year}; the "
            "workbook may be filed under the wrong year"
        )


def _write_parquet(frame: pd.DataFrame, destination: Path, record: dict[str, Any]) -> None:
    table = pa.Table.from_pandas(frame, preserve_index=False)
    metadata = dict(table.schema.metadata or {})
    metadata[PART_RECORD_KEY] = json.dumps(record, ensure_ascii=False, sort_keys=True).encode()
    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_suffix(destination.suffix + ".part")
    pq.write_table(table.replace_schema_metadata(metadata), partial)
    partial.replace(destination)


def _build_part(
    archive: ZipFile,
    member: ZipInfo,
    temporary: str,
    *,
    year: int,
    member_index: int,
    archive_path: Path,
    source_hash: str,
    provisional: bool,
    provisional_source: str,
    destination: Path,
) -> dict[str, Any]:
    member_name = _member_name(member)
    try:
        extracted = Path(archive.extract(member, temporary))
        sheets = pd.read_excel(extracted, sheet_name=None)
    except BadZipFile as error:
        raise RuntimeError(
            f"{archive_path.name}: cannot read workbook {member_name}: {error}"
        ) from None
    extracted.unlink()
    # Every AirKorea workbook of 2001-2026 has one sheet. Reading only the first of several
    # would leave the other sheets' rows out without a trace, so another layout stops here.
    if len(sheets) != 1:
        raise ValueError(
            f"{archive_path.name}: workbook {member_name} has {len(sheets)} sheets "
            f"({', '.join(map(str, sheets))}), but the canonical step reads one sheet per "
            "workbook. Check the archive's layout before converting it."
        )
    raw = next(iter(sheets.values()))
    standardized = _standardize_member(
        raw,
        reporting_year=year,
        source_archive=archive_path.name,
        source_member=member_name,
        member_index=member_index,
        archive_sha256=source_hash,
        archive_provisional=provisional,
    )
    canonical = standardized.frame
    _check_member_year(canonical, year, archive_path.name, member_name)
    if standardized.datetime_unparsed:
        warnings.warn(
            f"{archive_path.name} {member_name}: {standardized.datetime_unparsed} row(s) have a "
            "timestamp in neither the YYYYMMDDHH nor the 'YYYY-MM-DD HH' form with hours "
            "01-24; their datetime is NaT and QC marks them invalid",
            stacklevel=3,
        )

    nonnumeric_path = destination.parent / _nonnumeric_name(member_index)
    timestamps = canonical["datetime"].dropna()
    record: dict[str, Any] = {
        "year": year,
        "member_index": member_index,
        "source_archive": archive_path.name,
        "source_member": member_name,
        "archive_sha256": source_hash,
        "archive_provisional": provisional,
        "provisional_source": provisional_source,
        "stage_version": CANONICAL_STAGE_VERSION,
        "schema_version": SCHEMA_VERSION,
        "rows": len(canonical),
        "datetime_min": timestamps.min().isoformat() if len(timestamps) else None,
        "datetime_max": timestamps.max().isoformat() if len(timestamps) else None,
        "datetime_unparsed": standardized.datetime_unparsed,
        "hour_00_rows": standardized.hour_00_rows,
        "pollutants_present": standardized.pollutants_present,
        "source_columns": standardized.source_columns,
        "source_unit_labels": standardized.source_unit_labels,
        "nonnumeric_cells": standardized.nonnumeric_cells,
        "nonnumeric_output": None,
        "built_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    if len(standardized.nonnumeric):
        nonnumeric_path.parent.mkdir(parents=True, exist_ok=True)
        partial = nonnumeric_path.with_suffix(nonnumeric_path.suffix + ".part")
        standardized.nonnumeric.to_parquet(partial, index=False)
        partial.replace(nonnumeric_path)
        record["nonnumeric_output"] = _portable_path(nonnumeric_path)
    else:
        nonnumeric_path.unlink(missing_ok=True)
    _write_parquet(canonical, destination, record)
    return record


def canonicalize_archives(
    *,
    archive_dir: Path = DEFAULT_ARCHIVE_DIR,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    years: set[int] | None = None,
    overwrite: bool = False,
) -> Path:
    """Convert annual ZIP members to one resumable, logical Parquet dataset.

    Existing parts are reused while their stage version, archive sha256 and provisional
    flag match and rebuilt otherwise (status ``rebuilt_stale``). ``overwrite`` rebuilds
    every part of the selected years. Each archive is hashed and checked against
    ``metadata.json``. A year without a metadata record is marked provisional, with a
    warning, so its rows never count as analysis-ready.
    """
    inventory = _archive_inventory(archive_dir, years)
    if not inventory:
        raise FileNotFoundError("No AirKorea annual ZIP archives matched the requested years")

    manifest_path = output_dir / MANIFEST_NAME
    existing_manifest = _load_manifest(manifest_path)
    records: dict[tuple[int, int], dict[str, Any]] = {
        (int(record["year"]), int(record["member_index"])): record
        for record in existing_manifest.get("parts", [])
    }
    removed_parts: list[dict[str, Any]] = list(existing_manifest.get("removed_parts", []))

    def save() -> Path:
        return _write_manifest(output_dir, archive_dir, list(records.values()), removed_parts)

    for year, archive_path, source_record in inventory:
        source_hash = file_sha256(archive_path)
        if source_record is None:
            provisional, provisional_source = True, "assumed_no_metadata"
            warnings.warn(
                f"No {METADATA_NAME} record for {archive_path.name}: its rows are marked "
                "archive_provisional=True and never count as analysis-ready. Run the scrape "
                f"step, or restore {METADATA_NAME} beside the archive, to record its provenance.",
                stacklevel=2,
            )
        else:
            recorded = source_record.get("sha256")
            if recorded and recorded != source_hash:
                raise RuntimeError(
                    f"{archive_path.name} does not match the sha256 recorded in {METADATA_NAME} "
                    f"(recorded {str(recorded)[:12]}..., on disk {source_hash[:12]}...); the "
                    "archive changed after it was downloaded"
                )
            provisional = bool(source_record.get("provisional", True))
            provisional_source = "metadata"
        expected = {
            "stage_version": CANONICAL_STAGE_VERSION,
            "archive_sha256": source_hash,
            "archive_provisional": provisional,
        }

        try:
            with ZipFile(archive_path) as archive:
                files = [member for member in archive.infolist() if not member.is_dir()]
                members = [member for member in files if member.filename.lower().endswith(".xlsx")]
                if not members:
                    raise ValueError(f"No XLSX workbooks found in {archive_path}")
                # Every AirKorea archive of 2001-2026 holds only XLSX workbooks. Skipping
                # another file would leave its rows out without a trace, so it stops here.
                others = [_member_name(member) for member in files if member not in members]
                if others:
                    raise ValueError(
                        f"{archive_path.name} holds files that are not XLSX workbooks "
                        f"({', '.join(others)}), which the canonical step cannot read. "
                        "Check the archive's layout before converting it."
                    )

                year_dir = output_dir / f"year={year}"
                removed_parts.extend(_remove_extra_parts(year_dir, year, len(members), records))
                with TemporaryDirectory(prefix=f"airkorea_canonical_{year}_") as temporary:
                    for member_index, member in enumerate(members):
                        destination = year_dir / _part_name(member_index)
                        status = "written"
                        if destination.exists():
                            if overwrite:
                                status = "rebuilt_overwrite"
                            else:
                                reused = _reusable_record(
                                    destination, records.get((year, member_index)), expected
                                )
                                if reused is not None:
                                    reused["output"] = _portable_path(destination)
                                    reused["provisional_source"] = provisional_source
                                    if reused.get("nonnumeric_output"):
                                        reused["nonnumeric_output"] = _portable_path(
                                            year_dir / _nonnumeric_name(member_index)
                                        )
                                    records[(year, member_index)] = reused
                                    continue
                                status = "rebuilt_stale"
                        record = _build_part(
                            archive,
                            member,
                            temporary,
                            year=year,
                            member_index=member_index,
                            archive_path=archive_path,
                            source_hash=source_hash,
                            provisional=provisional,
                            provisional_source=provisional_source,
                            destination=destination,
                        )
                        record["output"] = _portable_path(destination)
                        record["status"] = status
                        records[(year, member_index)] = record
                        save()
        except BadZipFile as error:
            raise RuntimeError(
                f"{archive_path.name} is not a readable ZIP archive: {error}"
            ) from None

    return save()
