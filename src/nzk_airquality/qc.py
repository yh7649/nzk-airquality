"""The clean step: one hourly QC partition per (year, pollutant).

``value_analysis`` is ``value_raw`` masked only where the value is invalid (blank,
NaN or sentinel, an unparseable time, negative, a missing monitor id, or conflicting
duplicates) or where a PM instrument is stuck. Every other QC result is a qualifier flag
that is recorded and counted but never masks. ``value_raw`` is never modified, and every
source row is kept. The rules and their thresholds are in ``qc_rules`` and
``config/qc.yaml``.

QC reads only the canonical table, with no coordinates, attributes table or meteorology,
so fixing the station crosswalk cannot change a QC result. The random-forest residual model
and the spatial confirmation step were removed in 0.2.0.

Reuse. Each partition record holds ``stage_version`` (``QC_STAGE_VERSION``) and an
``inputs_fingerprint`` over that year's canonical parts and the QC rules. A partition is
reused only when both match. Otherwise it is rebuilt without ``--overwrite``, which only
forces a rebuild of the selected partitions. Partitions outside the selected years and
pollutants are never touched. A record's ``status`` is one of ``written`` (new),
``reused``, ``rebuilt_stale`` (inputs, rules or stage version changed, or the file was
missing) or ``rebuilt_forced`` (``overwrite=True`` on a partition that was current), as
set by the latest run that selected it.

Because runs can select different years, one QC directory can hold partitions built with
different rules. The manifest's top-level ``config``, ``config_sha256``, ``rules`` and
``rules_sha256`` are those of the latest run (``latest_run`` names the years and
pollutants it selected). Each partition's ``rules_sha256`` names the rules that built it,
``rules_by_sha256`` maps every such checksum to its rules, and
``partitions_with_other_rules`` lists the partitions the latest run's rules did not build,
so a reader can refuse or report a mixed set.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import yaml

from nzk_airquality.canonical import (
    DEFAULT_OUTPUT_DIR as DEFAULT_CANONICAL_DIR,
)
from nzk_airquality.canonical import (
    POLLUTANT_UNITS,
    POLLUTANTS,
    _resolve_path,
    load_canonical_manifest,
)
from nzk_airquality.config.paths import (
    AIRKOREA_PROCESSED_DIR,
    DEFAULT_QC_CONFIG,
    PACKAGE_ROOT,
    WORKSPACE_ROOT,
)
from nzk_airquality.provenance import producer
from nzk_airquality.qc_rules import (
    FLAG_COLUMNS,
    FLAG_LABELS,
    HARD_INVALID_FLAGS,
    REVIEW_FLAGS,
    RuleConfig,
    apply_rule_flags,
)
from nzk_airquality.scrape.archives import file_sha256

DEFAULT_FINAL_QC_DIR = AIRKOREA_PROCESSED_DIR / "hourly_qc"
DEFAULT_CONFIG = DEFAULT_QC_CONFIG

# Bump whenever this step's output values can change, so stale partitions rebuild.
# 1: rules, random forest and spatial confirmation (0.1.0). 2: invalid-value and stuck
# masks with review flags, keyed on observation_start (0.2.0 development). 3: a run held
# at or above the upper-range floor is no longer masked as stuck (0.2.0). 4: monitor_id
# renamed station_id (0.3.0). 5: PM10 spikes and dropouts are no longer checked against
# PM2.5 (aq-Q5).
QC_STAGE_VERSION = 5

MASKING_STATEMENT = (
    "value_analysis masks invalid values (missing or sentinel, unparseable time, "
    "negative, missing monitor id, conflicting duplicates) and stuck PM instruments only; "
    "every other QC result is a flag"
)

# qc_status, from the strongest result down.
QC_STATUSES = ("pass", "review", "stuck_instrument", "invalid")

# Canonical columns the clean step reads, besides the pollutant and its partner.
LOAD_COLUMNS = [
    "source_record_id",
    "reporting_year",
    "station_id",
    "datetime",
    "observation_start",
    "measurement_datetime_raw",
    "archive_provisional",
]

OUTPUT_COLUMNS = [
    "source_record_id",
    "reporting_year",
    "station_id",
    "datetime",
    "observation_start",
    "measurement_datetime_raw",
    "pollutant",
    "unit",
    "value_raw",
    "value_analysis",
    "archive_provisional",
    "qc_status",
    "qc_flags",
    *FLAG_COLUMNS,
    "run_hours",
]

PARTITION_FILE = "air_quality_hourly_qc.parquet"


@dataclass(frozen=True)
class QCConfig:
    """The ``rules`` section of the QC config (``aggregation`` is read by aggregation)."""

    rules: RuleConfig = field(default_factory=RuleConfig)

    @classmethod
    def from_yaml(cls, path: Path = DEFAULT_CONFIG) -> QCConfig:
        settings = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        removed = [section for section in ("model", "spatial") if section in settings]
        if removed:
            raise ValueError(
                f"{Path(path).name} has a {' and '.join(removed)} section, but the "
                "random-forest and spatial QC were removed in 0.2.0; delete it and set "
                "the rules section from the packaged config/qc.yaml"
            )
        return cls(rules=RuleConfig.from_mapping(settings.get("rules") or {}))


def _portable_path(path: Path) -> str:
    resolved = path.resolve()
    try:
        return str(resolved.relative_to(WORKSPACE_ROOT))
    except ValueError:
        return str(resolved)


def _config_label(path: Path) -> str:
    """Name the config without a machine path: the packaged one by its package path."""
    resolved = Path(path).resolve()
    try:
        return f"package:nzk_airquality/{resolved.relative_to(PACKAGE_ROOT).as_posix()}"
    except ValueError:
        pass
    try:
        return str(resolved.relative_to(WORKSPACE_ROOT))
    except ValueError:
        return resolved.name


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(path.suffix + ".part")
    partial.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    partial.replace(path)


def _max_rss_mb() -> float | None:
    """This process's peak resident memory so far, in MiB (None where not measurable)."""
    try:
        import resource
    except ImportError:  # pragma: no cover - Windows
        return None
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes, Linux kibibytes.
    return round(peak / (2**20 if sys.platform == "darwin" else 2**10), 1)


def inputs_fingerprint(canonical_parts: list[dict[str, Any]], year: int, rules: RuleConfig) -> str:
    """sha256 over that year's canonical part records, the QC rules and QC_STAGE_VERSION.

    Each part contributes what determines its content: member index, archive sha256,
    canonical stage version and archive_provisional, plus its row count. The canonical
    step rebuilds a part when archive_provisional changes while the archive bytes stay
    the same (for example when metadata.json is restored for a year that was marked
    provisional for lack of a record), and QC copies that column into every row, so the
    QC partition must be rebuilt too.
    """
    parts = sorted(
        (
            {
                "member_index": int(record["member_index"]),
                "archive_sha256": record.get("archive_sha256"),
                "archive_provisional": record.get("archive_provisional"),
                "rows": int(record["rows"]),
                "stage_version": record.get("stage_version"),
            }
            for record in canonical_parts
            if int(record["year"]) == year
        ),
        key=lambda part: part["member_index"],
    )
    payload = {
        "canonical_parts": parts,
        "rules": rules.as_dict(),
        "qc_stage_version": QC_STAGE_VERSION,
    }
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()
    return sha256(encoded).hexdigest()


def _selected_source_parts(
    manifest: dict[str, Any],
    year: int,
    pollutant: str,
) -> list[dict[str, Any]]:
    return [
        record
        for record in manifest.get("parts", [])
        if int(record["year"]) == year and pollutant in set(record.get("pollutants_present", []))
    ]


def load_canonical_pollutant(
    canonical_manifest: dict[str, Any],
    *,
    year: int,
    pollutant: str,
    partner: str | None = None,
) -> pd.DataFrame:
    """Read one pollutant-year from the canonical parts that reported the pollutant.

    Only the columns QC needs are read. ``partner`` (PM10 for PM2.5, PM2.5 for PM10) is
    read from the same rows as ``partner_value_raw``: it is the other PM size fraction at
    the same station and hour, by construction.
    """
    records = _selected_source_parts(canonical_manifest, year, pollutant)
    if not records:
        raise ValueError(f"AirKorea source has no {pollutant} records for {year}")
    frames: list[pd.DataFrame] = []
    for record in sorted(records, key=lambda item: int(item["member_index"])):
        path = _resolve_path(str(record["output"]))
        available = set(pq.read_schema(path).names)
        if "observation_start" not in available:
            raise ValueError(
                f"Canonical part {path.name} for {year} has no observation_start column: it "
                "was built before canonical schema 1.1.0. Rebuild the canonical step "
                "(make canonicalize, or nzk-airquality build) before running QC."
            )
        columns = [*LOAD_COLUMNS, pollutant]
        renames = {pollutant: "value_raw"}
        if partner is not None:
            columns.append(partner)
            renames[partner] = "partner_value_raw"
        frame = pd.read_parquet(path, columns=columns).rename(columns=renames)
        frames.append(frame)
    data = pd.concat(frames, ignore_index=True)
    data["pollutant"] = pollutant
    data["unit"] = POLLUTANT_UNITS[pollutant]
    return data


def _labels(codes: np.ndarray, names: list[str], index: pd.Index) -> pd.Series:
    """Strings from small integer codes without building a Python string per row."""
    return pd.Series(pd.Categorical.from_codes(codes, categories=names), index=index).astype("str")


def _qc_flag_text(flags: pd.DataFrame) -> pd.Series:
    """Pipe-joined names of the set flags, in FLAG_COLUMNS order ('' when none is set)."""
    bits = np.zeros(len(flags), dtype="int64")
    for position, column in enumerate(FLAG_COLUMNS):
        bits |= flags[column].to_numpy(dtype=bool).astype("int64") << position
    combinations, codes = np.unique(bits, return_inverse=True)
    names = [
        "|".join(
            FLAG_LABELS[column]
            for position, column in enumerate(FLAG_COLUMNS)
            if (int(combination) >> position) & 1
        )
        for combination in combinations
    ]
    return _labels(codes, names, flags.index)


def finalize_qc(data: pd.DataFrame) -> pd.DataFrame:
    """Add qc_status, qc_flags and value_analysis to a frame holding every flag column.

    qc_status is 'invalid' for invalid rows, else 'stuck_instrument' for flag_stuck,
    else 'review' when any qualifier flag is set, else 'pass'. value_analysis is value_raw
    masked for 'invalid' and 'stuck_instrument' only. ``data`` is not modified.
    """
    absent = {"value_raw", *FLAG_COLUMNS}.difference(data.columns)
    if absent:
        raise ValueError(f"QC finalization is missing columns: {sorted(absent)}")
    hard_invalid = data[list(HARD_INVALID_FLAGS)].to_numpy(dtype=bool).any(axis=1)
    stuck = data["flag_stuck"].to_numpy(dtype=bool)
    review = data[list(REVIEW_FLAGS)].to_numpy(dtype=bool).any(axis=1)
    status = np.where(hard_invalid, 3, np.where(stuck, 2, np.where(review, 1, 0)))
    result = data.copy(deep=False)
    result["value_analysis"] = data["value_raw"].mask(hard_invalid | stuck)
    result["qc_status"] = _labels(status, list(QC_STATUSES), data.index)
    result["qc_flags"] = _qc_flag_text(data)
    return result


def qc_pollutant_frame(data: pd.DataFrame, rules: RuleConfig | None = None) -> pd.DataFrame:
    """Run every rule on one loaded pollutant-year and return the hourly QC table.

    ``data`` is what ``load_canonical_pollutant`` returns. The result has
    ``OUTPUT_COLUMNS``, one row per input row in the same order, and the input's
    ``value_raw`` unchanged.
    """
    flags = apply_rule_flags(data, rules or RuleConfig())
    finalized = finalize_qc(pd.concat([data, flags], axis=1))
    output = finalized[OUTPUT_COLUMNS]
    if len(output) != len(data):
        raise RuntimeError("Hourly QC changed the number of source rows")
    if not output["value_raw"].equals(data["value_raw"]):
        raise RuntimeError("Hourly QC changed value_raw")
    return output


def _partition_path(output_dir: Path, year: int, pollutant: str) -> Path:
    return output_dir / f"year={year}" / f"pollutant={pollutant}" / PARTITION_FILE


def _partition_record(
    output: pd.DataFrame,
    *,
    year: int,
    pollutant: str,
    destination: Path,
    fingerprint: str,
    rules_sha256: str,
    built_by: dict[str, object],
    status: str,
) -> dict[str, Any]:
    times = output["datetime"].dropna()
    return {
        "year": year,
        "pollutant": pollutant,
        "unit": POLLUTANT_UNITS[pollutant],
        "output": _portable_path(destination),
        "rows": len(output),
        "monitors": int(output["station_id"].nunique()),
        "datetime_min": times.min().isoformat() if len(times) else None,
        "datetime_max": times.max().isoformat() if len(times) else None,
        "qc_status_counts": {
            str(name): int(count) for name, count in output["qc_status"].value_counts().items()
        },
        "flag_counts": {column: int(output[column].sum()) for column in FLAG_COLUMNS},
        "stage_version": QC_STAGE_VERSION,
        "rules_sha256": rules_sha256,
        "inputs_fingerprint": fingerprint,
        "producer": built_by,
        "max_rss_mb": _max_rss_mb(),
        "status": status,
    }


def _known_rules(prior_manifest: dict[str, Any], rules: RuleConfig) -> dict[str, Any]:
    """Rules by checksum: those an earlier manifest recorded, and the current ones."""
    known: dict[str, Any] = dict(prior_manifest.get("rules_by_sha256") or {})
    prior_sha = prior_manifest.get("rules_sha256")
    if prior_sha and isinstance(prior_manifest.get("rules"), dict):
        known.setdefault(str(prior_sha), prior_manifest["rules"])
    known[rules.sha256()] = rules.as_dict()
    return known


def _clean_manifest_payload(
    *,
    output_dir: Path,
    config_path: Path,
    rules: RuleConfig,
    known_rules: dict[str, Any],
    records: list[dict[str, Any]],
    removed: list[dict[str, Any]],
    selected_years: list[int],
    selected_pollutants: list[str],
) -> dict[str, Any]:
    records = sorted(records, key=lambda item: (int(item["year"]), str(item["pollutant"])))
    rules_sha256 = rules.sha256()
    # Partitions kept from earlier runs may carry other rules (or none, from 0.1.0).
    used = sorted(
        {str(record["rules_sha256"]) for record in records if record.get("rules_sha256")}
    )
    other_rules = [
        {
            "year": int(record["year"]),
            "pollutant": str(record["pollutant"]),
            "rules_sha256": record.get("rules_sha256"),
        }
        for record in records
        if record.get("rules_sha256") != rules_sha256
    ]
    payload: dict[str, Any] = {
        "dataset": (
            "AirKorea hourly QC: invalid-value and stuck-instrument masks, qualifier flags"
        ),
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "storage": "partitioned_parquet",
        "partition_columns": ["year", "pollutant"],
        "output_directory": _portable_path(output_dir),
        "stage_version": QC_STAGE_VERSION,
        "masking": MASKING_STATEMENT,
        # config, config_sha256, rules and rules_sha256 are the latest run's.
        "latest_run": {
            "years": [int(year) for year in selected_years],
            "pollutants": list(selected_pollutants),
        },
        "config": _config_label(config_path),
        "config_sha256": file_sha256(config_path),
        "rules": rules.as_dict(),
        "rules_sha256": rules_sha256,
        "rules_by_sha256": {sha: known_rules[sha] for sha in used if sha in known_rules},
        "partitions_with_other_rules": other_rules,
        "partitions": records,
        "total_rows": sum(int(record["rows"]) for record in records),
    }
    if removed:
        payload["removed_partitions"] = removed
    return payload


def clean_qc_partitions(
    *,
    canonical_dir: Path = DEFAULT_CANONICAL_DIR,
    output_dir: Path = DEFAULT_FINAL_QC_DIR,
    config_path: Path = DEFAULT_CONFIG,
    years: set[int] | None = None,
    pollutants: set[str] | None = None,
    overwrite: bool = False,
) -> Path:
    """Build, reuse or rebuild the hourly QC partition of each selected year and pollutant.

    A partition is reused only when its record's stage_version and inputs_fingerprint
    match. Otherwise it is rebuilt automatically. ``overwrite=True`` forces the selected
    partitions. Partitions of other years and pollutants are left as they are. A selected
    pollutant-year that the canonical table no longer reports loses its derived partition
    (listed under ``removed_partitions``).
    """
    manifest = load_canonical_manifest(canonical_dir)
    source_parts = manifest.get("parts", [])
    rules = QCConfig.from_yaml(config_path).rules
    rules_sha256 = rules.sha256()
    selected_years = sorted(
        years if years is not None else {int(record["year"]) for record in source_parts}
    )
    selected_pollutants = sorted(pollutants if pollutants is not None else set(POLLUTANTS))
    unknown = set(selected_pollutants).difference(POLLUTANTS)
    if unknown:
        raise ValueError(f"Unknown AirKorea pollutants: {sorted(unknown)}")

    manifest_path = output_dir / "manifest.json"
    prior_manifest = (
        json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    )
    records = {
        (int(record["year"]), str(record["pollutant"])): record
        for record in prior_manifest.get("partitions", [])
    }
    known_rules = _known_rules(prior_manifest, rules)
    removed: list[dict[str, Any]] = []
    built_by: dict[str, object] | None = None

    def write_manifest() -> None:
        _atomic_json(
            manifest_path,
            _clean_manifest_payload(
                output_dir=output_dir,
                config_path=config_path,
                rules=rules,
                known_rules=known_rules,
                records=list(records.values()),
                removed=removed,
                selected_years=selected_years,
                selected_pollutants=selected_pollutants,
            ),
        )

    for year in selected_years:
        fingerprint = inputs_fingerprint(source_parts, year, rules)
        for pollutant in selected_pollutants:
            key = (year, pollutant)
            destination = _partition_path(output_dir, year, pollutant)
            prior = records.get(key)
            if not _selected_source_parts(manifest, year, pollutant):
                if prior is not None or destination.exists():
                    # Derived output whose source no longer reports this pollutant-year.
                    destination.unlink(missing_ok=True)
                    records.pop(key, None)
                    removed.append({"year": year, "pollutant": pollutant})
                continue
            current = (
                prior is not None
                and destination.exists()
                and prior.get("stage_version") == QC_STAGE_VERSION
                and prior.get("inputs_fingerprint") == fingerprint
            )
            if current and not overwrite:
                prior["status"] = "reused"
                continue
            if prior is None and not destination.exists():
                status = "written"
            elif current:
                status = "rebuilt_forced"
            else:
                status = "rebuilt_stale"

            if built_by is None:
                built_by = producer()
            data = load_canonical_pollutant(
                manifest, year=year, pollutant=pollutant, partner=rules.partner(pollutant)
            )
            output = qc_pollutant_frame(data, rules)
            del data
            destination.parent.mkdir(parents=True, exist_ok=True)
            partial = destination.with_suffix(".parquet.part")
            output.to_parquet(partial, index=False)
            partial.replace(destination)
            records[key] = _partition_record(
                output,
                year=year,
                pollutant=pollutant,
                destination=destination,
                fingerprint=fingerprint,
                rules_sha256=rules_sha256,
                built_by=built_by,
                status=status,
            )
            del output
            write_manifest()

    write_manifest()
    return manifest_path
