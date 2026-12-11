from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
import yaml

from nzk_airquality.aggregation import AGGREGATE_STAGE_VERSION, aggregate_qc_partitions
from nzk_airquality.attributes import ATTRIBUTES_STAGE_VERSION
from nzk_airquality.canonical import CANONICAL_STAGE_VERSION
from nzk_airquality.handover import (
    CONTRACT_COMPLETENESS,
    MASKING,
    REQUIRED_COLUMNS,
    SCHEMA,
    HandoverError,
    export_handover,
    handover_table,
)
from nzk_airquality.qc import DEFAULT_CONFIG, QC_STAGE_VERSION, QCConfig
from nzk_airquality.scrape.archives import SOURCE_PAGE_URL, file_sha256
from nzk_airquality.scrape.stations import SOURCE_PAGE as REGISTRY_PAGE_URL

PRODUCER = {
    "package": "nzk-airquality",
    "version": "0.2.0",
    "commit": "c" * 40,
    "uncommitted_changes": False,
    "source": "nzk-airquality",
}
# APHIAM's citation fields (APHIAM docs/schemas/README.md, aphiam.citations.FIELDS).
CITATION_FIELDS = {"title", "authors", "year", "source", "doi", "url", "type"}


def _annual() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "reporting_year": pd.Series([2024, 2024, 2024], dtype="Int64"),
            "station_id": pd.Series(["B", "A", "C"], dtype="string"),
            "pollutant": ["PM25", "PM25", "PM10"],
            "unit": ["ug/m3", "ug/m3", "ug/m3"],
            "annual_mean": [18.0, None, 40.0],
            "analysis_ready": [True, False, True],
            "latitude": [37.5, 37.6, None],
            "longitude": [127.0, 127.1, None],
            "valid_quarters": [4, 2, 4],
            "aggregation_method": ["mean_of_4_valid_quarterly_means"] * 3,
        }
    )


def _with_provenance(
    folder: Path,
    annual: pd.DataFrame,
    *,
    completeness: dict | None = None,
    partition_completeness: dict | None = None,
) -> Path:
    """Write the annual table and a sidecar like the aggregate stage's."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "annual.parquet"
    annual.to_parquet(path, index=False)
    rule = dict(completeness or CONTRACT_COMPLETENESS)
    keys = sorted(
        {
            (int(year), str(name))
            for year, name in zip(annual["reporting_year"], annual["pollutant"])
        }
    )
    sidecar = {
        "table": {"sha256": file_sha256(path)},
        "producer": PRODUCER,
        "config_sha256": "f" * 64,
        "completeness_rule": rule,
        "qc": {"rules_by_sha256": {"r" * 64: {"spike_ratio": 3.0}}},
        "attributes": {
            "stage_version": 2,
            "producer": PRODUCER,
            "registry": {
                "file": "airkorea_station_registry_current.csv",
                "sha256": "a" * 64,
                "retrieved_at_utc": "2026-07-01T00:53:58+00:00",
                "rows": 673,
            },
            "historical_stations": None,
        },
        "dust_days": None,
        "partitions": [
            {
                "year": year,
                "pollutant": pollutant,
                "stage_version": 2,
                "aggregation": {**(partition_completeness or rule), "annual_means": True},
                "qc_partition": {
                    "stage_version": 2,
                    "rules_sha256": "r" * 64,
                    "producer": PRODUCER,
                    "rows": 10,
                    "qc_status_counts": {"pass": 10},
                    "flag_counts": {"flag_spike": 1},
                },
                "archive": {
                    "year": year,
                    "file": f"airkorea_hourly_finalized_{year}.zip",
                    "sha256": "b" * 64,
                    "provisional": False,
                    "provisional_source": "metadata",
                    "downloaded_at_utc": "2026-07-01T01:02:03+00:00",
                    "url": f"https://www.airkorea.or.kr/jfile/readDownloadFile.do?year={year}",
                    "canonical_stage_version": 2,
                },
                "producer": PRODUCER,
            }
            for year, pollutant in keys
        ],
    }
    path.with_suffix(".json").write_text(json.dumps(sidecar), encoding="utf-8")
    return path


def _manifest(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def test_handover_table_puts_required_columns_first_and_keeps_provenance() -> None:
    table = handover_table(_annual())

    assert table.columns[: len(REQUIRED_COLUMNS)].tolist() == REQUIRED_COLUMNS
    assert {"valid_quarters", "aggregation_method"}.issubset(table.columns)
    assert table["year"].dtype == "int64"
    assert table["station_id"].tolist() == ["C", "A", "B"]


def test_handover_table_rejects_missing_columns_and_repeated_keys() -> None:
    with pytest.raises(HandoverError, match="latitude"):
        handover_table(_annual().drop(columns="latitude"))
    repeated = pd.concat([_annual(), _annual().iloc[[0]]], ignore_index=True)
    with pytest.raises(HandoverError, match="repeats"):
        handover_table(repeated)


def test_export_handover_writes_manifest_that_describes_the_table(tmp_path: Path) -> None:
    annual_path = _with_provenance(tmp_path, _annual())

    manifest_path = export_handover(annual_path=annual_path, output_dir=tmp_path / "out")

    manifest = _manifest(manifest_path)
    table_path = manifest_path.parent / manifest["table"]["path"]
    assert manifest["schema"] == SCHEMA == "aphiam/airquality-obs/2"
    assert manifest["producer"]["package"] == "nzk-airquality"
    assert manifest["table"]["sha256"] == file_sha256(table_path)
    assert manifest["table"]["rows"] == 3
    assert manifest["pollutant_units"] == {"PM10": "ug/m3", "PM25": "ug/m3"}
    assert manifest["years"] == [2024]
    assert manifest["requested_years"] is None
    assert manifest["rows_analysis_ready"] == 2
    assert manifest["rows_located"] == 2
    assert manifest["rows_usable"] == 1
    assert manifest["source"]["url"] == SOURCE_PAGE_URL
    assert pd.read_parquet(table_path).columns.tolist()[:8] == REQUIRED_COLUMNS


def test_export_refuses_required_valid_quarters_3(tmp_path: Path, stage_chain) -> None:
    three = {**CONTRACT_COMPLETENESS, "required_valid_quarters": 3}
    looser = _with_provenance(tmp_path / "looser", _annual(), completeness=three)
    with pytest.raises(HandoverError, match="required_valid_quarters 3"):
        export_handover(annual_path=looser, output_dir=tmp_path / "out")
    # A partition built under the looser rule is refused even when the latest run is not.
    old = _with_provenance(tmp_path / "old", _annual(), partition_completeness=three)
    with pytest.raises(HandoverError, match="partition's aggregation"):
        export_handover(annual_path=old, output_dir=tmp_path / "out")

    # The whole chain: the aggregate stage accepts the setting, the handover does not.
    config = tmp_path / "three_quarters.yaml"
    settings = yaml.safe_load(DEFAULT_CONFIG.read_text(encoding="utf-8"))
    settings["aggregation"]["required_valid_quarters"] = 3
    config.write_text(yaml.safe_dump(settings), encoding="utf-8")
    kwargs = stage_chain(tmp_path / "chain", config_path=config)
    aggregate_qc_partitions(**kwargs)
    annual = pd.read_parquet(kwargs["annual_parquet_path"])
    assert annual["aggregation_method"].str.contains("requires_3_valid_quarters").all()
    with pytest.raises(HandoverError, match="completeness rule"):
        export_handover(annual_path=kwargs["annual_parquet_path"], output_dir=tmp_path / "out")
    assert not (tmp_path / "out" / "manifest.json").exists()


def test_export_refuses_unit_not_ugm3(tmp_path: Path) -> None:
    other_unit = _annual()
    other_unit.loc[0, "unit"] = "mg/m3"
    with pytest.raises(HandoverError, match="ug/m3"):
        export_handover(
            annual_path=_with_provenance(tmp_path / "unit", other_unit),
            output_dir=tmp_path / "out",
        )
    gas = _annual()
    gas.loc[2, ["pollutant", "unit"]] = ["O3", "ppm"]
    with pytest.raises(HandoverError, match="PM10 and PM25 only"):
        export_handover(
            annual_path=_with_provenance(tmp_path / "gas", gas), output_dir=tmp_path / "out"
        )
    with pytest.raises(HandoverError, match="PM10 and PM25 only"):
        export_handover(
            annual_path=_with_provenance(tmp_path / "ok", _annual()),
            output_dir=tmp_path / "out",
            pollutants={"O3"},
        )


def test_export_refuses_a_table_its_provenance_does_not_describe(tmp_path: Path) -> None:
    bare = tmp_path / "bare" / "annual.parquet"
    bare.parent.mkdir()
    _annual().to_parquet(bare, index=False)
    with pytest.raises(HandoverError, match="no provenance record"):
        export_handover(annual_path=bare, output_dir=tmp_path / "out")

    changed = _with_provenance(tmp_path / "changed", _annual())
    edited = _annual()
    edited.loc[0, "annual_mean"] = 99.0
    edited.to_parquet(changed, index=False)
    with pytest.raises(HandoverError, match="does not match"):
        export_handover(annual_path=changed, output_dir=tmp_path / "out")


def test_manifest_coverage_matches_table_counts_per_year_and_pollutant(tmp_path: Path) -> None:
    rows = []
    for year in (2005, 2021):
        for pollutant in ("PM10", "PM25"):
            for index in range(6):
                rows.append(
                    {
                        "reporting_year": year,
                        "station_id": f"{pollutant}-{index}",
                        "pollutant": pollutant,
                        "unit": "ug/m3",
                        "analysis_ready": index < 4 + (year == 2021),
                        "annual_mean": 20.0 if index < 4 + (year == 2021) else None,
                        "latitude": None if index in (0, 5) else 37.0,
                        "longitude": None if index in (0, 5) else 127.0,
                        "admin_region": [None, "KR-11", "KR-11", "KR-46", "KR-29", "KR-26"][index],
                        "station_type": "traffic" if index == 1 else "background",
                    }
                )
    annual = pd.DataFrame(rows).astype({"reporting_year": "Int64", "station_id": "string"})
    annual_path = _with_provenance(tmp_path, annual)

    everything = _manifest(export_handover(annual_path=annual_path, output_dir=tmp_path / "all"))
    table = handover_table(annual)
    located = table["latitude"].notna() & table["longitude"].notna()
    assert len(everything["coverage"]) == 4
    for entry in everything["coverage"]:
        part = table[(table["year"] == entry["year"]) & (table["pollutant"] == entry["pollutant"])]
        ready = part["analysis_ready"]
        here = located.loc[part.index]
        assert entry["rows"] == len(part)
        assert entry["analysis_ready"] == ready.sum()
        assert entry["located"] == here.sum()
        assert entry["usable"] == (ready & here).sum()
        assert entry["ready_unlocated"] == (ready & ~here).sum()
        assert entry["ready_unlocated_share"] == pytest.approx((ready & ~here).sum() / ready.sum())
        regions = entry["by_admin_region"]
        assert sum(item["ready"] for item in regions.values()) == entry["analysis_ready"]
        assert sum(item["located"] for item in regions.values()) == entry["usable"]
        assert regions["unknown"] == {"ready": 1, "located": 0}
        types = entry["by_station_type"]
        assert sum(item["ready"] for item in types.values()) == entry["analysis_ready"]
        assert types["traffic"] == {"ready": 1, "located": 1}
    assert everything["rows_usable"] == sum(entry["usable"] for entry in everything["coverage"])

    # The counts describe the requested scope only, not every year and pollutant.
    scoped = _manifest(
        export_handover(
            annual_path=annual_path,
            output_dir=tmp_path / "scoped",
            years={2021},
            pollutants={"PM25"},
        )
    )
    (entry,) = scoped["coverage"]
    assert (entry["year"], entry["pollutant"]) == (2021, "PM25")
    assert scoped["requested_years"] == [2021]
    assert scoped["requested_pollutants"] == ["PM25"]
    assert scoped["years"] == [2021]
    assert scoped["table"]["rows"] == 6
    assert scoped["rows_usable"] == entry["usable"] == 4
    assert entry["ready_unlocated"] == 1
    assert scoped["rows_analysis_ready"] == 5
    assert [item["year"] for item in scoped["inputs"]["archives"]] == [2021]
    assert [(item["year"], item["pollutant"]) for item in scoped["qc"]["flag_counts"]] == [
        (2021, "PM25")
    ]


def test_manifest_has_sources_citations_qc_inputs_completeness_rule_and_partition_producers(
    tmp_path: Path, stage_chain
) -> None:
    kwargs = stage_chain(tmp_path)
    aggregate_qc_partitions(**kwargs)

    manifest_path = export_handover(
        annual_path=kwargs["annual_parquet_path"],
        output_dir=tmp_path / "handover",
        years={2024},
        pollutants={"PM10", "PM25"},
    )

    manifest = _manifest(manifest_path)
    table = pd.read_parquet(manifest_path.parent / manifest["table"]["path"])
    assert manifest["requested_years"] == [2024]
    assert manifest["completeness_rule"] == CONTRACT_COMPLETENESS
    assert "4 valid quarters of 4" in manifest["annual_mean"]
    assert "75%" in manifest["annual_mean"]
    assert manifest["annual_mean_method"] == [
        "mean_of_4_valid_quarterly_means; daily_requires_75%_hours; "
        "quarter_requires_75%_days; requires_4_valid_quarters (40 CFR 50 App. N structure)"
    ]

    assert [source["url"] for source in manifest["sources"]] == [
        SOURCE_PAGE_URL,
        REGISTRY_PAGE_URL,
    ]
    citations = manifest["citations"]
    assert [citation["url"] for citation in citations] == [SOURCE_PAGE_URL, REGISTRY_PAGE_URL]
    for citation in citations:
        assert set(citation).issubset(CITATION_FIELDS)
        assert citation["title"] and citation["type"] == "dataset"
        assert all(isinstance(name, str) for name in citation["authors"])
        assert citation["year"] == 2026
    assert citations[0]["authors"] == ["National Institute of Environmental Research"]

    qc = manifest["qc"]
    rules = QCConfig.from_yaml(DEFAULT_CONFIG).rules
    assert qc["config_sha256"] == file_sha256(DEFAULT_CONFIG)
    assert qc["rules"] == rules.as_dict()
    assert qc["rules_sha256"] == rules.sha256()
    assert qc["stage_versions"] == {
        "canonical": CANONICAL_STAGE_VERSION,
        "attributes": ATTRIBUTES_STAGE_VERSION,
        "qc": QC_STAGE_VERSION,
        "aggregate": AGGREGATE_STAGE_VERSION,
    }
    assert qc["masking"] == MASKING
    counts = {(entry["year"], entry["pollutant"]): entry for entry in qc["flag_counts"]}
    assert set(counts) == {(2024, "PM10"), (2024, "PM25")}
    pm25 = table[table["pollutant"] == "PM25"]
    assert counts[(2024, "PM25")]["hours"]["hours_valid"] == pm25["hours_valid"].sum() == 96
    assert counts[(2024, "PM25")]["source_rows"] == 96
    assert counts[(2024, "PM25")]["qc_status_counts"] == {"pass": 96}

    inputs = manifest["inputs"]
    archive = kwargs["canonical_dir"].parent / "raw" / "airkorea_hourly_finalized_2024.zip"
    (record,) = inputs["archives"]
    assert record["year"] == 2024
    assert record["file"] == archive.name
    assert record["sha256"] == file_sha256(archive)
    assert record["provisional"] is False
    assert record["provisional_source"] == "metadata"
    assert record["downloaded_at_utc"].startswith("2026-07-01")
    assert record["url"].startswith("https://www.airkorea.or.kr/")
    registry = (
        kwargs["canonical_dir"].parent / "stations" / "airkorea_station_registry_current.csv"
    )
    assert inputs["registry"] == {
        "file": registry.name,
        "sha256": file_sha256(registry),
        "retrieved_at_utc": "2026-07-01T00:53:58+00:00",
        "rows": 2,
    }
    assert inputs["historical_stations"] is None
    assert inputs["dust_days"] is None

    producers = manifest["partition_producers"]
    assert producers
    built = [label for entry in producers for label in entry["built"]]
    assert {"qc 2024 PM25", "aggregate 2024 PM25", "attributes", "annual table"}.issubset(built)
    assert all(entry["package"] == "nzk-airquality" for entry in producers)

    coverage = {(entry["year"], entry["pollutant"]): entry for entry in manifest["coverage"]}
    assert coverage[(2024, "PM25")]["rows"] == 2
    assert coverage[(2024, "PM25")]["located"] == 2
    # Nothing in the manifest names a folder on this machine.
    assert str(tmp_path) not in manifest_path.read_text(encoding="utf-8")
