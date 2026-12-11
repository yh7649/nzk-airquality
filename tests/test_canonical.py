from __future__ import annotations

from io import BytesIO
import json
import os
from pathlib import Path
from zipfile import ZipFile, ZipInfo

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from nzk_airquality.canonical import (
    CANONICAL_STAGE_VERSION,
    CANONICAL_WIDE_COLUMNS,
    _parse_airkorea_datetime,
    _resolve_path,
    archived_years,
    canonicalize_archives,
    load_canonical_manifest,
    standardize_wide_frame,
)
from nzk_airquality.config.paths import WORKSPACE_ROOT
from nzk_airquality.scrape.archives import file_sha256


def _standardize(raw: pd.DataFrame, year: int = 2024) -> tuple[pd.DataFrame, list[str]]:
    return standardize_wide_frame(
        raw,
        reporting_year=year,
        source_archive=f"{year}.zip",
        source_member="member.xlsx",
        member_index=0,
        archive_sha256="a" * 64,
        archive_provisional=False,
    )


def _workbook(rows: list[dict[str, object]]) -> bytes:
    buffer = BytesIO()
    pd.DataFrame(rows).to_excel(buffer, index=False)
    return buffer.getvalue()


def _rows(year: int = 2024, value: object = 20.0, hours: int = 3) -> list[dict[str, object]]:
    return [
        {
            "지역": "서울",
            "망": "도시대기",
            "측정소코드": "111121",
            "측정소명": "중구",
            "측정일시": f"{year}0101{hour:02d}",
            "PM10": value,
            "주소": "주소 A",
        }
        for hour in range(1, hours + 1)
    ]


def _write_archive(
    archive_dir: Path,
    year: int,
    workbooks: dict[str, bytes],
    *,
    name: str | None = None,
    info: type[ZipInfo] = ZipInfo,
) -> Path:
    archive_dir.mkdir(parents=True, exist_ok=True)
    path = archive_dir / (name or f"airkorea_hourly_finalized_{year}.zip")
    with ZipFile(path, "w") as archive:
        for member, payload in workbooks.items():
            archive.writestr(info(member), payload)
    return path


def _write_metadata(archive_dir: Path, records: list[dict[str, object]]) -> None:
    payload = {"files": records}
    (archive_dir / "metadata.json").write_text(json.dumps(payload), encoding="utf-8")


def _record(path: Path, year: int, *, provisional: bool = False) -> dict[str, object]:
    return {
        "year": year,
        "file": path.name,
        "sha256": file_sha256(path),
        "provisional": provisional,
    }


# Moved from tests/test_workflow.py.
def test_canonical_wide_standardization_preserves_source_rows() -> None:
    raw = pd.DataFrame(
        {
            "지역": ["서울", "서울"],
            "망": ["도시대기", "도시대기"],
            "측정소코드": [111, 112],
            "측정소명": ["A", "B"],
            "측정일시": [2024010101, 2024010101],
            "PM2.5": [12.0, -999.0],
            "주소": ["주소 A", "주소 B"],
        }
    )
    result, pollutants = standardize_wide_frame(
        raw,
        reporting_year=2024,
        source_archive="2024.zip",
        source_member="january.xlsx",
        member_index=0,
        archive_sha256="a" * 64,
        archive_provisional=False,
    )

    assert len(result) == len(raw)
    assert result.columns.tolist() == CANONICAL_WIDE_COLUMNS
    assert pollutants == ["PM25"]
    assert result["PM25"].tolist() == [12.0, -999.0]
    assert result["source_record_id"].is_unique


# Moved from tests/test_workflow.py.
def test_canonical_wide_accepts_historical_data_tine_typo() -> None:
    raw = pd.DataFrame(
        {
            "측정소코드": [111],
            "DATA_TINE": [2004100101],
            "PM10": [42.0],
        }
    )
    result, pollutants = standardize_wide_frame(
        raw,
        reporting_year=2004,
        source_archive="2004.zip",
        source_member="2004-Q4.xlsx",
        member_index=3,
        archive_sha256="a" * 64,
        archive_provisional=False,
    )

    assert pollutants == ["PM10"]
    assert result.loc[0, "datetime"] == pd.Timestamp("2004-10-01 01:00:00")


def test_parse_2004_hour_24() -> None:
    raw = pd.DataFrame(
        {
            "측정소코드": ["111121", "111121", "111121"],
            # 2004 writes text 'YYYY-MM-DD HH', and every other year writes YYYYMMDDHH.
            "측정일시": ["2004-01-01 23", "2004-01-01 24", "2021123124"],
            "PM10": [40.0, 41.0, 42.0],
        }
    )

    result, _ = _standardize(raw, year=2004)

    assert result["datetime"].tolist() == [
        pd.Timestamp("2004-01-01 23:00"),
        pd.Timestamp("2004-01-02 00:00"),
        pd.Timestamp("2022-01-01 00:00"),
    ]
    assert result["observation_start"].tolist() == [
        pd.Timestamp("2004-01-01 22:00"),
        pd.Timestamp("2004-01-01 23:00"),
        pd.Timestamp("2021-12-31 23:00"),
    ]
    assert CANONICAL_WIDE_COLUMNS.index("observation_start") == (
        CANONICAL_WIDE_COLUMNS.index("datetime") + 1
    )
    # Anything outside the two forms, or an hour above 24, is NaT with no free-form guess.
    other = _parse_airkorea_datetime(pd.Series(["2021010125", "2021-01-01T01", "2004-1-1 01"]))
    assert other.isna().all()


def test_hour_00_raises_unknown_convention() -> None:
    for stamp in ("2021010100", "2004-01-01 00"):
        raw = pd.DataFrame({"측정소코드": ["1"], "측정일시": [stamp], "PM10": [1.0]})
        with pytest.raises(ValueError, match="hour 00"):
            _standardize(raw, year=int(stamp[:4]))


def test_pollutants_present_requires_values_not_just_column() -> None:
    raw = pd.DataFrame(
        {
            "측정소코드": ["1", "2"],
            "측정일시": ["2014010101", "2014010101"],
            "PM10": [30.0, -999.0],
            # 2014's workbooks carry a PM25 header over an empty column.
            "PM25": [None, None],
        }
    )

    _, pollutants = _standardize(raw, year=2014)

    assert pollutants == ["PM10"]


def test_unit_label_mismatch_raises() -> None:
    accepted = pd.DataFrame(
        {"측정소코드": ["1"], "측정일시": ["2024010101"], "PM10(㎍/㎥)": [30.0], "CO ppm": [0.4]}
    )
    result, pollutants = _standardize(accepted)
    assert pollutants == ["CO", "PM10"]
    assert result.loc[0, "PM10"] == 30.0

    for header in ("CO(ppb)", "PM10(mg/m3)"):
        raw = pd.DataFrame({"측정소코드": ["1"], "측정일시": ["2024010101"], header: [400.0]})
        with pytest.raises(ValueError, match="canonical table stores"):
            _standardize(raw)


def test_nonnumeric_cells_counted_and_written_with_source_text(tmp_path: Path) -> None:
    rows = _rows(hours=5)
    for row, value in zip(rows, [12, "점검", " ", "-", None]):
        row["PM10(㎍/㎥)"] = row.pop("PM10")
        row["PM10(㎍/㎥)"] = value
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": _workbook(rows)})
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])

    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=tmp_path / "canonical")

    part = load_canonical_manifest(tmp_path / "canonical")["parts"][0]
    assert part["nonnumeric_cells"] == {"PM10": 2}
    assert part["source_unit_labels"] == {"PM10": "μg/m3"}
    assert part["source_columns"] == [
        "지역",
        "망",
        "측정소코드",
        "측정소명",
        "측정일시",
        "주소",
        "PM10(㎍/㎥)",
    ]
    kept = pd.read_parquet(_resolve_path(part["nonnumeric_output"]))
    assert kept.columns.tolist() == ["source_record_id", "pollutant", "source_text"]
    assert kept["source_text"].tolist() == ["점검", "-"]
    assert kept["source_record_id"].tolist() == ["2024:00:3", "2024:00:5"]
    canonical = pd.read_parquet(_resolve_path(part["output"]))
    assert canonical["PM10"].isna().tolist() == [False, True, True, True, True]


def test_cp949_member_name_decoded_in_source_member(tmp_path: Path) -> None:
    class Cp949Name(ZipInfo):
        # AirKorea's ZIPs store Korean names as cp949 bytes without the UTF-8 flag.
        def _encodeFilenameFlags(self) -> tuple[bytes, int]:
            return self.filename.encode("cp949"), self.flag_bits & ~0x800

    archive = _write_archive(
        tmp_path / "raw", 2025, {"2025년 12월.xlsx": _workbook(_rows(2025))}, info=Cp949Name
    )
    with ZipFile(archive) as opened:
        assert opened.infolist()[0].filename == "2025│Γ 12┐∙.xlsx"
    _write_metadata(tmp_path / "raw", [_record(archive, 2025)])

    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=tmp_path / "canonical")

    part = load_canonical_manifest(tmp_path / "canonical")["parts"][0]
    assert part["source_member"] == "2025년 12월.xlsx"
    canonical = pd.read_parquet(_resolve_path(part["output"]))
    assert set(canonical["source_member"]) == {"2025년 12월.xlsx"}


def test_missing_metadata_marks_year_provisional_with_warning(tmp_path: Path) -> None:
    archive_dir = tmp_path / "raw"
    _write_archive(archive_dir, 2024, {"01.xlsx": _workbook(_rows())})

    with pytest.warns(UserWarning, match="No metadata.json record"):
        canonicalize_archives(archive_dir=archive_dir, output_dir=tmp_path / "canonical")

    part = load_canonical_manifest(tmp_path / "canonical")["parts"][0]
    assert part["archive_provisional"] is True
    assert part["provisional_source"] == "assumed_no_metadata"
    assert pd.read_parquet(_resolve_path(part["output"]))["archive_provisional"].all()

    # Once the record exists, the flag comes from it and the parts are rebuilt.
    _write_metadata(archive_dir, [_record(archive_dir / part["source_archive"], 2024)])
    canonicalize_archives(archive_dir=archive_dir, output_dir=tmp_path / "canonical")

    part = load_canonical_manifest(tmp_path / "canonical")["parts"][0]
    assert part["archive_provisional"] is False
    assert part["provisional_source"] == "metadata"
    assert part["status"] == "rebuilt_stale"
    assert not pd.read_parquet(_resolve_path(part["output"]))["archive_provisional"].any()


def test_canonical_rejects_archive_hash_differing_from_metadata(tmp_path: Path) -> None:
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": _workbook(_rows())})
    record = _record(archive, 2024)
    record["sha256"] = "0" * 64
    _write_metadata(tmp_path / "raw", [record])

    with pytest.raises(RuntimeError, match="does not match the sha256"):
        canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=tmp_path / "canonical")


def test_unreadable_archive_raises_runtime_error_naming_it(tmp_path: Path) -> None:
    archive_dir = tmp_path / "raw"
    archive_dir.mkdir()
    (archive_dir / "airkorea_hourly_finalized_2024.zip").write_bytes(b"not a zip")

    with pytest.warns(UserWarning), pytest.raises(RuntimeError, match="finalized_2024.zip"):
        canonicalize_archives(archive_dir=archive_dir, output_dir=tmp_path / "canonical")


def test_workbook_with_a_second_sheet_raises(tmp_path: Path) -> None:
    # Reading only the first sheet would leave the second one's stations out silently.
    buffer = BytesIO()
    with pd.ExcelWriter(buffer) as writer:
        pd.DataFrame(_rows()).to_excel(writer, sheet_name="Data", index=False)
        pd.DataFrame(_rows()).to_excel(writer, sheet_name="Data2", index=False)
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": buffer.getvalue()})
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])

    with pytest.raises(ValueError, match="01.xlsx has 2 sheets"):
        canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=tmp_path / "canonical")


def test_archive_with_a_file_that_is_not_xlsx_raises(tmp_path: Path) -> None:
    # Skipping the CSV would leave its stations out silently.
    archive = _write_archive(
        tmp_path / "raw",
        2024,
        {
            "01.xlsx": _workbook(_rows()),
            "02.csv": pd.DataFrame(_rows()).to_csv(index=False).encode(),
        },
    )
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])

    with pytest.raises(ValueError, match=r"not XLSX workbooks \(02.csv\)"):
        canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=tmp_path / "canonical")


def test_workbook_hours_outside_archive_year_raise(tmp_path: Path) -> None:
    # Hour 24 of 31 December ends in the next year but starts in this one, so it passes.
    rows = _rows(2024)
    rows[-1]["측정일시"] = "2024123124"
    archive = _write_archive(tmp_path / "ok", 2024, {"12.xlsx": _workbook(rows)})
    _write_metadata(tmp_path / "ok", [_record(archive, 2024)])
    canonicalize_archives(archive_dir=tmp_path / "ok", output_dir=tmp_path / "ok_canonical")

    archive = _write_archive(tmp_path / "bad", 2024, {"01.xlsx": _workbook(_rows(2023))})
    _write_metadata(tmp_path / "bad", [_record(archive, 2024)])
    with pytest.raises(ValueError, match="outside 2024"):
        canonicalize_archives(archive_dir=tmp_path / "bad", output_dir=tmp_path / "bad_canonical")


def test_relative_canonical_dir_outside_workspace_round_trips(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert not tmp_path.resolve().is_relative_to(WORKSPACE_ROOT)
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": _workbook(_rows())})
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])
    monkeypatch.chdir(tmp_path)

    canonicalize_archives(archive_dir=Path("raw"), output_dir=Path("canonical"))

    # The next stage may run from anywhere, so the recorded path must still find the part.
    monkeypatch.chdir(WORKSPACE_ROOT)
    manifest = load_canonical_manifest(tmp_path / "canonical")
    output = _resolve_path(manifest["parts"][0]["output"])
    assert output == (tmp_path / "canonical" / "year=2024" / "part-0000.parquet").resolve()
    assert len(pd.read_parquet(output)) == 3


def test_only_metadata_listed_archives_are_canonicalized_and_two_per_year_raises(
    tmp_path: Path,
) -> None:
    archive_dir = tmp_path / "raw"
    listed = _write_archive(archive_dir, 2024, {"01.xlsx": _workbook(_rows())})
    _write_metadata(archive_dir, [_record(listed, 2024)])
    # None of these may be read: a versioned copy, an unrelated ZIP, and a superseded file.
    other = {"01.xlsx": _workbook(_rows(2023))}
    _write_archive(archive_dir, 2023, other, name="airkorea_hourly_finalized_2023_ab12cd34.zip")
    _write_archive(archive_dir, 2023, other, name="stations_2023.zip")
    _write_archive(
        archive_dir / "superseded", 2024, other, name="airkorea_hourly_finalized_2024.zip"
    )

    canonicalize_archives(archive_dir=archive_dir, output_dir=tmp_path / "canonical")

    manifest = load_canonical_manifest(tmp_path / "canonical")
    assert manifest["years"] == [2024]
    assert {part["source_archive"] for part in manifest["parts"]} == {listed.name}

    # A second archive recorded for the same year is ambiguous.
    custom = _write_archive(archive_dir, 2024, {"01.xlsx": _workbook(_rows())}, name="custom.zip")
    _write_metadata(archive_dir, [_record(listed, 2024), _record(custom, 2024)])
    with pytest.raises(RuntimeError, match="Two archives map to 2024"):
        canonicalize_archives(archive_dir=archive_dir, output_dir=tmp_path / "canonical")
    _write_metadata(archive_dir, [_record(custom, 2024)])
    with pytest.raises(RuntimeError, match="Two archives map to 2024"):
        canonicalize_archives(archive_dir=archive_dir, output_dir=tmp_path / "canonical")


def test_stale_stage_version_part_rebuilt_without_overwrite(tmp_path: Path) -> None:
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": _workbook(_rows())})
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])
    canonical_dir = tmp_path / "canonical"
    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=canonical_dir)
    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=canonical_dir)
    assert load_canonical_manifest(canonical_dir)["parts"][0]["status"] == "reused"

    # Pretend the part came from an older stage, and leave a part from a longer archive.
    manifest_path = canonical_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["parts"][0]["stage_version"] = CANONICAL_STAGE_VERSION - 1
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    extra = canonical_dir / "year=2024" / "part-0001.parquet"
    extra.write_bytes((canonical_dir / "year=2024" / "part-0000.parquet").read_bytes())

    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=canonical_dir)

    manifest = load_canonical_manifest(canonical_dir)
    assert [part["status"] for part in manifest["parts"]] == ["rebuilt_stale"]
    assert manifest["parts"][0]["stage_version"] == CANONICAL_STAGE_VERSION
    assert not extra.exists()
    assert [Path(item["output"]).name for item in manifest["removed_parts"]] == [extra.name]


def test_part_without_manifest_is_checked_against_the_archive(tmp_path: Path) -> None:
    archive_dir = tmp_path / "raw"
    canonical_dir = tmp_path / "canonical"
    archive = _write_archive(archive_dir, 2024, {"01.xlsx": _workbook(_rows(value=10.0))})
    _write_metadata(archive_dir, [_record(archive, 2024)])
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)

    # Lost manifest, same archive: the part's own record and hash column allow reuse.
    os.remove(canonical_dir / "manifest.json")
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)
    part = load_canonical_manifest(canonical_dir)["parts"][0]
    assert part["status"] == "reused_without_prior_manifest"

    # Lost manifest and a reissued archive: the old part must not take the new hash.
    os.remove(canonical_dir / "manifest.json")
    archive = _write_archive(archive_dir, 2024, {"01.xlsx": _workbook(_rows(value=99.0))})
    _write_metadata(archive_dir, [_record(archive, 2024)])
    canonicalize_archives(archive_dir=archive_dir, output_dir=canonical_dir)

    part = load_canonical_manifest(canonical_dir)["parts"][0]
    assert part["status"] == "rebuilt_stale"
    stored = pq.read_table(_resolve_path(part["output"])).to_pandas()
    assert stored["PM10"].tolist() == [99.0, 99.0, 99.0]
    assert set(stored["archive_sha256"]) == {file_sha256(archive)} == {part["archive_sha256"]}


def test_part_whose_hash_column_differs_from_its_record_is_rebuilt(tmp_path: Path) -> None:
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": _workbook(_rows())})
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])
    canonical_dir = tmp_path / "canonical"
    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=canonical_dir)

    # The manifest and the part's embedded record still match the archive, but the rows
    # carry another archive's hash: the rows are what later stages read, so rebuild.
    part_path = canonical_dir / "year=2024" / "part-0000.parquet"
    table = pq.read_table(part_path)
    column = table.schema.get_field_index("archive_sha256")
    table = table.set_column(
        column, "archive_sha256", pa.array(["f" * 64] * table.num_rows, type=pa.string())
    )
    pq.write_table(table, part_path)

    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=canonical_dir)

    part = load_canonical_manifest(canonical_dir)["parts"][0]
    assert part["status"] == "rebuilt_stale"
    assert set(pd.read_parquet(part_path)["archive_sha256"]) == {file_sha256(archive)}


def test_datetime_unparsed_counts_unparseable_stamps(tmp_path: Path) -> None:
    rows = _rows(hours=4)
    rows[1]["측정일시"] = "2024-1-1 02"
    rows[2]["측정일시"] = "점검"
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": _workbook(rows)})
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])

    with pytest.warns(UserWarning, match="2 row\\(s\\) have a timestamp"):
        canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=tmp_path / "canonical")

    part = load_canonical_manifest(tmp_path / "canonical")["parts"][0]
    assert part["datetime_unparsed"] == 2
    assert part["hour_00_rows"] == 0
    canonical = pd.read_parquet(_resolve_path(part["output"]))
    assert canonical["datetime"].isna().tolist() == [False, True, True, False]
    assert canonical["measurement_datetime_raw"].tolist()[1:3] == ["2024-1-1 02", "점검"]


def test_rebuilt_part_drops_its_stale_nonnumeric_file(tmp_path: Path) -> None:
    rows = _rows()
    rows[0]["PM10"] = "점검"
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": _workbook(rows)})
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])
    canonical_dir = tmp_path / "canonical"
    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=canonical_dir)
    nonnumeric = canonical_dir / "year=2024" / "nonnumeric-0000.parquet"
    assert nonnumeric.exists()

    # A reissued archive with only numbers: the old list of text cells no longer applies.
    archive = _write_archive(tmp_path / "raw", 2024, {"01.xlsx": _workbook(_rows())})
    _write_metadata(tmp_path / "raw", [_record(archive, 2024)])
    canonicalize_archives(archive_dir=tmp_path / "raw", output_dir=canonical_dir)

    part = load_canonical_manifest(canonical_dir)["parts"][0]
    assert part["status"] == "rebuilt_stale"
    assert part["nonnumeric_cells"] == {"PM10": 0}
    assert part["nonnumeric_output"] is None
    assert not nonnumeric.exists()


def test_archived_years_skips_stray_zips_like_the_canonical_stage(tmp_path: Path) -> None:
    archive_dir = tmp_path / "raw"
    archive = _write_archive(archive_dir, 2021, {"01.xlsx": _workbook(_rows(2021))})
    _write_archive(
        archive_dir, 2021, {"01.xlsx": b"x"}, name="airkorea_hourly_finalized_2021_backup.zip"
    )
    _write_archive(
        archive_dir, 2024, {"01.xlsx": b"x"}, name="airkorea_hourly_finalized_2024 (1).zip"
    )

    with pytest.warns(UserWarning, match="No metadata.json record"):
        canonicalize_archives(archive_dir=archive_dir, output_dir=tmp_path / "canonical")
    assert archived_years(archive_dir) == {2021}
    assert load_canonical_manifest(tmp_path / "canonical")["years"] == [2021]
    _write_metadata(archive_dir, [_record(archive, 2021)])
    assert archived_years(archive_dir) == {2021}
    assert archived_years(tmp_path / "absent") == set()


def test_archived_years_checks_only_the_years_in_range(tmp_path: Path) -> None:
    # metadata.json still records 2003, whose archive was deleted to free space.
    archive_dir = tmp_path / "raw"
    archive = _write_archive(archive_dir, 2021, {"01.xlsx": _workbook(_rows(2021))})
    old = _write_archive(archive_dir, 2003, {"01.xlsx": b"x"})
    _write_metadata(archive_dir, [_record(archive, 2021), _record(old, 2003)])
    old.unlink()

    assert archived_years(archive_dir, 2021, 2021) == {2021}
    assert archived_years(archive_dir, 2010, None) == {2021}
    assert archived_years(archive_dir, None, 2002) == set()
    # A range that holds the missing year, or no range at all, still stops.
    for start, end in ((2003, 2003), (None, None), (None, 2021)):
        with pytest.raises(FileNotFoundError, match="airkorea_hourly_finalized_2003.zip"):
            archived_years(archive_dir, start, end)
