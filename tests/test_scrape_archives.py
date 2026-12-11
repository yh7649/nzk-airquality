from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import json
import logging
from pathlib import Path
import socket
import threading
from urllib.parse import quote
from zipfile import ZIP_STORED, ZipFile

import pytest
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from nzk_airquality.canonical import archived_years
from nzk_airquality.scrape import archives as scraper
from nzk_airquality.scrape import stations


def _button(link: str) -> str:
    return f'<button type="button" onclick=\'location.href="{link}"\'>다운로드</button>'


def _cell(year: str, link: str | None) -> str:
    return f"<td>\n<span>{year}</span>\n<div>{_button(link) if link else ''}</div>\n</td>"


def _index(*cells: str) -> str:
    # The live page puts five years in each <tr>, one per <td>, and pads with empty cells.
    return (
        f"<table><tbody><tr>{''.join(cells)}<td><span></span><div></div></td></tr></tbody></table>"
    )


def _url(year: int, file_id: str = "F") -> str:
    return f"/jfile/readDownloadFile.do?fileId={file_id}&amp;fileSeq={year - 2000}"


def _full_url(path: str) -> str:
    return scraper.BASE_URL + path.replace("&amp;", "&")


INDEX_HTML = _index(_cell("2025년*", _url(2025)), _cell("2024년", _url(2024)))


def zip_bytes(content: bytes = b"workbook") -> bytes:
    buffer = BytesIO()
    with ZipFile(buffer, "w", compression=ZIP_STORED) as archive:
        archive.writestr("quarter.xlsx", content)
    return buffer.getvalue()


class FakeResponse:
    def __init__(self, content: bytes, status_code: int = 200, text: str = "") -> None:
        self.content = content
        self.status_code = status_code
        self.text = text

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def iter_content(self, chunk_size: int):
        for index in range(0, len(self.content), chunk_size):
            yield self.content[index : index + chunk_size]


class FakeSession:
    """Answer each request with the next response, repeating the last one."""

    def __init__(self, *responses: FakeResponse) -> None:
        self.responses = list(responses)
        self.headers: dict[str, str] | None = None
        self.requests: list[dict[str, str] | None] = []

    def get(self, url: str, **kwargs: object) -> FakeResponse:
        self.headers = kwargs.get("headers")  # type: ignore[assignment]
        self.requests.append(self.headers)
        return self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]


class FakeAirKorea:
    """Serve an index page and archive bytes the way AirKorea's site does."""

    def __init__(self, index_html: str, files: dict[str, bytes]) -> None:
        self.index_html = index_html
        self.files = files
        self.downloads: list[str] = []
        self.offline = False
        self.failing: set[str] = set()

    def get(self, url: str, **kwargs: object) -> FakeResponse:
        if self.offline:
            raise requests.ConnectionError("unreachable")
        if url == scraper.SOURCE_PAGE_URL:
            return FakeResponse(b"", text=self.index_html)
        if url in self.failing:
            raise requests.ConnectionError("connection reset mid-download")
        self.downloads.append(url)
        return FakeResponse(self.files[url])


def _site(
    monkeypatch: pytest.MonkeyPatch, index_html: str, files: dict[str, bytes]
) -> FakeAirKorea:
    site = FakeAirKorea(index_html, files)
    monkeypatch.setattr(scraper, "build_session", lambda: site)
    return site


def _scrape(output_dir: Path, **kwargs: object) -> list[dict[str, object]]:
    options: dict[str, object] = {"start_year": 2025, "end_year": 2025, "overwrite": False}
    options.update(kwargs)
    return scraper.scrape(output_dir=output_dir, timeout=10, **options)  # type: ignore[arg-type]


def test_parse_archive_index_extracts_year_urls_and_provisional_marker() -> None:
    archives = scraper.parse_archive_index(INDEX_HTML)

    assert [archive.year for archive in archives] == [2024, 2025]
    assert archives[0].url.endswith("fileId=F&fileSeq=24")
    assert archives[0].provisional is False
    assert archives[1].provisional is True


def test_provisional_marker_outside_the_span_still_counts() -> None:
    cell = _cell("2025년", _url(2025)).replace("</span>", "</span>*")

    assert scraper.parse_archive_index(_index(cell))[0].provisional is True


def test_index_row_with_two_links_or_none_raises() -> None:
    # Each year and its button share one <td> on the live page (five per <tr>), so the
    # cell is the entry checked. A year without a button must not borrow the next one's.
    no_link = _index(_cell("2026년*", None), _cell("2025년", _url(2025)))
    with pytest.raises(RuntimeError, match="1 year label.*0 download"):
        scraper.parse_archive_index(no_link)

    two_links = (
        f"<td><span>2025년</span><div>{_button(_url(2025))}{_button(_url(2026))}</div></td>"
    )
    with pytest.raises(RuntimeError, match="1 year label.*2 download"):
        scraper.parse_archive_index(_index(two_links))

    orphan_link = _index(_cell("2025년", _url(2025)), _cell("", _url(2026)))
    with pytest.raises(RuntimeError, match="0 year label"):
        scraper.parse_archive_index(orphan_link)

    outside = "<span>2027년</span>" + _button(_url(2027)) + INDEX_HTML
    with pytest.raises(RuntimeError, match="outside the table cells"):
        scraper.parse_archive_index(outside)


def test_duplicate_year_in_index_raises() -> None:
    html = _index(_cell("2025년", _url(2025)), _cell("2025년*", _url(2025, "P")))

    with pytest.raises(RuntimeError, match="2025 twice"):
        scraper.parse_archive_index(html)


def test_select_archives_is_inclusive_and_rejects_gaps() -> None:
    archives = scraper.parse_archive_index(INDEX_HTML)

    assert [item.year for item in scraper.select_archives(archives, 2024, 2025)] == [2024, 2025]
    with pytest.raises(ValueError, match="2023"):
        scraper.select_archives(archives, 2023, 2025)


def test_download_archive_writes_valid_zip_atomically(tmp_path: Path) -> None:
    session = FakeSession(FakeResponse(zip_bytes()))
    archive = scraper.Archive(2024, "https://example.test/2024.zip", False)
    destination = tmp_path / "2024.zip"

    status = scraper.download_archive(session, archive, destination, 10, False, True, chunk_size=7)  # type: ignore[arg-type]

    assert status == "downloaded"
    assert scraper.validate_zip(destination) == 1
    assert not destination.with_suffix(".zip.part").exists()


def test_download_archive_resumes_when_server_honors_range(tmp_path: Path) -> None:
    payload = zip_bytes()
    split = len(payload) // 2
    destination = tmp_path / "2024.zip"
    destination.with_suffix(".zip.part").write_bytes(payload[:split])
    session = FakeSession(FakeResponse(payload[split:], status_code=206))
    archive = scraper.Archive(2024, "https://example.test/2024.zip", False)

    status = scraper.download_archive(session, archive, destination, 10, False, True)  # type: ignore[arg-type]

    assert status == "resumed"
    assert session.headers == {"Range": f"bytes={split}-"}
    assert destination.read_bytes() == payload


def test_download_archive_restarts_if_server_ignores_range(tmp_path: Path) -> None:
    payload = zip_bytes()
    destination = tmp_path / "2024.zip"
    destination.with_suffix(".zip.part").write_bytes(b"stale partial")
    session = FakeSession(FakeResponse(payload, status_code=200))
    archive = scraper.Archive(2024, "https://example.test/2024.zip", False)

    status = scraper.download_archive(session, archive, destination, 10, False, True)  # type: ignore[arg-type]

    assert status == "downloaded"
    assert destination.read_bytes() == payload


def test_complete_part_file_is_promoted_without_request(tmp_path: Path) -> None:
    payload = zip_bytes()
    destination = tmp_path / "2024.zip"
    destination.with_suffix(".zip.part").write_bytes(payload)
    session = FakeSession(FakeResponse(b"", status_code=416))
    archive = scraper.Archive(2024, "https://example.test/2024.zip", False)

    status = scraper.download_archive(session, archive, destination, 10, False, True)  # type: ignore[arg-type]

    assert status == "promoted_partial"
    assert session.requests == []
    assert destination.read_bytes() == payload
    assert not destination.with_suffix(".zip.part").exists()


def test_http_416_restarts_without_range(tmp_path: Path) -> None:
    payload = zip_bytes()
    destination = tmp_path / "2024.zip"
    destination.with_suffix(".zip.part").write_bytes(payload[:10])
    session = FakeSession(FakeResponse(b"", status_code=416), FakeResponse(payload))
    archive = scraper.Archive(2024, "https://example.test/2024.zip", False)

    status = scraper.download_archive(session, archive, destination, 10, False, True)  # type: ignore[arg-type]

    assert status == "downloaded"
    assert session.requests == [{"Range": "bytes=10-"}, {}]
    assert destination.read_bytes() == payload


def test_download_with_a_corrupt_member_is_rejected(tmp_path: Path) -> None:
    corrupt = zip_bytes().replace(b"workbook", b"workbooK")
    destination = tmp_path / "2024.zip"
    session = FakeSession(FakeResponse(corrupt))
    archive = scraper.Archive(2024, "https://example.test/2024.zip", False)

    with pytest.raises(RuntimeError, match="corrupt member"):
        scraper.download_archive(session, archive, destination, 10, False, True)  # type: ignore[arg-type]
    assert not destination.exists()
    assert not destination.with_suffix(".zip.part").exists()


def test_existing_invalid_archive_is_not_silently_reused(tmp_path: Path) -> None:
    destination = tmp_path / "2024.zip"
    destination.write_bytes(b"not a zip")
    archive = scraper.Archive(2024, "https://example.test/2024.zip", False)

    with pytest.raises(RuntimeError, match="not a complete ZIP"):
        scraper.download_archive(
            FakeSession(FakeResponse(b"")), archive, destination, 10, False, True
        )  # type: ignore[arg-type]


def test_merge_file_records_keeps_years_a_narrower_run_did_not_touch() -> None:
    previous = [
        {"year": 2023, "provisional": False, "sha256": "old23"},
        {"year": 2025, "provisional": True, "sha256": "old25"},
    ]
    current = [{"year": 2025, "provisional": False, "sha256": "new25"}]

    merged = scraper.merge_file_records(previous, current)

    assert [record["year"] for record in merged] == [2023, 2025]
    assert merged[0]["sha256"] == "old23"
    assert merged[1] == {"year": 2025, "provisional": False, "sha256": "new25"}


def test_reused_archive_keeps_download_time_provisional_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    provisional, final = zip_bytes(b"monthly report"), zip_bytes(b"finalized")
    files = {_full_url(_url(2025, "P")): provisional, _full_url(_url(2025, "F")): final}
    site = _site(monkeypatch, _index(_cell("2025년*", _url(2025, "P"))), files)

    first = _scrape(tmp_path)[0]
    assert first["provisional"] is True
    assert first["status"] == "downloaded"
    assert first["downloaded_at_utc"]

    # Still provisional on the page: the stored record is kept, and nothing is fetched.
    second = _scrape(tmp_path)[0]
    assert second["status"] == "reused"
    assert second["provisional"] is True
    assert second["downloaded_at_utc"] == first["downloaded_at_utc"]
    assert len(site.downloads) == 1

    # Final on the page but refreshing is off: the bytes on disk stay provisional.
    site.index_html = _index(_cell("2025년", _url(2025, "F")))
    kept = _scrape(tmp_path, refresh_provisional=False)[0]
    assert kept["provisional"] is True
    assert kept["page_provisional_now"] is False
    assert len(site.downloads) == 1

    # Final on the page: the provisional file moves aside and the final file is fetched.
    third = _scrape(tmp_path)[0]
    superseded = (
        tmp_path / "superseded" / f"airkorea_hourly_finalized_2025_{str(first['sha256'])[:8]}.zip"
    )
    assert superseded.read_bytes() == provisional
    assert (tmp_path / "airkorea_hourly_finalized_2025.zip").read_bytes() == final
    assert third["provisional"] is False
    assert third["status"] == "replaced_provisional"
    assert third["sha256"] != first["sha256"]
    history = third["history"]
    assert history == [
        {
            "file": f"superseded/{superseded.name}",
            "sha256": first["sha256"],
            "provisional": True,
            "downloaded_at_utc": first["downloaded_at_utc"],
            "superseded_at_utc": history[0]["superseded_at_utc"],  # type: ignore[index]
            "url": first["url"],
            "reason": "AirKorea marked the year final",
        }
    ]
    metadata = json.loads((tmp_path / "metadata.json").read_text(encoding="utf-8"))
    assert metadata["files"][0]["provisional"] is False
    assert metadata["files"][0]["history"][0]["sha256"] == first["sha256"]
    assert "source_columns_observed" not in metadata
    assert metadata["archive_format"] == scraper.ARCHIVE_FORMAT

    # A later run reuses the final file and must carry the history forward.
    fourth = _scrape(tmp_path)[0]
    assert fourth["status"] == "reused"
    assert fourth["provisional"] is False
    assert fourth["history"] == history
    assert len(site.downloads) == 2


def test_final_year_marked_provisional_again_keeps_its_flag_and_warns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = {_full_url(_url(2025)): zip_bytes()}
    site = _site(monkeypatch, _index(_cell("2025년", _url(2025))), files)
    _scrape(tmp_path)

    site.index_html = _index(_cell("2025년*", _url(2025)))
    with pytest.warns(UserWarning, match="now marks 2025 provisional"):
        record = _scrape(tmp_path)[0]

    assert record["provisional"] is False
    assert record["page_provisional_now"] is True
    assert len(site.downloads) == 1


def test_reused_archive_checksum_mismatch_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = {_full_url(_url(2025)): zip_bytes()}
    _site(monkeypatch, _index(_cell("2025년", _url(2025))), files)
    original = _scrape(tmp_path)[0]
    path = tmp_path / "airkorea_hourly_finalized_2025.zip"
    path.write_bytes(zip_bytes(b"edited by hand"))

    with pytest.raises(RuntimeError, match="does not match the sha256"):
        _scrape(tmp_path)

    # --overwrite sets the changed file aside instead of deleting it.
    record = _scrape(tmp_path, overwrite=True)[0]
    entry = record["history"][0]  # type: ignore[index]
    assert record["sha256"] == original["sha256"]
    assert entry["recorded_sha256"] == original["sha256"]
    assert (tmp_path / entry["file"]).read_bytes() == zip_bytes(b"edited by hand")


def test_offline_scrape_returns_cached_records_when_index_unreachable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = {_full_url(_url(2025)): zip_bytes()}
    site = _site(monkeypatch, _index(_cell("2025년", _url(2025))), files)
    stored = _scrape(tmp_path)[0]
    metadata_before = (tmp_path / "metadata.json").read_bytes()
    site.offline = True

    with pytest.raises(RuntimeError, match="Could not load the AirKorea archive index"):
        _scrape(tmp_path)

    with pytest.warns(UserWarning, match="without checking AirKorea"):
        records = _scrape(tmp_path, allow_offline=True)
    assert [record["sha256"] for record in records] == [stored["sha256"]]
    assert records[0]["index_checked"] is False
    assert records[0]["provisional"] is False
    assert (tmp_path / "metadata.json").read_bytes() == metadata_before

    with pytest.raises(RuntimeError, match="2026 has no metadata.json record"):
        _scrape(tmp_path, end_year=2026, allow_offline=True)

    # Offline, the archive is still checked against its recorded sha256.
    (tmp_path / "airkorea_hourly_finalized_2025.zip").write_bytes(zip_bytes(b"edited"))
    with pytest.raises(RuntimeError, match="does not match the sha256"):
        _scrape(tmp_path, allow_offline=True)


def test_registry_retry_logs_never_contain_service_key(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = "FAKEKEY+not/a=real_key"
    calls: list[str] = []
    body = json.dumps(
        {
            "response": {
                "header": {"resultCode": "00"},
                "body": {
                    "items": [{"stationName": "A", "addr": "x", "dmX": "37.5", "dmY": "127.0"}],
                    "totalCount": 1,
                },
            }
        }
    ).encode()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            calls.append(self.path)
            if len(calls) == 1:  # drop the connection: urllib3 logs a WARNING and retries
                self.close_connection = True
                return
            if len(calls) == 2:  # HTTP 503: urllib3 logs DEBUG retry lines
                self.send_response(503)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(stations, "ENDPOINT", f"http://127.0.0.1:{server.server_port}/list")
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=0, status_forcelist={503}, allowed_methods={"GET"})
    session.mount("http://", HTTPAdapter(max_retries=retry))
    caplog.set_level(logging.DEBUG)
    try:
        registry = stations.fetch_registry(key, timeout=5, session=session)
    finally:
        server.shutdown()
        server.server_close()

    assert len(registry) == 1
    assert len(calls) == 3
    assert any(record.levelno == logging.WARNING for record in caplog.records)
    assert "serviceKey=REDACTED" in caplog.text
    for form in (key, quote(key, safe=""), "FAKEKEY"):
        assert form not in caplog.text
    for logger in stations.urllib3_loggers():
        assert not logger.filters


def _provisional_then_final(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[FakeAirKorea, bytes, bytes]:
    provisional, final = zip_bytes(b"monthly report"), zip_bytes(b"finalized")
    files = {_full_url(_url(2025, "P")): provisional, _full_url(_url(2025, "F")): final}
    site = _site(monkeypatch, _index(_cell("2025년*", _url(2025, "P"))), files)
    return site, provisional, final


def test_failed_refresh_keeps_the_provisional_archive_and_its_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site, provisional, final = _provisional_then_final(monkeypatch)
    first = _scrape(tmp_path)[0]
    metadata_before = (tmp_path / "metadata.json").read_bytes()
    path = tmp_path / "airkorea_hourly_finalized_2025.zip"

    site.index_html = _index(_cell("2025년", _url(2025, "F")))
    site.failing = {_full_url(_url(2025, "F"))}
    with pytest.raises(RuntimeError, match="download failed"):
        _scrape(tmp_path)

    # The provisional file is still in use and still matches its record.
    assert path.read_bytes() == provisional
    assert not (tmp_path / "superseded").exists()
    assert (tmp_path / "metadata.json").read_bytes() == metadata_before
    assert archived_years(tmp_path) == {2025}
    site.offline = True
    with pytest.warns(UserWarning, match="without checking AirKorea"):
        offline = _scrape(tmp_path, allow_offline=True)[0]
    assert offline["sha256"] == first["sha256"]
    assert offline["provisional"] is True

    # Once the download works, the provisional bytes enter the history.
    site.offline = False
    site.failing = set()
    record = _scrape(tmp_path)[0]
    assert path.read_bytes() == final
    assert record["status"] == "replaced_provisional"
    assert record["provisional"] is False
    assert [entry["sha256"] for entry in record["history"]] == [first["sha256"]]  # type: ignore[union-attr]


def test_overwrite_with_identical_bytes_keeps_one_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = {_full_url(_url(2025)): zip_bytes()}
    site = _site(monkeypatch, _index(_cell("2025년", _url(2025))), files)
    first = _scrape(tmp_path)[0]

    record = _scrape(tmp_path, overwrite=True)[0]

    assert len(site.downloads) == 2
    assert record["status"] == "redownloaded_identical"
    assert record["sha256"] == first["sha256"]
    assert "history" not in record
    assert not (tmp_path / "superseded").exists()
    assert not (tmp_path / "airkorea_hourly_finalized_2025.zip.part").exists()


def test_failed_overwrite_keeps_the_archive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = {_full_url(_url(2025)): zip_bytes()}
    site = _site(monkeypatch, _index(_cell("2025년", _url(2025))), files)
    _scrape(tmp_path)
    metadata_before = (tmp_path / "metadata.json").read_bytes()

    site.failing = {_full_url(_url(2025))}
    with pytest.raises(RuntimeError, match="download failed"):
        _scrape(tmp_path, overwrite=True)

    assert (tmp_path / "airkorea_hourly_finalized_2025.zip").read_bytes() == zip_bytes()
    assert (tmp_path / "metadata.json").read_bytes() == metadata_before


def test_refreshed_year_is_saved_before_a_later_year_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site, _, final = _provisional_then_final(monkeypatch)
    site.files[_full_url(_url(2026, "P"))] = zip_bytes(b"monthly 2026")
    first = _scrape(tmp_path)[0]

    # AirKorea finalizes 2025 and lists 2026 at the same time, and 2026 fails to download.
    site.index_html = _index(_cell("2026년*", _url(2026, "P")), _cell("2025년", _url(2025, "F")))
    site.failing = {_full_url(_url(2026, "P"))}
    with pytest.raises(RuntimeError, match="download failed for 2026"):
        _scrape(tmp_path, end_year=2026)

    metadata = json.loads((tmp_path / "metadata.json").read_text(encoding="utf-8"))
    (saved,) = metadata["files"]
    assert saved["provisional"] is False
    assert saved["sha256"] == scraper.file_sha256(tmp_path / "airkorea_hourly_finalized_2025.zip")
    assert saved["history"][0]["sha256"] == first["sha256"]

    site.failing = set()
    records = _scrape(tmp_path, end_year=2026)
    assert [record["status"] for record in records] == ["reused", "downloaded"]
    assert (tmp_path / "airkorea_hourly_finalized_2025.zip").read_bytes() == final


def test_promoted_partial_counts_as_provisional(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site, provisional, final = _provisional_then_final(monkeypatch)
    path = tmp_path / "airkorea_hourly_finalized_2025.zip"
    partial = tmp_path / "airkorea_hourly_finalized_2025.zip.part"

    # Page provisional: the complete .part is kept, with no request, as provisional.
    partial.write_bytes(provisional)
    kept = _scrape(tmp_path)[0]
    assert kept["status"] == "promoted_partial"
    assert kept["provisional"] is True
    assert kept["url"] is None
    assert "provenance_note" in kept
    assert site.downloads == []

    # Page final: bytes of unknown provenance are never labelled final. They are
    # replaced in the same run, and the replaced bytes go into the history.
    path.unlink()
    (tmp_path / "metadata.json").unlink()
    partial.write_bytes(provisional)
    site.index_html = _index(_cell("2025년", _url(2025, "F")))
    record = _scrape(tmp_path)[0]
    assert path.read_bytes() == final
    assert record["provisional"] is False
    assert record["status"] == "replaced_provisional"
    (entry,) = record["history"]  # type: ignore[misc]
    assert entry["provisional"] is True
    assert entry["url"] is None
    assert entry["reason"] == "provenance unknown and AirKorea marks the year final"
    assert (tmp_path / entry["file"]).read_bytes() == provisional


def test_archive_without_record_is_replaced_when_page_says_final(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = {_full_url(_url(2025)): zip_bytes(b"finalized")}
    site = _site(monkeypatch, _index(_cell("2025년", _url(2025))), files)
    path = tmp_path / "airkorea_hourly_finalized_2025.zip"
    path.write_bytes(zip_bytes(b"copied in by hand"))

    record = _scrape(tmp_path)[0]

    assert site.downloads == [_full_url(_url(2025))]
    assert path.read_bytes() == zip_bytes(b"finalized")
    assert record["provisional"] is False
    assert record["history"][0]["provisional"] is True  # type: ignore[index]
    assert record["history"][0]["downloaded_at_utc"] is None  # type: ignore[index]


def test_overwrite_replaces_an_unreadable_archive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = {_full_url(_url(2025)): zip_bytes()}
    _site(monkeypatch, _index(_cell("2025년", _url(2025))), files)
    path = tmp_path / "airkorea_hourly_finalized_2025.zip"
    path.write_bytes(b"truncated, not a zip")

    with pytest.raises(RuntimeError, match="rerun with --overwrite"):
        _scrape(tmp_path)

    record = _scrape(tmp_path, overwrite=True)[0]
    assert record["status"] == "replaced_overwrite"
    assert path.read_bytes() == zip_bytes()
    (entry,) = record["history"]  # type: ignore[misc]
    assert entry["reason"] == "unreadable archive; overwrite requested"
    assert (tmp_path / entry["file"]).read_bytes() == b"truncated, not a zip"


def test_registry_header_warning_never_contains_service_key(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    # urllib3.connection logs "Failed to parse headers (url=...)" with the full query
    # string when a response header line cannot be parsed.
    key = "FAKEKEY+not/a=real_key"
    body = json.dumps(
        {
            "response": {
                "header": {"resultCode": "00"},
                "body": {
                    "items": [{"stationName": "A", "addr": "x", "dmX": "37.5", "dmY": "127.0"}],
                    "totalCount": 1,
                },
            }
        }
    ).encode()
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)

    def serve() -> None:
        connection, _ = server.accept()
        connection.recv(65536)
        connection.sendall(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
            + f"Content-Length: {len(body)}\r\n".encode()
            + b"Broken header line\r\n\r\n"
            + body
        )
        connection.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    monkeypatch.setattr(stations, "ENDPOINT", f"http://127.0.0.1:{server.getsockname()[1]}/list")
    caplog.set_level(logging.DEBUG)
    try:
        registry = stations.fetch_registry(key, timeout=5, session=requests.Session())
    finally:
        thread.join(timeout=5)
        server.close()

    assert len(registry) == 1
    assert any(record.name == "urllib3.connection" for record in caplog.records)
    assert "serviceKey=REDACTED" in caplog.text
    for form in (key, quote(key, safe=""), "FAKEKEY"):
        assert form not in caplog.text
    for logger in stations.urllib3_loggers():
        assert not logger.filters
