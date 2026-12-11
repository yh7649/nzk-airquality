"""Download finalized hourly, monitor-level air quality archives from AirKorea.

AirKorea publishes one ZIP archive per year. Each archive holds XLSX workbooks,
quarterly for 2001-2016 and monthly from 2017, with hourly observations, monitor
names and codes, addresses, and criteria-pollutant concentrations. The annual
archive index is discovered at run time so attachment identifiers are not
hard-coded.

``metadata.json`` keeps one record per year for the bytes on disk. The record's
``provisional`` flag and ``downloaded_at_utc`` describe those bytes when they were
fetched and never change while the same file is reused. What the index says today
goes in ``page_provisional_now``. When AirKorea marks a year final that was
downloaded provisional, the final file is downloaded and checked first. Only then
does the old file move to ``superseded/`` (it is never deleted) and enter the
record's ``history``. ``metadata.json`` is saved after every year, so a failure part
way through a range leaves it describing the files on disk.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
from typing import Any, Callable, Iterable
from urllib.parse import urljoin
import warnings
from zipfile import BadZipFile, ZipFile, is_zipfile

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from nzk_airquality.config.paths import AIRKOREA_ARCHIVE_DIR

BASE_URL = "https://www.airkorea.or.kr"
SOURCE_PAGE_URL = f"{BASE_URL}/web/last_amb_hour_data"
FIRST_YEAR = 2001

DEFAULT_OUTPUT_DIR = AIRKOREA_ARCHIVE_DIR
METADATA_NAME = "metadata.json"
SUPERSEDED_DIR_NAME = "superseded"

ARCHIVE_FORMAT = "Annual ZIP files of XLSX workbooks: quarterly 2001-2016, monthly from 2017"
MISSING_VALUE_NOTE = (
    "Invalid hours are -999 in 2001-2013 and blank cells from 2014; -9999 has not been observed"
)

# The index page is a table whose cells each hold one year and its download button,
# e.g. <td><span>2025년*</span> ... location.href="/jfile/readDownloadFile.do?..."</td>.
# Five years share one <tr>, so the cell, not the row, is the unit that pairs a year
# with its link. A '*' after the year marks a provisional (monthly-report) file.
CELL_PATTERN = re.compile(r"<td\b.*?</td>", flags=re.IGNORECASE | re.DOTALL)
YEAR_PATTERN = re.compile(
    r"<span\b[^>]*>\s*(?P<year>20\d{2})년\s*(?P<provisional>\*)?\s*</span>",
    flags=re.IGNORECASE,
)
LINK_PATTERN = re.compile(
    r"location\.href\s*=\s*[\"'](?P<url>/jfile/readDownloadFile\.do\?[^\"']+)[\"']",
    flags=re.IGNORECASE,
)
TAG_PATTERN = re.compile(r"<[^>]*>")


@dataclass(frozen=True)
class Archive:
    """One annual attachment advertised by the AirKorea archive page."""

    year: int
    url: str
    provisional: bool


def archive_file_name(year: int) -> str:
    """The name scrape gives a year's archive. The canonical stage accepts only this form."""
    return f"airkorea_hourly_finalized_{year}.zip"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_session() -> requests.Session:
    """Create a retrying session with a transparent project user agent."""
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": "nzk-airquality AirKorea research data collector",
            "Referer": SOURCE_PAGE_URL,
        }
    )
    retry = Retry(
        total=5,
        connect=5,
        read=5,
        backoff_factor=1,
        status_forcelist={429, 500, 502, 503, 504},
        allowed_methods={"GET"},
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def parse_archive_index(html: str) -> list[Archive]:
    """Extract annual archive links from the official download page, one table cell at a time.

    Every cell that names a year must hold exactly one download link, every download
    link must sit in a cell that names one year, and no year may appear twice. Anything
    else means the page layout changed, so this raises instead of pairing a year with a
    neighbor's link.
    """
    archives: dict[int, Archive] = {}
    cell_years = 0
    cell_links = 0
    for cell in CELL_PATTERN.findall(html):
        years = list(YEAR_PATTERN.finditer(cell))
        links = list(LINK_PATTERN.finditer(cell))
        cell_years += len(years)
        cell_links += len(links)
        if not years and not links:
            continue
        if len(years) != 1 or len(links) != 1:
            labels = [match.group("year") for match in years] or ["no year"]
            raise RuntimeError(
                "AirKorea archive page changed layout: a table cell has "
                f"{len(years)} year label(s) ({', '.join(labels)}) and {len(links)} download "
                "link(s); expected exactly one of each."
            )
        year = int(years[0].group("year"))
        if year in archives:
            raise RuntimeError(f"AirKorea archive page lists {year} twice.")
        # A '*' anywhere in the cell's text marks the year provisional, so a marker that
        # moves outside the <span> is not read as final.
        text = TAG_PATTERN.sub(" ", LINK_PATTERN.sub(" ", cell))
        archives[year] = Archive(
            year=year,
            url=urljoin(BASE_URL, links[0].group("url").replace("&amp;", "&")),
            provisional=bool(years[0].group("provisional")) or "*" in text,
        )

    page_years = len(YEAR_PATTERN.findall(html))
    page_links = len(LINK_PATTERN.findall(html))
    if page_years != cell_years or page_links != cell_links:
        raise RuntimeError(
            "AirKorea archive page changed layout: "
            f"{page_years - cell_years} year label(s) and {page_links - cell_links} "
            "download link(s) sit outside the table cells."
        )
    if not archives:
        raise RuntimeError("AirKorea archive page contained no annual download links.")
    return [archives[year] for year in sorted(archives)]


def discover_archives(session: requests.Session, timeout: int) -> list[Archive]:
    """Fetch and parse the official AirKorea annual archive index."""
    try:
        response = session.get(SOURCE_PAGE_URL, timeout=timeout)
        response.raise_for_status()
    except requests.RequestException as error:
        raise RuntimeError(
            f"Could not load the AirKorea archive index: {error.__class__.__name__}"
        ) from None
    return parse_archive_index(response.text)


def select_archives(
    archives: Iterable[Archive], start_year: int | None, end_year: int | None
) -> list[Archive]:
    """Select an inclusive year range and reject unavailable requested years."""
    available = {archive.year: archive for archive in archives}
    if not available:
        raise ValueError("No AirKorea archives were supplied.")

    start = min(available) if start_year is None else start_year
    end = max(available) if end_year is None else end_year
    if start > end:
        raise ValueError("start_year must not be after end_year.")

    missing = [year for year in range(start, end + 1) if year not in available]
    if missing:
        years = ", ".join(str(year) for year in missing)
        raise ValueError(f"AirKorea does not advertise archives for requested year(s): {years}")
    return [available[year] for year in range(start, end + 1)]


def file_sha256(path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Hash a potentially large file without loading it into memory."""
    digest = sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_zip(path: Path) -> int:
    """Check that a download has a readable ZIP directory and return member count."""
    if not is_zipfile(path):
        raise RuntimeError(f"AirKorea response is not a complete ZIP archive: {path}")
    try:
        with ZipFile(path) as archive:
            members = [member for member in archive.infolist() if not member.is_dir()]
    except BadZipFile:
        raise RuntimeError(f"AirKorea response is not a complete ZIP archive: {path}") from None
    if not members:
        raise RuntimeError(f"AirKorea ZIP archive contains no files: {path}")
    return len(members)


def verify_zip(path: Path) -> int:
    """Check the ZIP directory and every member's CRC, and return the member count."""
    members = validate_zip(path)
    try:
        with ZipFile(path) as archive:
            bad_member = archive.testzip()
    except (BadZipFile, OSError) as error:
        raise RuntimeError(
            f"AirKorea ZIP archive failed its integrity check: {path} ({error.__class__.__name__})"
        ) from None
    if bad_member is not None:
        raise RuntimeError(f"AirKorea ZIP archive has a corrupt member {bad_member!r}: {path}")
    return members


def _is_complete_zip(path: Path) -> bool:
    try:
        verify_zip(path)
    except RuntimeError:
        return False
    return True


def _partial_path(destination: Path) -> Path:
    return destination.with_suffix(destination.suffix + ".part")


def _fetch_partial(
    session: requests.Session,
    archive: Archive,
    partial: Path,
    timeout: int,
    resume: bool,
    chunk_size: int = 1024 * 1024,
) -> str:
    """Download one archive into ``partial`` and CRC-check it. Nothing else is touched.

    With ``resume``, bytes already in ``partial`` are continued with a Range request.
    Returns ``resumed`` or ``downloaded``. The caller decides when the checked file
    replaces anything, so a failed download never costs an archive already in use.
    """
    if not resume:
        partial.unlink(missing_ok=True)
    offset = partial.stat().st_size if partial.exists() else 0
    headers = {"Range": f"bytes={offset}-"} if offset else {}
    try:
        response = session.get(archive.url, headers=headers, stream=True, timeout=timeout)
        if offset and response.status_code == 416:
            # The server cannot serve that range, so the partial bytes are of no use.
            partial.unlink(missing_ok=True)
            offset = 0
            response = session.get(archive.url, headers={}, stream=True, timeout=timeout)
        response.raise_for_status()

        resumed = offset > 0 and response.status_code == 206
        mode = "ab" if resumed else "wb"
        with partial.open(mode) as file:
            for chunk in response.iter_content(chunk_size=chunk_size):
                if chunk:
                    file.write(chunk)
    except requests.RequestException as error:
        raise RuntimeError(
            f"AirKorea download failed for {archive.year}: {error.__class__.__name__}; "
            f"partial data retained at {partial}"
        ) from None

    validate_zip(partial)
    try:
        verify_zip(partial)
    except RuntimeError:
        # The directory is complete but a member fails its CRC: resuming cannot repair it.
        partial.unlink(missing_ok=True)
        raise
    return "resumed" if resumed else "downloaded"


def download_archive(
    session: requests.Session,
    archive: Archive,
    destination: Path,
    timeout: int,
    overwrite: bool,
    resume: bool,
    chunk_size: int = 1024 * 1024,
) -> str:
    """Download one archive atomically, retaining partial bytes on interruption.

    Returns ``reused`` (destination already present and ``overwrite`` is false),
    ``promoted_partial`` (a ``.part`` file left by an interrupted run was already a
    complete archive), ``resumed`` or ``downloaded``. Every download is CRC-checked
    with ``ZipFile.testzip`` before it replaces the destination.
    """
    if destination.exists() and not overwrite:
        validate_zip(destination)
        return "reused"

    partial = _partial_path(destination)
    if overwrite or not resume:
        partial.unlink(missing_ok=True)

    # A run that died between writing the last byte and renaming leaves a complete .part.
    # Asking for bytes past its end would get HTTP 416, so promote it without a request.
    if partial.exists() and _is_complete_zip(partial):
        partial.replace(destination)
        return "promoted_partial"

    status = _fetch_partial(session, archive, partial, timeout, resume=True, chunk_size=chunk_size)
    partial.replace(destination)
    return status


def merge_file_records(
    previous: Iterable[dict[str, object]], current: Iterable[dict[str, object]]
) -> list[dict[str, object]]:
    """Keep earlier years' records when a run downloads only part of the range.

    The canonical stage reads each year's checksum and provisional flag from this list,
    so a narrower rerun must not drop the years it did not touch.
    """
    by_year = {int(record["year"]): record for record in previous}
    by_year.update({int(record["year"]): record for record in current})
    return [by_year[year] for year in sorted(by_year)]


def load_metadata(output_dir: Path) -> dict[str, Any]:
    """Read ``metadata.json`` from an archive folder, or an empty dict when absent."""
    path = output_dir / METADATA_NAME
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def _write_metadata(output_dir: Path, records: list[dict[str, object]]) -> None:
    metadata = {
        "dataset": "AirKorea finalized hourly monitor-level air quality observations",
        "retrieved_at_utc": _now(),
        "source_page_url": SOURCE_PAGE_URL,
        "coverage": [int(records[0]["year"]), int(records[-1]["year"])],
        "reporting_level": "air-quality monitoring station-hour",
        "archive_format": ARCHIVE_FORMAT,
        "missing_value_note": MISSING_VALUE_NOTE,
        "finalization_note": (
            "Years marked provisional on the source page use monthly-report statistics and may "
            "change during annual finalization. Each record's provisional flag and "
            "downloaded_at_utc describe its bytes when they were downloaded; "
            "page_provisional_now is what the index said at index_checked_at_utc."
        ),
        "files": records,
    }
    path = output_dir / METADATA_NAME
    partial = path.with_suffix(path.suffix + ".part")
    partial.write_text(json.dumps(metadata, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    partial.replace(path)


def _supersede(
    path: Path,
    year: int,
    digest: str,
    stored: dict[str, Any] | None,
    reason: str,
) -> dict[str, Any]:
    """Move an archive into ``superseded/`` (never delete it) and describe it for history."""
    folder = path.parent / SUPERSEDED_DIR_NAME
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"airkorea_hourly_finalized_{year}_{digest[:8]}.zip"
    if target.exists():
        if file_sha256(target) != digest:
            raise RuntimeError(
                f"Cannot move {path.name} aside: {target} already exists with different bytes"
            )
        # The same bytes are already kept under superseded/, so this copy adds nothing.
        path.unlink()
    else:
        path.replace(target)
    entry: dict[str, Any] = {
        "file": f"{SUPERSEDED_DIR_NAME}/{target.name}",
        "sha256": digest,
        # A file without a metadata record has unknown provenance, so it counts as provisional.
        "provisional": bool(stored.get("provisional", True)) if stored else True,
        "downloaded_at_utc": stored.get("downloaded_at_utc") if stored else None,
        "superseded_at_utc": _now(),
        "url": stored.get("url") if stored else None,
        "reason": reason,
    }
    if stored and stored.get("sha256") and stored.get("sha256") != digest:
        entry["recorded_sha256"] = stored["sha256"]
    return entry


def _reused_record(
    archive: Archive,
    path: Path,
    digest: str,
    members: int,
    stored: dict[str, Any] | None,
    checked_at: str,
) -> dict[str, Any]:
    """Describe bytes already on disk. Their provisional flag is the one recorded at download."""
    record: dict[str, Any] = dict(stored) if stored else {}
    record.update(
        {
            "year": archive.year,
            "url": record.get("url"),
            # Missing provenance fails closed: bytes without a record count as provisional.
            "provisional": bool(record.get("provisional", True)),
            "downloaded_at_utc": record.get("downloaded_at_utc"),
            "file": path.name,
            "bytes": path.stat().st_size,
            "sha256": digest,
            "zip_member_count": members,
            "status": "reused",
            "page_provisional_now": archive.provisional,
            "page_url_now": archive.url,
            "index_checked_at_utc": checked_at,
            "index_checked": True,
        }
    )
    if stored is None:
        record["provenance_note"] = (
            "archive was on disk without a metadata.json record; its download time and "
            "provisional status are unknown, so it is treated as provisional"
        )
    return record


def _record_for_download(
    archive: Archive,
    path: Path,
    status: str,
    downloaded_at: str,
    history: list[dict[str, Any]],
    checked_at: str,
    digest: str | None = None,
) -> dict[str, Any]:
    """Describe bytes fetched in this run, under the index flag that served them."""
    record: dict[str, Any] = {
        "year": archive.year,
        "url": archive.url,
        "provisional": archive.provisional,
        "downloaded_at_utc": downloaded_at,
        "file": path.name,
        "bytes": path.stat().st_size,
        "sha256": digest or file_sha256(path),
        "zip_member_count": validate_zip(path),
        "status": status,
        "page_provisional_now": archive.provisional,
        "page_url_now": archive.url,
        "index_checked_at_utc": checked_at,
        "index_checked": True,
    }
    if history:
        record["history"] = history
    return record


def _promote_partial(
    archive: Archive,
    path: Path,
    history: list[dict[str, Any]],
    checked_at: str,
) -> dict[str, Any]:
    """Move a complete ``.part`` into place and record it with unknown provenance.

    The bytes were fetched by an earlier, interrupted run under whatever the index said
    then, which was not recorded. They count as provisional, so a year the index now
    marks final is downloaded again by the refresh that follows.
    """
    partial = _partial_path(path)
    partial.replace(path)
    record: dict[str, Any] = {
        "year": archive.year,
        "url": None,
        "provisional": True,
        # The last write of the interrupted download is when its bytes were complete.
        "downloaded_at_utc": datetime.fromtimestamp(
            path.stat().st_mtime, timezone.utc
        ).isoformat(),
        "file": path.name,
        "bytes": path.stat().st_size,
        "sha256": file_sha256(path),
        "zip_member_count": validate_zip(path),
        "status": "promoted_partial",
        "page_provisional_now": archive.provisional,
        "page_url_now": archive.url,
        "index_checked_at_utc": checked_at,
        "index_checked": True,
        "provenance_note": (
            "completed by an earlier, interrupted download whose source URL and provisional "
            "flag were not recorded, so it is treated as provisional"
        ),
    }
    if history:
        record["history"] = history
    return record


def _scrape_year(
    session: requests.Session,
    archive: Archive,
    output_dir: Path,
    stored: dict[str, Any] | None,
    *,
    timeout: int,
    overwrite: bool,
    resume: bool,
    refresh_provisional: bool,
    checked_at: str,
    persist: Callable[[dict[str, Any]], None],
) -> dict[str, Any]:
    """Bring one year's archive up to date and return its metadata record.

    An archive in use is only ever replaced by a download that has already passed its
    ZIP and CRC checks. The old file then moves to ``superseded/`` and enters the
    record's history. ``persist`` saves a record before a further download is tried.
    """
    path = output_dir / archive_file_name(archive.year)
    partial = _partial_path(path)
    history: list[dict[str, Any]] = list(stored.get("history", [])) if stored else []
    promoted = False

    if not path.exists():
        if resume and not overwrite and partial.exists() and _is_complete_zip(partial):
            stored = _promote_partial(archive, path, history, checked_at)
            persist(stored)
            promoted = True
            print(
                f"{archive.year}: kept a complete download left by an interrupted run; its "
                "provenance is unknown, so it counts as provisional"
            )
        else:
            status = download_archive(
                session, archive, path, timeout, overwrite=overwrite, resume=resume
            )
            return _record_for_download(archive, path, status, _now(), history, checked_at)

    try:
        members: int | None = validate_zip(path)
    except RuntimeError:
        if not overwrite:
            raise RuntimeError(
                f"{path.name} is on disk but is not a readable ZIP archive; rerun with "
                "--overwrite to set it aside and download it again."
            ) from None
        members = None
    digest = file_sha256(path)
    recorded = stored.get("sha256") if stored else None
    if recorded and recorded != digest and not overwrite:
        raise RuntimeError(
            f"{path.name} does not match the sha256 recorded in {METADATA_NAME} "
            f"(recorded {str(recorded)[:12]}..., on disk {digest[:12]}...). The archive "
            "changed after it was downloaded; rerun with --overwrite to set it aside and "
            "download it again."
        )
    # A file without a record, or one promoted from an interrupted run, has unknown
    # provenance and counts as provisional.
    unknown = stored is None or "provenance_note" in stored
    stored_provisional = bool(stored.get("provisional", True)) if stored else True
    if overwrite:
        reason = "overwrite requested" if members else "unreadable archive; overwrite requested"
        replaced_status = "replaced_overwrite"
        print(f"{archive.year}: downloading {path.name} again (--overwrite)")
    elif stored_provisional and not archive.provisional and refresh_provisional:
        reason = (
            "provenance unknown and AirKorea marks the year final"
            if unknown
            else "AirKorea marked the year final"
        )
        replaced_status = "replaced_provisional"
        print(
            f"{archive.year}: AirKorea now marks this year final; downloading the final file "
            f"to replace the provisional {path.name}"
        )
    else:
        if stored and not stored_provisional and archive.provisional:
            warnings.warn(
                f"AirKorea now marks {archive.year} provisional, but {path.name} was "
                "recorded as final when it was downloaded "
                f"({stored.get('downloaded_at_utc') or 'time not recorded'}); keeping the "
                "recorded flag. Check whether AirKorea reopened the year.",
                stacklevel=3,
            )
        if stored and stored.get("url") and stored.get("url") != archive.url:
            print(
                f"{archive.year}: AirKorea now links a different file than the one on disk; "
                "rerun with --overwrite to download it"
            )
        # Only --overwrite gets past an unreadable archive, so members is a count here.
        record = _reused_record(archive, path, digest, int(members or 0), stored, checked_at)
        if promoted:
            record["status"] = "promoted_partial"
        return record

    # Fetch and check the replacement first. If this fails, the archive in use, its
    # record and metadata.json are all unchanged, so a rerun or an offline build still
    # has a consistent year.
    _fetch_partial(session, archive, partial, timeout, resume=False)
    downloaded_at = _now()
    new_digest = file_sha256(partial)
    if new_digest == digest:
        # AirKorea served the same bytes again, so keep one copy, under the year's own name.
        partial.unlink()
        status = "redownloaded_identical"
    else:
        history.append(_supersede(path, archive.year, digest, stored, reason))
        partial.replace(path)
        status = replaced_status
        print(f"{archive.year}: moved the old archive to {history[-1]['file']}")
    return _record_for_download(
        archive, path, status, downloaded_at, history, checked_at, digest=new_digest
    )


def _offline_records(
    output_dir: Path,
    previous: dict[int, dict[str, Any]],
    start_year: int | None,
    end_year: int | None,
    error: Exception,
) -> list[dict[str, Any]]:
    """Return the stored records when every requested year is already on disk."""
    years: list[int] = []
    if previous:
        start = min(previous) if start_year is None else start_year
        end = max(previous) if end_year is None else end_year
        years = list(range(start, end + 1))
    missing: list[str] = []
    for year in years:
        record = previous.get(year)
        if record is None:
            missing.append(f"{year} has no {METADATA_NAME} record")
        elif not (output_dir / str(record["file"])).exists():
            missing.append(f"{year}'s {record['file']} is not on disk")
    if not years or missing:
        detail = "; ".join(missing) if missing else f"there is no {METADATA_NAME} in {output_dir}"
        raise RuntimeError(f"{error} Cannot continue offline: {detail}.")

    records: list[dict[str, Any]] = []
    for year in years:
        record = dict(previous[year])
        path = output_dir / str(record["file"])
        digest = file_sha256(path)
        if record.get("sha256") and record["sha256"] != digest:
            raise RuntimeError(
                f"{path.name} does not match the sha256 recorded in {METADATA_NAME} "
                f"(recorded {str(record['sha256'])[:12]}..., on disk {digest[:12]}...)."
            )
        record["status"] = "reused_offline"
        record["index_checked"] = False
        records.append(record)
    warnings.warn(
        f"{error} Using the {len(records)} archive(s) already on disk for "
        f"{years[0]}-{years[-1]} without checking AirKorea for updated or finalized years.",
        stacklevel=3,
    )
    return records


def scrape(
    output_dir: Path,
    start_year: int | None,
    end_year: int | None,
    timeout: int,
    overwrite: bool,
    resume: bool = True,
    list_years: bool = False,
    *,
    refresh_provisional: bool = True,
    allow_offline: bool = False,
) -> list[dict[str, object]]:
    """Discover and download an inclusive range of annual AirKorea archives.

    A complete archive already on disk is reused after its sha256 is checked against
    ``metadata.json``. With ``refresh_provisional`` (the default), a year stored as
    provisional (or with no record) that the index now marks final is downloaded again,
    and the old file moves to ``superseded/`` once the new one has passed its checks.
    ``overwrite`` replaces every selected archive the same way, including one on disk
    that is not a readable ZIP. A failed download leaves the old archive and its record
    in place. With ``allow_offline``, an unreachable index is not fatal when
    every requested year (every stored year if no range is given) is already on disk
    with a record: the stored records come back with ``index_checked=False`` and
    ``metadata.json`` is left untouched.
    """
    previous = {
        int(record["year"]): record for record in load_metadata(output_dir).get("files", [])
    }
    session = build_session()
    try:
        available = discover_archives(session, timeout)
    except RuntimeError as error:
        if not allow_offline or list_years:
            raise
        return _offline_records(output_dir, previous, start_year, end_year, error)

    if list_years:
        for archive in available:
            suffix = " (provisional annual file)" if archive.provisional else ""
            print(f"{archive.year}{suffix}")
        return []

    selected = select_archives(available, start_year, end_year)
    output_dir.mkdir(parents=True, exist_ok=True)
    checked_at = _now()
    done: dict[int, dict[str, Any]] = {}

    def persist(record: dict[str, Any]) -> None:
        # Saved after every year, so a later year's failure cannot leave metadata.json
        # describing files that have already been replaced.
        done[int(record["year"])] = record
        _write_metadata(output_dir, merge_file_records(previous.values(), done.values()))

    files: list[dict[str, object]] = []
    for archive in selected:
        record = _scrape_year(
            session,
            archive,
            output_dir,
            previous.get(archive.year),
            timeout=timeout,
            overwrite=overwrite,
            resume=resume,
            refresh_provisional=refresh_provisional,
            checked_at=checked_at,
            persist=persist,
        )
        persist(record)
        files.append(record)
        flag = ", provisional" if record["provisional"] else ""
        print(
            f"{archive.year}: {record['file']} ({record['bytes']} bytes{flag}, {record['status']})"
        )
    return files


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Download finalized hourly monitor-level air quality data from AirKorea."
    )
    parser.add_argument(
        "--start-year", type=int, help=f"First year (coverage begins in {FIRST_YEAR})."
    )
    parser.add_argument(
        "--end-year", type=int, help="Last year; defaults to the latest advertised archive."
    )
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--timeout", type=int, default=120, help="Per-request timeout in seconds.")
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help=(
            "Download the selected archives again; each old file moves to superseded/ once "
            "its replacement has passed its checks."
        ),
    )
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Discard partial downloads instead of attempting resume.",
    )
    parser.add_argument(
        "--no-refresh-provisional",
        action="store_true",
        help="Keep a provisional archive even after AirKorea marks its year final.",
    )
    parser.add_argument(
        "--list-years",
        action="store_true",
        help="List currently advertised years without downloading.",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    scrape(
        output_dir=args.output_dir,
        start_year=args.start_year,
        end_year=args.end_year,
        timeout=args.timeout,
        overwrite=args.overwrite,
        resume=not args.no_resume,
        list_years=args.list_years,
        refresh_provisional=not args.no_refresh_provisional,
    )


if __name__ == "__main__":
    main()
