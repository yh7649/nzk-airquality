# Data provenance

The repository's MIT license applies to its code and documentation, not to the source
data. Downloads and everything derived from them stay under the workspace's `data/`
folder, which Git ignores. Derived outputs remain subject to the terms and attribution
requirements of the source datasets. Review each provider's current terms before
redistributing data.

## Sources

| Source | Provider | What is used | Page | Endpoint | Terms (checked 2026-12-10) |
|---|---|---|---|---|---|
| Final confirmed hourly air quality measurements (최종확정 측정자료), 2001 onward | National Institute of Environmental Research (NIER) via AirKorea | Station-hour SO2, CO, O3 and NO2 (ppm), PM10 and, from 2015, PM2.5 (µg/m³) | <https://www.airkorea.or.kr/web/last_amb_hour_data> | `https://www.airkorea.or.kr/jfile/readDownloadFile.do` | No KOGL mark. The footer reads "All rights reserved" (KECO), and KECO's copyright policy asks users to consult its staff before using material without a KOGL mark |
| Station registry | Korea Environment Corporation via data.go.kr (dataset 15073877) | Station names, addresses, network labels, installation years and WGS84 coordinates | <https://www.data.go.kr/data/15073877/openapi.do> | `https://apis.data.go.kr/B552584/MsrstnInfoInqireSvc/getMsrstnList` | KOGL Type 3 (attribution, no derivatives), marked as including third-party rights |

Two optional inputs are supplied by the user, never downloaded or shipped: annual-report
station coordinates (`--historical-stations`) and an official list of Asian dust (황사) days
(`--dust-days`, with a source record naming its URL and publisher). The output
manifest records the sha256 of each one used.

## AirKorea archives

AirKorea publishes one ZIP file per year. It holds XLSX workbooks, one per quarter for
2001-2016 and one per month from 2017. Each row is one station and hour, with the station
code, name, address, region and (from 2014) network label (망), and the six pollutants.

- **PM2.5** values start in 2015. The 2014 workbooks have a PM2.5 column with no values.
- **Invalid hours** are `-999` in 2001-2013 and blank cells from 2014. These are NIER's
  invalidations (equipment checks, communication failures) made during finalization, and
  they are missing-value codes, not concentrations. `-9999` has never been observed, but
  QC treats it as missing in case it appears.
- **Times** are hour-ending Korea Standard Time (UTC+9, no daylight saving). Hours run
  from 01 to 24, and hour 24 is midnight at the end of the day. The workbooks write
  `YYYYMMDDHH`, except 2004, which writes `YYYY-MM-DD HH`. [`workflow.md`](workflow.md)
  (Time convention) describes how they are stored.
- The workbooks have no meteorological columns.

The downloader keeps each ZIP as published and never edits it. It records the checksum,
size, URL, download time and provisional status of every year in
`data/raw/airkorea/hourly_finalized/metadata.json`, and checks the checksum before an
archive is reused or converted.

**Provisional years (monthly-report statistics, 대기환경월보).** A year marked with an
asterisk on the source page is based on monthly-report statistics and may change during
annual finalization. Such a year is kept but never counts as `analysis_ready`.

- The `provisional` flag is recorded when the file is downloaded and describes those
  bytes. It is not updated from today's page. A year without a record counts as
  provisional.
- When AirKorea later marks the year final, the next `scrape` or `build` downloads the
  final file automatically. Once the new file passes its checks, the old one moves to
  `hourly_finalized/superseded/` (it is never deleted) and is listed in the year's
  `history`, and every derived step rebuilds that year.

The hourly archives need no API key. They come from AirKorea's public finalized-data page
rather than the recent, provisional real-time API.

## Station registry

The finalized archives carry no coordinates. The registry lists the stations operating
when it is retrieved. The API documents `dmX` as WGS84 latitude and `dmY` as longitude. It
needs a data.go.kr service key in `DATA_GO_KR_API_KEY`, which is never written to
metadata, logs or error messages.

The registry is archived once and then **frozen**. The snapshot in use was retrieved on
2026-07-01 (673 stations, sha256
`7efa56c37e5cb5c88421beff54bb829c7ab6a1da4f5556b9c6bb9addf32ac119`). On every run its
sha256 and row count are recomputed and, when its `.metadata.json` is present, must match
that file. Its file name, sha256, retrieval time and row count are recorded in the
attributes sidecar and the output manifest (`inputs.registry`), so the coordinates
behind any result can be reproduced. A new workspace fetches the registry of its own
day, so its coordinates can differ from the 2026-07-01 ones (aq-L5). Replace it only
deliberately (`python -m nzk_airquality.scrape.stations --overwrite`), since a new
snapshot changes coordinates in every year.

Because the registry describes today's stations, it is matched to each year's reported
station name and address conservatively, and the coordinates describe where a station is
now. [`workflow.md`](workflow.md) gives the rules.
