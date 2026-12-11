# AirKorea monitor workflow

This workflow turns AirKorea's annual ZIP/XLSX archives into a canonical
row-preserving table, hourly QC flags, monthly tables and annual particulate-matter
monitor means. `make build` runs it for PM10 and PM2.5 and writes the
[output for APHIAM](handover.md). The step targets below run it for any pollutant.

No step deletes or overwrites a source measurement (source row). Every step keeps every
source row and `value_raw`. QC only adds flags, and it masks only `value_analysis`.

Settings live in [`src/nzk_airquality/config/qc.yaml`](../src/nzk_airquality/config/qc.yaml)
and can be replaced with `--config <file>`. The file gives the reason and the 2021 count
for every threshold.

## Time convention

AirKorea numbers the hours of a day 01 to 24, and labels each hour by its end.

- `datetime` is the end of the observation hour in Korea Standard Time (UTC+9, and Korea
  has not used daylight saving since 1988), stored without a time zone. Hour 24 is 00:00 of
  the next day.
- `observation_start` is the start of the same hour (`datetime` minus one hour). Every
  QC rule that compares hours, and every daily, monthly, quarterly and annual grouping,
  uses it. Hour 24 of 31 December starts at 23:00 on 31 December, so it stays in its own
  day, month, quarter and year.
- `measurement_datetime_raw` keeps the text the workbook held.

Two source forms are accepted: `YYYYMMDDHH` (every year except 2004) and `YYYY-MM-DD HH`
(2004), both with hours 01-24. There is no free-form fallback. A workbook with any row
stamped hour 00 is refused, because no archive from 2001 to 2026 uses that convention. A
timestamp in any other form becomes `NaT` with a warning, and QC marks the row invalid.
Every hour in a workbook must start inside the archive's year, or the workbook is refused.

Before 0.2.0, the `YYYY-MM-DD 24` rows of 2004 (about one row in 24) did not parse.

## Reuse and rebuilding

Each step works per partition and decides on its own whether a partition is current. A
partition is reused only when its stage version and the fingerprint of its inputs both
match its record. Otherwise it is rebuilt automatically. `--overwrite` (for example
`WORKFLOW_ARGS=--overwrite`, or `nzk-airquality build --overwrite`) only forces the
selected partitions to be rebuilt. Partitions of years and pollutants outside the request
are never touched, so one workspace can hold many years, and adding a year never needs
`--overwrite`.

| Step | Version constant | A partition is current when |
|---|---|---|
| Canonical part (one per workbook) | `CANONICAL_STAGE_VERSION` in `canonical.py` | the archive's sha256, its provisional flag and the stage version match the record, and the part's own `archive_sha256` column agrees |
| Station-year attributes | `ATTRIBUTES_STAGE_VERSION` in `attributes.py` | never reused (it is rebuilt on every run, in seconds) |
| QC partition (year, pollutant) | `QC_STAGE_VERSION` in `qc.py` | the stage version matches, and `inputs_fingerprint` (that year's canonical part records and the QC rules) is unchanged |
| Aggregate partition (year, pollutant) | `AGGREGATE_STAGE_VERSION` in `aggregation.py` | the stage version matches, and `inputs_fingerprint` (the QC partition's fingerprint and version, and the completeness settings) is unchanged |

Each record has a `status` set by the latest run that selected it: `written`, `reused`,
`rebuilt_stale` (inputs, settings or stage version changed, or the file was missing) or
`rebuilt_forced` (for canonical parts, `rebuilt_overwrite`). A canonical part can also be
`reused_without_prior_manifest`, which means `manifest.json` had no record for it, so the
record embedded in the Parquet file was checked and kept. QC and aggregate records,
and the attributes sidecar, also store the `producer` (package version and commit) that
built them. The output lists these under `partition_producers`. The aggregate step
refuses a QC partition that was built by older QC code or from canonical parts that have
since changed. Attributes and Asian dust (황사) days are applied when the
annual table is assembled, on every run, so a crosswalk fix or a new dust list reaches the
table without rebuilding any partition.

The assembled tables (monthly and annual) take only the aggregate partitions built at the
current aggregate and QC stage versions. A partition of an unrequested year left by older
code, as in a workspace upgraded from 0.1.0, stays on disk but is left out of them with a
warning and listed under `outdated_partitions` in the aggregate manifest until its year is
rebuilt. Its values were made by other rules, and its column types (0.1.0 stored some
counts and means as nullable `Int64`/`Float64`) would otherwise change the types, and so
the bytes, of every table assembled with it, including an output of other years.

**Rule for developers.** Bump a module's `*_STAGE_VERSION` whenever its output values or
columns can change, so that partitions built by the old code are rebuilt. In 0.2.0 the
canonical, attributes and aggregate steps are at 2 and QC at 3 (QC 2 was a development
version whose stuck rule also masked readings held at the instrument's ceiling).

## Downloads

```bash
make scrape START_YEAR=2014 END_YEAR=2025   # omit the years for 2001 to the latest
make stations                               # needs DATA_GO_KR_API_KEY
```

Annual ZIP files and `metadata.json` go to `data/raw/airkorea/hourly_finalized/`.
`metadata.json` keeps one record per year for the file on disk:

- `provisional` and `downloaded_at_utc` describe the file when it was fetched, and never
  change while the same file is reused. What the index page says today goes in
  `page_provisional_now`, with `index_checked_at_utc`. A year without a record counts as
  provisional.
- A reused archive's sha256 is checked against its record, and every download is checked
  with a ZIP CRC test.
- When AirKorea marks a year final that was downloaded provisional, `scrape` (and `build`)
  downloads the final file and checks it. Only then does the old file move to
  `hourly_finalized/superseded/airkorea_hourly_finalized_<year>_<first 8 hex digits of its
  sha256>.zip` and enter the record's `history`. Nothing is deleted.
  `--no-refresh-provisional` keeps the provisional file.
- Interrupted `.part` files resume when the server supports byte ranges. `metadata.json`
  is saved after every year, so a failure part way through a range leaves it describing
  the files on disk.
- When AirKorea cannot be reached, `build` uses the archives already on disk, with a
  warning, as long as every requested year has a file and a record.

`make stations` archives the station registry once, with a `.metadata.json` beside it
(retrieval time, rows, sha256). It refuses to replace an existing snapshot without
`--overwrite`, and `build` fetches it only when it is absent. The snapshot is the
coordinate source for every year, so it stays frozen (see Step 1).

## Step 1: canonical row-preserving merge and coordinate crosswalk

```bash
make canonicalize
```

### Canonical parts

Each XLSX member of a year's archive becomes one Parquet part with exactly the
workbook's rows:

```text
data/interim/air_quality/raw_merged/
  manifest.json
  year=YYYY/part-NNNN.parquet
  year=YYYY/nonnumeric-NNNN.parquet   (only when a pollutant cell held text)
```

The canonical schema (version 2.0.0) has these columns:

- `schema_version`, `source_record_id`, `reporting_year`, `station_id`, `datetime`,
  `observation_start`, `measurement_datetime_raw`
- `region`, `network_type` (the archive's 망 column), `station_name`, `address`
- `SO2`, `CO`, `O3`, `NO2` (ppm), `PM10`, `PM25` (µg/m³)
- `source_archive`, `source_member`, `source_row_number`, `archive_sha256`,
  `archive_provisional`.

This is the one full, row-preserving table in the workflow. Later steps carry only what
they need plus `source_record_id`, which traces every value back here.

- A pollutant column whose header names a unit must be in the canonical unit, or the
  workbook is refused.
- A pollutant cell that is not a number is stored as missing. Its text goes to the
  `nonnumeric` file and its count to the part's record.
- A pollutant is listed as present only when its column holds at least one number,
  because the 2014 workbooks have a PM2.5 header over an empty column.
- Each archive is hashed and checked against `metadata.json`, and a mismatch stops the step.
  A year without a record is written with `archive_provisional=True` and a warning, so its
  rows never count as analysis-ready.
- Only archives named `airkorea_hourly_finalized_YYYY.zip` (or listed in
  `metadata.json`) are read, never `superseded/`, and two archives for one year are
  refused.

The manifest records, for each part, its archive, checksum, provisional flag and where
the flag came from (`metadata` or `assumed_no_metadata`), its rows, date range, unparsed
timestamps, headers, unit labels and non-numeric cells, plus the time convention above.

### Station-year coordinates

The archives carry a station code, name and address but no coordinates. The station
registry (data.go.kr dataset 15073877) carries coordinates but no station code. Each
station-year is matched on whole address tokens, and nothing is guessed.

**Address tokens.** An address is normalized (NFKC, lower case), its parenthesized and
bracketed notes are dropped, it is split on whitespace, and punctuation is removed from
each token except `-` (which joins lot numbers such as `2169-1`). The first token, the
province, is mapped to one match key, because the archive years and the registry write
provinces differently:

- 서울특별시, 서울시 and 서울 share one key, and so do the long and short forms of every
  other province.
- 강원도 became 강원특별자치도 in June 2023, and 전라북도 became 전북특별자치도 in January
  2024.
- The registry retrieved on 2026-07-01 writes every Gwangju and Jeonnam station under
  전남광주통합특별시. Gwangju, Jeonnam and 전남광주통합특별시 share one key. That is safe
  because Gwangju's 구 names and Jeonnam's 시/군 names do not overlap, so the district
  token still tells them apart.

**Rules, in order.** The first rule whose candidates give exactly one coordinate wins:

1. `address_exact`: the token lists are equal.
2. `name_address_prefix`: the same station name, and one token list is a whole-token
   prefix of the other with at least 3 shared tokens. Because tokens are compared whole,
   `덕수궁길1` never matches `덕수궁길15`.
3. `name_address_district_renamed`: the same station name and province, an Incheon
   district renamed on 2026-07-01 (중구 to 제물포구 or 영종구, 동구 to 제물포구, 서구 to
   서해구 or 검단구), and the rest of the address a whole-token prefix. In 2021 this
   locates 14 Incheon monitors.

Anything else stays unresolved, with no coordinates:

- `name_only_with_address_change`: a station with the same name exists at another
  address. It may have moved, or it may be another city's station (in 2021, Busan's
  부곡동 and Chungbuk's 송정동 have namesakes in Ulsan). The candidate's address is kept in
  `current_registry_address`, but its coordinates and registry fields are never used.
- `unmatched`: no candidate.
- `site_installed_after_year`: the address matched, but the registry says the site was
  installed after the data year. The 2014-2022 archives carry an address snapshot from
  2023 or later (735133's 2014 file already shows its 2024 site), so the registry's
  installation year is the only dated evidence that a station has moved since. In 2021
  this applies to three analysis-ready monitors: 422155 태전동 (installed 2023), 534112
  백석동 (2023) and 735133 팔봉동 (2024).
- `multiple_identities_within_year`: the station-year is listed under more than one
  station name or address. One point cannot stand for the annual mean of a monitor that
  moved, and a renaming at an unchanged address counts too. A difference in network type
  alone does not. There are none in 2005 or 2021, one in 2018 (533112) and six in 2025
  (131192, 131551, 132113, 339121, 541111, 632521). Four of these seven are analysis-ready
  PM2.5 monitors (533112, 339121, 541111, 632521). Annual means are not split by address period (open
  work in [`roadmap.md`](roadmap.md)), so these stay unlocated.

`coordinate_match_confidence`:

| Value | Meaning |
|---|---|
| `authoritative` | Coordinates from an annual-report station appendix, supplied with `--historical-stations` |
| `high` | `address_exact`, or rule 2 or 3 where the shorter address names a building: a lot or building number on its own (`2169-1`, `산164-1`, `85번지`) or written onto a road, 동 or 지하 (`성당로30길55`, `월평동160-5`) |
| `medium` | Rule 2 or 3 where the shorter address stops at a village or a road (`경기 포천시 관인면`, `대구 서구 평리3동`). The station's identity is not in doubt, only how precisely it is sited |
| `unresolved` | No coordinates. `coordinate_match_method` says why |

Registry fields (`registry_station_name`, `registry_installation_year`,
`registry_latitude`, ...) are joined only to station-years matched by address (rules 1-3,
and `site_installed_after_year`), never through a name-only candidate. A non-missing
`registry_address` marks the joined rows.

On the 2021 archive, 494 of the 511 analysis-ready PM2.5 monitors are located (96.7%,
against 348 in 0.1.0), 468 with `high` confidence and 26 with `medium`. The 17 unresolved are 9 name-only
candidates, 5 unmatched and the 3 installed after 2021, and every province has at least
75% located. The attributes sidecar and the output manifest's `coverage` give these
counts for every year built.

**The registry snapshot is frozen.** The snapshot in use was retrieved on 2026-07-01
(673 stations, sha256 `7efa56c37e5cb5c88421beff54bb829c7ab6a1da4f5556b9c6bb9addf32ac119`).
On every run its sha256 and row count are recomputed and, when its `.metadata.json` is
present, must match that file. Its file name, sha256, retrieval time (from the
`.metadata.json`, or else the snapshot's `registry_retrieved_at_utc` column) and row
count are recorded in the attributes sidecar and in the output manifest
(`inputs.registry`), so the coordinates of a run can be reproduced. Refresh it only
deliberately (`python -m nzk_airquality.scrape.stations --overwrite`), because a new
snapshot can move or unlocate stations in every year. A new workspace has no snapshot, so `build`
fetches the registry of that day, and its coordinates and counts can differ from the
2026-07-01 numbers in these docs. A sha256 in `inputs.registry` other than the one above
says so (aq-L5).

**Coordinates are where the station is now.** A registry match places a station-year at
the station's site on the snapshot date, which `coordinate_vintage` records
(`2026-07-01`). For 2014-2022 that is also the site the archive's own address describes,
since those archives carry a 2023 or later address snapshot. The installation-year rule
catches the moves the registry dates.

**Years before 2014 are not intended for the comparison with InMAP** unless
annual-report coordinates are supplied. Their archives have no 망 column and give
lot-number addresses at 동 level (`서울 중구 서소문동`), which rarely match the registry's
road-name addresses. In 2005, 34 of 246 station-years are located, and 25 of the 192
analysis-ready PM10 monitors. PM2.5 starts in 2015, and APHIAM compares InMAP with the 2021
measurements. Coordinates transcribed from the Air Environment Annual Report
(대기환경연보) station appendix can be supplied as a CSV:

```text
station_id,year,latitude,longitude
111122,2005,37.570000,126.990000
```

An optional `report_year` column names the report a row came from (default: `year`).

```bash
nzk-airquality build --historical-stations path/to/stations.csv
make canonicalize WORKFLOW_ARGS="--historical-stations path/to/stations.csv"
```

These rows override the registry match, with confidence `authoritative`,
`coordinate_source` `annual_report` and `coordinate_vintage` the report year. The
attributes are rebuilt on every run, so pass the CSV on every build. A build without it
drops those coordinates again. Its sha256 is recorded in the sidecar and the manifest.

**2015-2020 PM2.5 exceed APHIAM's 5% limit.** APHIAM's `check-package` reports a problem
for every year in which more than 5% of the analysis-ready PM2.5 monitors have no
coordinates, and its comparison step stops at the same share
(`compare.max_unlocated_share`, default 0.05) for the evaluation year. From the
registry alone these years are above it:

| Year | Ready PM2.5 monitors without coordinates |
|---|---|
| 2015 | 9 of 90 (10.0%) |
| 2016 | 14 of 130 (10.8%) |
| 2017 | 16 of 170 (9.4%) |
| 2018 | 21 of 253 (8.3%) |
| 2019 | 20 of 356 (5.6%) |
| 2020 | 21 of 394 (5.3%) |

2021-2025 are below it (3.3%, 3.3%, 1.7%, 0.7%, 0.5%). Of the 101 unlocated station-years
of 2015-2020, 35 match no registry station, 34 match one by name only while the address
changed, 31 are at sites the registry dates after the data year and 1 has several
identities in the year. Coordinates dated to the data year, such as the annual report's,
would place them. An output that includes 2015-2020, such as the quick start's 2014-2025
build, therefore fails `check-package`, and a comparison for one of those years stops.
No multi-year comparison uses them for now. If one is planned, they get annual-report
coordinates (`--historical-stations`) rather than a higher threshold in APHIAM (aq-L4 in
[`decisions.csv`](decisions.csv)).

### Station type and region

`station_type` and `station_area` come from the archive's 망 labels for the year
(`historical_network_type`, with `station_type_source` `archive`):

| 망 label | `station_type` | `station_area` |
|---|---|---|
| 도시대기 (urban air) | `background` | `urban` |
| 도로변대기 (roadside) | `traffic` | `urban` |
| 교외대기 (suburban air) | `background` | `suburban` |
| 국가배경농도 (national background) | `background` | `rural` |
| 국가배경농도 and 교외대기 together | `background` | `rural` |
| 항만 (port) | `industrial` | `unknown` |
| any other label or combination | `unknown` | `unknown` |

Four background stations (238191 저구리, 534461 파도리, 831481 석모리, 831491 덕적도)
are listed twice an hour, under both 국가배경농도 and 교외대기, in the 2023-2026 archives.
Each is one identity and, after QC, one series. Before 2014 there is no 망 column, so the
registry's current label is used, but only for a station-year located by an address match
(rules 1-3, with `station_type_source` `registry_current`). Otherwise it is `unknown`
(`none`).

`admin_region` is the ISO 3166-2:KR code of the province the archive address names in
the data year (KR-11 Seoul to KR-50 Sejong, with Gwangju KR-29 and Jeonnam KR-46 kept
separate). 군위군 moved from 경북 to 대구 on 2023-07-01, but the 2020-2022 archives
already write 대구, so its station 437561 is KR-47 before 2023. A station-year whose rows
name more than one province gets none.

### Outputs

```text
data/interim/air_quality/airkorea_station_crosswalk.csv
data/processed/air_quality/airkorea_monitor_year_attributes.{csv,parquet}
data/processed/air_quality/airkorea_monitor_year_attributes.json
```

The JSON sidecar records the stage version and producer, the table's sha256, the
registry snapshot and any annual-report file, and per year the counts by match method,
by confidence and by `admin_region`.

## Step 2: hourly QC

```bash
make qc
```

Output:

```text
data/processed/air_quality/hourly_qc/
  manifest.json
  year=YYYY/pollutant=POLLUTANT/air_quality_hourly_qc.parquet
```

QC reads only the canonical table: the monitor id, the reporting year, the hour start, the
pollutant and, for PM, the station's other PM size fraction from the same source row. It
reads no coordinates, no attributes table and no meteorology (no AirKorea workbook from
2001 to 2026 has a weather column), so a crosswalk fix cannot change a QC result.

Every rule that compares hours runs on one value per (reporting year, monitor,
`observation_start`), built from the rows that are not invalid. Identical twins
collapse, and a blank twin is not a conflict. Neighboring hours are found by exact time
offsets (t - 1 h, t + 1 h), never by row position. Nothing is imputed, so an hour whose
neighbor is absent is not scored by a rule that needs it. Values are cast to float64
before any comparison.

### What masks `value_analysis`

`value_analysis` is `value_raw` masked only for invalid (null) values and stuck PM
instruments. Every other QC result is a qualifier flag, which marks a value that "produced
a numeric result but it is qualified in some respect" and keeps it (US EPA 2017 QA
Handbook Vol. II, §17.3, and the AQS qualifier codes). Counts are rows in the 2021 hourly
QC (PM2.5 / PM10).

| Flag | Rule | `qc_status` | 2021 |
|---|---|---|---|
| `flag_missing` | Blank, NaN, `-999` or `-9999`, or a timestamp that did not parse | `invalid` | 302,620 / 272,174 |
| `flag_negative` | A value below 0 that is not a sentinel (seven PM10 hours in 2001-2003, none since) | `invalid` | 0 / 0 |
| `flag_monitor_missing` | No monitor id | `invalid` | 0 / 0 |
| `flag_duplicate_conflict` | More than one distinct reported value for one monitor-hour | `invalid` | 0 / 0 |
| `flag_stuck` | PM only: 24 or more valid hours of one value above the resolution floor (config key `resolution_floor`: PM2.5 3, PM10 5 µg/m³) and below the upper-range floor (PM2.5 500, PM10 900 µg/m³), or exactly 0 for 72 or more hours | `stuck_instrument` | 0 / 0 |

`flag_stuck` and the qualifier flag `flag_flatline` (below) form a lack-of-change check (EPA
QA Handbook Vol. II, 2017, section 17): a run of one value above the resolution floor is
flagged as a flatline at 12 hours or more and, for PM below the upper-range floor, masked
as a stuck instrument at 24 hours or more, as is a run of exactly 0 for 72 hours or more.

A run of one value continues across gaps of up to 6 hours between valid hours (at most 5
missing or invalid hours in between). A longer gap ends it. Every 2021 run of 24 hours or
more is at or below the floor and none is 72 hours of zeros, so 2021 has no stuck hours.
In 2005, PM10 has 1,764 stuck hours at 25 monitors (735123 reads 0.0 for 165 h, and
238123 reads 60 for 85 h). The largest change to a 2005 annual mean is +1.65 µg/m³ (735123), and
the 192 analysis-ready monitors stay ready.

A run held at or above the upper-range floor is never stuck, however long it lasts. It is
a reading at the instrument's ceiling, and it keeps its value with the `flag_range_limit`
qualifier flag. In the Asian dust event of 2002-03-21 to 2002-03-22, when 140 monitors
reached 900 µg/m³ or more, 437371 read exactly 995 PM10 for 24 hours. Masking those hours
would lower its 2002 annual mean from 42.28 to 39.05 µg/m³. It is the only such run in
2001-2010 and 2015-2025.

### Qualifier flags, which never mask

A qualifier flag keeps the value. The `qc_status` value for such an hour is still
`review`.

| Flag | Rule | 2021 |
|---|---|---|
| `flag_duplicate` | The monitor-hour has more than one row (identical or blank twins) | 0 / 0. Set for the dual-listed background stations from 2023 |
| `flag_extreme` | Above PM10 2000 µg/m³, PM2.5 1000 µg/m³, 2 ppm for SO2, O3 and NO2, or 50 ppm for CO | 0 / 0 |
| `flag_flatline` | 12 or more valid hours of one value above the resolution floor (PM2.5 3 and PM10 5 µg/m³, 0.003 ppm for SO2, O3 and NO2, 0.3 ppm for CO) | 52 / 95 |
| `flag_range_limit` | At least 900 (PM10) or 500 (PM2.5) µg/m³ and equal to the value an hour before or after | 0 / 270 |
| `flag_spike` | Values exist at t - 1 h and t + 1 h, and the value exceeds the higher of them by at least the minimum excursion (PM2.5 30 and PM10 50 µg/m³, SO2 0.1, CO 5, O3 0.15 and NO2 0.15 ppm) and is at least 3 times it | 105 / 159 |
| `flag_dropout` | The mirror rule: at least the minimum excursion below the lower neighbor, and at most a third of it | 5 / 22 |
| `flag_copollutant_checked` | PM2.5 only: a spike or dropout whose same-row PM10 has values at t - 1 h, t and t + 1 h | spikes 99 / -, dropouts 5 / - |
| `flag_spike_unconfirmed` | Checked, and PM10 did not move the same way by at least 50% of the excursion | spikes 9 / -, dropouts 0 / - |
| `flag_pm25_gt_pm10` | PM2.5 above the same row's PM10 by more than 10 µg/m³ | 13 / - |

The spike and dropout flags are a rate-of-change check (EPA QA Handbook Vol. II, 2017,
section 17). The **PM2.5-PM10 consistency check** confirms a one-hour PM2.5 excursion with
the station's PM10. PM10 includes PM2.5, so a real PM2.5 excursion must show in PM10. PM10
and PM2.5 are two columns of one AirKorea source row, so the partner value is from the
same station and hour by construction. No coordinates are involved. The partner's own
invalid values are left out exactly like the pollutant's. PM10 is not checked against
PM2.5 (aq-Q5), because a coarse burst (dust, road dust, construction) moves PM10 alone.

The **extreme** limits are range-check limits (plausibility upper limits), and they only
flag. In the Asian dust events of 2002, 2006, 2007 and 2010, when 70-130 monitors passed
1,000 at once, 228 real PM10 hours exceed 2000 µg/m³ (maximum 3,355). The **range limit**
(`flag_range_limit`) marks readings capped at the instrument's ceiling, the top of its
upper measurement range or full scale. Two Gunsan monitors read exactly 985 PM10 for 12-13
hours on 2021-03-29, and older years pile up at 999 and 1000. The true value is at least
the reading, so it is kept and counted, however long it is held. The **resolution floor** keeps
flatline and stuck runs off the integer resolution of PM (85% of the 0.1.0 flatline hours
in 2021 PM2.5 sat at 0-3 µg/m³) and the 0.001 and 0.1 ppm steps of the gases (0.1.0
flagged 46% of SO2 hours and 30% of CO hours as flatlines).

Masking the unconfirmed spikes and dropouts would move a monitor's 2021 hourly mean by at
most 0.006 µg/m³, so they stay flags. The annual table
reports a sensitivity annual mean without them (Step 3).

### Status and columns

`qc_status` is `invalid` for an invalid row, else `stuck_instrument`, else `review`
when any qualifier flag is set, else `pass`. Invalid rows get no time-series flags.
`qc_flags` names the flags that are set, `|`-joined, and `run_hours` is the length of the
run of one value the hour belongs to.

The partition holds one row per canonical row: `source_record_id`, `reporting_year`,
`station_id`, `datetime`, `observation_start`, `measurement_datetime_raw`, `pollutant`,
`unit`, `value_raw`, `value_analysis`, `archive_provisional`, `qc_status`, `qc_flags`, the
fourteen `flag_*` columns and `run_hours`. Descriptive and provenance columns stay in the
canonical table, reachable through `source_record_id`.

The manifest states the masking rule and records, per partition, the rules' sha256, the
input fingerprint, the producer, the `qc_status` and flag counts, and `max_rss_mb`. That
is the peak memory of the whole process when the partition was finished. It includes
earlier steps and partitions of the same run, so it is an upper bound on the partition's
own peak. Runs that select different years can leave partitions built with
different rules in one folder. `rules_by_sha256` and `partitions_with_other_rules` show
which, and the output step refuses a table whose years were checked with different rules.

A custom `--config` with a `model` or `spatial` section is refused, and one with the 0.1.0
keys `bounds`, `jump_minimum` or `jump_multiplier` is refused with the names of the keys
that replaced them.

**Cost.** 2021 PM2.5 (5,248,248 rows) takes about 6 seconds and peaks at 2.5 GB of
memory. 0.1.0 took 275 seconds and 22.9 GB.

### Why nothing else is masked

The National Institute of Environmental Research (NIER) finalizes the archive, and the
hours it invalidates are already blank (from 2014) or `-999` (2001-2013). Outside
standards point the same way. The EPA QA Handbook Vol. II (EPA-454/B-17-001, 2017,
section 17.1) treats an outlier as valid until there is an explanation for invalidating
it, and 40 CFR 50 Appendix N excludes data only through documented exceptional events. A
stuck sensor is an explanation. A model residual or a disagreeing neighbor is not. What
finalized data can still show is a one-hour excursion on one channel that returns to its
previous level, and the spike, dropout and consistency-check flags count those. Masking on
any qualifier flag would be a new masking rule, a modeling choice for the project owner,
recorded in [`decisions.csv`](decisions.csv).

### Review of 2026-12-11

This review rebuilt 2021 from a fresh download to check what each rule reads and how much
it moves the annual means. It also compared the method with agency practice. The build (`make scrape` and `make
stations`, then `python -m nzk_airquality.workflow all --years 2021 --pollutants PM10
PM25`) reproduces every 2021 count in the tables above. Its registry snapshot had 674
stations.

- **QC does not change the 2021 annual means.** No 2021 hour is masked apart from NIER's
  own blanks. The stuck, negative and conflict masks are all 0, so `annual_mean` is the
  mean of every reported value.
- **NIER's blanks do not remove high-PM hours.** PM2.5 is blank in 2.3% of the hours
  whose same-row PM10 is at most 50 µg/m³, and in 0.5% of those above 600. Where PM2.5 is
  blank the same row's PM10 has a median of 17 µg/m³, against 28 where it is present. So
  the blanks are unlikely to pull the annual means down.
- **The inputs.** A rule looks at the hour's value, its own neighboring hours, the length
  of a run of one value, or the same row's other PM size fraction. No rule reads a rolling
  mean, another station or a coordinate. Only the partner PM value is not independent. Both columns come from one station's row, so a
  fault they share (logger, power, shelter) can confirm itself. It sets flags only, so it
  cannot move `annual_mean`.
- **PM10 is no longer checked against PM2.5 (aq-Q5).** In 2021, 140 of the 169 PM10
  excursions with PM2.5 values around them were unconfirmed. Their median PM2.5/PM10
  ratio was 0.12, against 0.69 for the 29 confirmed ones. That points to coarse dust, not
  a fault. Leaving them out lowered `annual_mean_excl_unconfirmed_spikes` by up to
  0.14 µg/m³ (0.003 on average) at 70 of the 524 analysis-ready PM10 monitors. For PM10
  that column now equals `annual_mean`.
- **Runs at the resolution floor.** A run of one value at or below the floor (PM2.5 1-3,
  PM10 1-5 µg/m³) is never flagged, and only exactly 0 is masked, at 72 hours. In 2021,
  2,170 PM2.5 hours at 38 monitors and 289 PM10 hours at 7 monitors sit in such runs of
  24 hours or more, and none reaches 72 hours. At that level a run is more likely clean
  air at the instrument's resolution than a fault, so the rule stays.
- **The year boundary.** Runs are counted within a reporting year, so a stuck run across
  New Year is masked only if 24 hours of it fall in one year, and the first and last hour
  of a year are not scored for spikes. This can leave a stuck hour in but never removes a
  real one.
- **PM2.5 above PM10.** NIER's flag J002 marks any hour with PM2.5/PM10 above 1. That is
  68,249 of the 4,874,408 hours of 2021 with both values (1.4%), against 13 above the
  10 µg/m³ tolerance here. NIER keeps those hours in the finalized archive, and they stay
  flags here.
- **Completeness (aq-A2).** One reviewer quoted NIER's guideline as counting a year valid with
  75% of its hours (6,570 in 2021). The guideline text could not be read to confirm it.
  No analysis-ready 2021 monitor falls below it. The lowest have 7,461 PM2.5 and 7,839
  PM10 hours. The four-quarter rule is stricter the other way. 67 PM2.5 and 48 PM10
  station-years with 6,570 or more valid hours are not analysis-ready, because one quarter
  has fewer than 75% valid days. APHIAM can filter on `hours_valid` to apply NIER's rule.
- **Practice.** NIER finalizes the archive and invalidates hours itself. The EPA QA
  Handbook Vol. II (2017, section 17) treats an outlier as valid until there is an
  explanation, and 40 CFR 50 Appendix N excludes data only through documented exceptional
  events. The rules here are the standard range, rate-of-change, lack-of-change and
  cross-pollutant checks. Reviews from three angles (atmospheric science, network QA and
  health-impact modeling) found no case for a model-based or neighbor-based check, as a
  mask or as a flag (aq-Q2, aq-Q3).

### History

Until 0.2.0 this step also fitted an out-of-fold random forest per year and pollutant and
flagged hours with a large residual. It masked a flagged hour when monitors within 25 km
could be compared and none of them had a large residual at the same hour (the spatial
confirmation step). Without located neighbors the hour stayed a flag. Both were removed in
0.2.0, together with the one-sided jump rule and scikit-learn. The last commit with them
is `a2d2d9e` (`features.py`, `anomaly_model.py`, `spatial_validation.py`). The method
review of 2026-11-12 found:

- The forest was a persistence model. The previous hour carried 92% of its permutation
  importance, and out of fold it was no better than "value = previous hour" (PM2.5 mean
  absolute error 3.256 against 3.204 µg/m³) and much worse in Asian dust (PM10 RMSE 28.5
  against 11.1), because it cannot predict above its training targets: it predicted at
  most 202 for hours that reached 1,985.
- Its inputs were partly made up. Missing lags were filled with the median (14 µg/m³), so
  the first hour after a gap was masked 12-13 times as often as other hours, and the 213
  of 615 monitors without coordinates were all placed at one median location. 16-22% of
  its flags changed with the random seed or the training sample.
- The spatial step made masking follow network density, not the data: 0.391% of valid
  PM2.5 hours were masked at monitors with 1-2 neighbors, against 0.030% at those with
  more than 40 (13 times), and unlocated monitors were never masked.
- The masked hours looked like real pollution: masked PM2.5 hours moved with the same
  station's PM10 84% of the time, against 88% for large unflagged changes.
- It peaked at 22.9 GB of memory per pollutant-year.

In 2021 the forest and spatial step masked 4,603 PM2.5 and 7,366 PM10 hours. Removing
them is the only change to 2021's masks. The review of 2026-12-11 (above) found no case for
bringing the forest back, as a mask or as a flag.

## Step 3: monthly and annual PM aggregation

```bash
make aggregate
```

**Monitor-hours.** The hourly QC rows are first collapsed to one row per (reporting
year, monitor, `observation_start`, pollutant). A missing value (blank or a sentinel)
never enters a mean, an hour is masked when any of its rows was masked (so averaging
twins can never undo a mask), and each flag is set when any row has it.

**Monthly tables.** `air_quality_monthly_raw` averages `value_raw` and
`air_quality_monthly_qc` averages `value_analysis` per monitor-month, with the hours
behind each mean and the hour completeness. Neither averages a `-999`.

**Annual PM means.** The rule follows the structure of 40 CFR 50 Appendix N:

1. A day is valid when at least 18 of its 24 hours (75%) have a value after QC.
2. A quarter is valid when at least 75% of its calendar days are valid.
3. `annual_mean` is the mean of the four quarterly means.
4. `analysis_ready` requires all four quarters to be valid and the archive to be
   finalized (not provisional). `annual_mean` is missing unless it holds.

Incomplete estimates stay in diagnostic columns (`annual_mean_quarter_weighted_available`,
`annual_mean_valid_days_available`). `aggregation_method` records the rule, and the
output step refuses any settings other than 0.75, 0.75 and 4 quarters, which is what
`analysis_ready` and `annual_mean` mean in `aphiam/airquality-obs/2`.

The four-quarter requirement stays because a missing quarter biases the mean. Over the
511 complete 2021 PM2.5 monitors, the mean of three quarters differs from the four-quarter
mean by -2.06 µg/m³ when Q1 is dropped, -0.04 for Q2, +2.52 for Q3 and -0.41 for Q4, and
Q3 is the quarter missed most often. The 64 monitors with three valid quarters are mostly
new installations. The quarter-weighted and valid-day means differ by -0.002 µg/m³ on
average, so the averaging choice does not matter.

The rule follows the US structure (40 CFR 50 Appendix N) only. The completeness rule
NIER applies to annual means in the Air Environment Annual Report (대기환경연보) was not
retrieved, so the two have not been compared. The comparison is open work in
[`roadmap.md`](roadmap.md).

**Hour counts.** The annual table counts the collapsed monitor-hours that start inside the
reporting year:

| Column | Hours |
|---|---|
| `hours_observed` | with a reported value (not blank, NaN or a sentinel) |
| `hours_valid` | with `value_analysis`: the hours the means use |
| `hours_invalid_nonmissing` | with a reported value that is invalid (negative, conflicting duplicates, no monitor id) |
| `hours_masked_stuck` | masked as a stuck instrument |
| `hours_review` | valid, with at least one qualifier flag |
| `hours_spike` | spikes and dropouts |
| `hours_spike_unconfirmed` | spikes and dropouts the PM2.5-PM10 consistency check did not confirm (PM2.5 only, 0 for PM10) |
| `hours_range_limit`, `hours_extreme`, `hours_flatline` | with that qualifier flag |

**Sensitivity annual means.** They never replace `annual_mean`, and each is missing
unless its own recomputation meets the readiness rule:

- `annual_mean_excl_unconfirmed_spikes`: the same rule with the unconfirmed spikes and
  dropouts also left out. PM10 is not checked (aq-Q5), so for PM10 it equals `annual_mean`.
- `dust_days` and `annual_mean_excl_dust`: the same rule without the days of an official
  Asian dust (황사) list, a sensitivity case analogous to the exclusion of exceptional
  (natural) events under 40 CFR 50 Appendix N. Dust days are removed from the daily means
  and from each quarter's expected days, so completeness is judged on the days that
  remain. Dust hours are never masked and never leave `annual_mean`.

Both dust columns are present but missing unless an official list is supplied, and no
list ships with the package. A list is a CSV with a `date` column (YYYY-MM-DD, Korean
calendar day) and optionally an `admin_region` column (ISO 3166-2:KR codes, matched to
each monitor's `admin_region`). It needs a source record `<list>.csv.source.json` beside
it with `url`, `publisher`, `retrieved_at`, `period_start` and `period_end` (the days the
list covers), and optionally `sha256`. A list without a source URL, or with dates outside
its declared period, is refused. Only reporting years the period covers from 1 January to
31 December get values. In other years a day missing from the list would be unknown
rather than dust-free, so both columns stay missing.

```bash
nzk-airquality build --dust-days path/to/kma_dust_days.csv
make aggregate WORKFLOW_ARGS="--dust-days path/to/kma_dust_days.csv"
```

In the method review, leaving out the 21 official 2021 dust days lowered 2021 PM2.5
annual means by 0.58 µg/m³ on average (3.4%, at most 1.31) and PM10 means by 4.36 µg/m³.

Outputs:

```text
data/processed/air_quality/air_quality_monthly_raw.parquet
data/processed/air_quality/air_quality_monthly_qc.parquet
data/processed/air_quality/airkorea_annual_pm_monitor.{parquet,csv}
data/processed/air_quality/airkorea_annual_pm_monitor.json
data/processed/air_quality/aggregates/manifest.json
data/processed/air_quality/aggregates/partitions/year=YYYY/pollutant=POLLUTANT/
```

The annual table carries the means, completeness statistics, hour counts, sensitivity
annual means, and the station-year attributes from Step 1 (coordinates, match provenance,
station type, region). Its JSON sidecar records the table's sha256, the settings, the QC
rules, the attributes and dust-list records, and for each partition the QC record, the
source archive and the producer. The output is written from the table and the sidecar.
PM2.5 values start in 2015, so earlier archives contribute only PM10.

## Output for APHIAM

`make build` finishes by writing the annual table, limited to the requested years, in the
[`aphiam/airquality-obs/2`](handover.md) shape. APHIAM samples its InMAP PM2.5 field at
these stations and computes the residuals. Selecting the stations to compare, and any
data fusion (an interpolated residual surface), are APHIAM's comparison step, not this
package's.

## Decisions

The method review of 2026-11-12 made the calls that the code applies. Each is a row of
[`decisions.csv`](decisions.csv). On 2026-12-10 Claude marked them decided on the project
owner's delegation, for him to review: the masks and qualifier flags (aq-Q1 to aq-Q4),
Asian dust in `annual_mean` (aq-A1), the completeness rule (aq-A2), and the station
locations, types and registry snapshot (aq-L1 to aq-L3, aq-L5). The same day it closed the
two that had stayed open. No official Asian dust list is obtained for now (aq-A3), and the
2015-2020 PM2.5 locations wait until a multi-year comparison is planned (aq-L4). After
the review of 2026-12-11, PM10 is no longer checked against PM2.5 (aq-Q5), decided by
Claude on his delegation, for him to review.
