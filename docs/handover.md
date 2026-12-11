# Output for APHIAM: `aphiam/airquality-obs/2`

`nzk-airquality build --output-dir <dir>` writes two files into `<dir>`:

```text
manifest.json
annual_monitor_means.parquet
```

APHIAM reads `manifest.json` first and refuses it unless `schema` is
`aphiam/airquality-obs/2` (or version 1, which it still reads for one release). Paths in
the manifest are relative to the manifest itself.

The table holds only the years requested from `build` (`--start-year`, `--end-year`)
and the pollutants that get annual means, whatever else the workspace has built.

## The table

The table has one row per monitor, year and pollutant, and its key
`(station_id, year, pollutant)` is unique. The first eight columns are the schema's required
columns.

| Column | Type | Meaning |
|---|---|---|
| `station_id` | string | AirKorea station code |
| `year` | int64 | Calendar year of the source archive |
| `pollutant` | string | `PM25` or `PM10` |
| `unit` | string | `ug/m3` |
| `annual_mean` | float | Annual mean concentration, missing unless `analysis_ready` |
| `analysis_ready` | bool | All four quarters meet the completeness rule and the archive is finalized |
| `latitude`, `longitude` | float | WGS84 decimal degrees for that monitor in that year. Missing when the station could not be located without guessing |

A row is usable for the comparison with InMAP when `analysis_ready` is true and both
coordinates are present. `rows_usable` and `coverage` in the manifest count those rows.

`annual_mean` is the mean of the four quarterly means. A quarter is valid when at least
75% of its days are valid, and a day when at least 18 of its 24 hours have a value after
QC (the structure of 40 CFR 50 Appendix N). Only invalid hours and stuck PM
instruments are left out. Every other QC result is a flag, counted in the optional
columns. Asian dust (황사) days and spikes stay in `annual_mean`. [`workflow.md`](workflow.md) gives
the rules.

Coordinates come from a frozen snapshot of the current station registry and describe
where the station is now (`coordinate_vintage`). A registry match has `high` or
`medium` confidence. `medium` means the archive address stops at a village or a road, so
the station is identified but its siting is less precise. Years before 2014 are mostly
unlocated and are not intended for the comparison unless annual-report coordinates were
supplied (`coordinate_source` `annual_report`).

APHIAM's `check-package` reports a problem for any year in which more than 5% of the
analysis-ready PM2.5 rows have no coordinates, and its comparison step stops at that share
(`compare.max_unlocated_share`) for the evaluation year. 2021-2025 are below it (0.5-3.3%).
2015-2020 are above it, at 10.0%, 10.8%, 9.4%, 8.3%, 5.6% and 5.3%, so an output holding
any of them fails `check-package`. No multi-year comparison uses them for now. If one is
planned, they get annual-report coordinates rather than a higher threshold (aq-L4 in
[`decisions.csv`](decisions.csv)).

## Optional columns

The remaining columns are provenance and diagnostics. APHIAM may ignore any of them, and
a reader should look them up by name, not by position. The main ones follow.

**Station type.** Global InMAP's ground-level cells (Thakrar et al. 2022), about 3.5-28 km
across over Korea, are not meant to reproduce roadside or port concentrations, so **grid
comparisons should leave out `station_type` `traffic` (도로변대기, roadside) and `industrial`
(항만, port)** and report all stations as a sensitivity case.
APHIAM applies that filter. The table keeps every monitor so that `analysis_ready` keeps
one meaning.

| Column | Values |
|---|---|
| `station_type` | `background`, `traffic`, `industrial`, `unknown` |
| `station_area` | `urban`, `suburban`, `rural`, `unknown` |
| `station_type_source` | `archive`, `registry_current` (before 2014, from the registry's label of an address-matched station) or `none` |

The mapping is in [`workflow.md`](workflow.md) (Station type and region).

**Location.**

| Column | Meaning |
|---|---|
| `admin_region` | ISO 3166-2:KR code of the province in the data year (Gwangju KR-29 and Jeonnam KR-46 separate). Missing when the year's rows name several |
| `coordinate_match_method` | How the station-year was located (`address_exact`, `name_address_prefix`, `name_address_district_renamed`, `annual_report_station_code`), or why it was not (`name_only_with_address_change`, `unmatched`, `site_installed_after_year`, `multiple_identities_within_year`) |
| `coordinate_match_confidence` | `authoritative` (annual-report coordinates), `high` (exact address, or a prefix match down to a building or lot number), `medium` (a prefix match that stops at a village or road), `unresolved` (no coordinates) |
| `coordinate_candidate_count` | Registry rows the deciding rule considered (for `multiple_identities_within_year`, the number of identities) |
| `coordinate_source` | `registry`, `annual_report` or `none` |
| `coordinate_vintage` | The date the coordinates describe: the registry snapshot's retrieval date (`2026-07-01`) or the annual report's year |
| `current_registry_address` | The matched registry row's address. For an unresolved row it is the name-only candidate's address, which may belong to a different station |
| `historical_station_name`, `historical_address`, `historical_region`, `historical_network_type` | The station identity the year's archive reports |
| `registry_*` | Fields of the registry row, joined only when the station-year matched it by address |

**Completeness and hour counts.** `valid_quarters`, `valid_days`, `expected_days`,
`day_completeness` (the annual data capture: valid days / expected days), `valid_hours`,
`archive_provisional`, `aggregation_method`, and the means before the readiness rule
(`annual_mean_quarter_weighted_available`, `annual_mean_valid_days_available`). The
`hours_*` columns count the monitor's hours inside the year: `hours_observed`,
`hours_valid`, `hours_invalid_nonmissing`, `hours_masked_stuck`, `hours_review`,
`hours_spike` (spikes and dropouts), `hours_spike_unconfirmed`, `hours_range_limit`,
`hours_extreme` and `hours_flatline` (definitions in [`workflow.md`](workflow.md), Step 3).

**Sensitivity annual means.** Each uses the same completeness rule and is missing unless
its own recomputation is analysis-ready. None replaces `annual_mean`.

| Column | Meaning |
|---|---|
| `annual_mean_excl_unconfirmed_spikes` | Also leaves out one-hour PM2.5 spikes and dropouts that the PM2.5-PM10 consistency check did not confirm. PM10 is not checked (aq-Q5), so for PM10 it equals `annual_mean` |
| `dust_days` | Official Asian dust days in the year that apply to the monitor. Missing unless an official list was supplied that covers the whole year (and, for a list by region, the monitor has an `admin_region`) |
| `annual_mean_excl_dust` | Leaves out those days, with completeness judged on the remaining days. Missing like `dust_days` |

No dust list ships with the package, so the two dust columns are missing unless the
build was given one (`--dust-days`), recorded under `inputs.dust_days`.

## The manifest

| Key | Meaning |
|---|---|
| `schema` | `aphiam/airquality-obs/2` |
| `producer` | `package`, `version`, and `commit` of the nzk-airquality that wrote it, plus whether the checkout had uncommitted changes. `version` is the running code's (`nzk_airquality.__version__`). When the installed package metadata says otherwise (an editable install not reinstalled after a version bump), `installed_version` records it |
| `region` | The study region's display name, `South Korea` (APHIAM shows it to users) |
| `table` | `path`, `format`, `rows`, and `sha256` of the table |
| `required_columns` | The schema's eight required columns, in order |
| `pollutant_units` | Unit per pollutant |
| `years` | Years present |
| `requested_years`, `requested_pollutants` | What `build` was asked for. The table holds only these |
| `coordinates` | The coordinate reference system, EPSG:4326 |
| `annual_mean` | The rule behind `annual_mean` and `analysis_ready`, in words |
| `annual_mean_method` | The `aggregation_method` values in the table |
| `completeness_rule` | `daily_min_fraction` 0.75, `quarterly_min_fraction` 0.75, `required_valid_quarters` 4 |
| `rows_analysis_ready`, `rows_located`, `rows_usable` | Row counts over the table, for a quick check |
| `coverage` | Per year and pollutant: `rows`, `analysis_ready`, `located`, `usable`, `ready_unlocated`, `ready_unlocated_share`, and `by_admin_region` and `by_station_type` (`ready` and `located` per value) |
| `qc` | `config_sha256`, `rules_sha256`, the `rules`, the `stage_versions` of the canonical, attributes, QC and aggregate steps, the `masking` statement, and `flag_counts` per year and pollutant (source rows, `qc_status` counts, flag rows and the `hours_*` totals) |
| `inputs` | `archives` (per year, the file, sha256, provisional flag and its source, download time and URL), `registry` (file, sha256, retrieval time, rows), `historical_stations` (file and sha256, or null when not used) and `dust_days` (file, sha256, source URL, publisher and the period it covers, or null when not used) |
| `partition_producers` | Each distinct producer (version, commit) behind the table, with the partitions it built |
| `source` | The provider and its download page |
| `sources` | The AirKorea finalized-data page and data.go.kr dataset 15073877, plus a dust list when one was used |
| `citations` | The AirKorea observations and the station registry in APHIAM's citation format (title, authors, year, url, type). A dust list is not cited here. It appears only under `sources` |

`requested_years`, `requested_pollutants`, `completeness_rule`, `coverage`, `qc`,
`inputs`, `partition_producers`, `sources` and `citations` were added in 0.2.0. `source`
and the `rows_*` keys stay for compatibility. The `rows_*` counts now cover the requested
years only.

`build` refuses to write an output that the schema cannot describe: a pollutant other
than PM10 or PM25, a unit other than `ug/m3`, a completeness rule other than 0.75 / 0.75 /
4 quarters, a table that does not match the sha256 the aggregate step recorded, or
requested years checked with different QC rules.

## Value changes in 0.2.0

The meaning, type and unit of every required column are unchanged in 0.2.0. Its values
change, and the manifest records why (`producer`, `qc`):

- `annual_mean` no longer has hours removed by the model-based QC of 0.1.0 (History in
  [`workflow.md`](workflow.md)). Recomputed from the 0.1.0 hourly QC with only the 0.2.0
  masks, 2021 means rise by 0.0174 µg/m³ on average for PM2.5 (at most 1.134, at 633311
  매포읍) and 0.0389 for PM10 (at most 2.190), and no monitor changes `analysis_ready`.
  2005 PM10 loses 1,764 stuck-instrument hours.
- More monitors are located: 494 of the 511 analysis-ready 2021 PM2.5 monitors, against
  348 in 0.1.0. Of the 494, 468 are `high` and 26 `medium` confidence.
- Rows cover only the requested years.
- 2004 gains its hour-24 observations.

## Versions

0.3.0 writes version 2. It renamed five names to the terms of APHIAM's glossary and dropped
one. No value changed:

| Version 1 (0.1.0, 0.2.0) | Version 2 (0.3.0) |
|---|---|
| `monitor_id` (required) | `station_id` |
| `site_type` | `station_type` |
| `site_area` | `station_area` |
| `site_type_source` | `station_type_source` |
| `site_type_native` | dropped: `historical_network_type` holds the same 망 labels |
| `coverage[].by_site_type` | `coverage[].by_station_type` |

APHIAM reads version 1 for one more release and renames those names as it reads them. A
region config moves its `schema` to version 2 together with its pin on 0.3.0 or later.

## Changing the schema

Adding optional columns or manifest keys keeps version 2. Renaming a required column, or
changing its type, unit, or meaning, requires `aphiam/airquality-obs/3` and a matching
change in APHIAM. That includes adding a column to `required_columns`, redefining
`analysis_ready` (for example to exclude station types, require coordinates, or relax the
four-quarter rule), and redefining `annual_mean` (for example to exclude dust days or
spikes). Choices like these are made in APHIAM through the optional columns.
