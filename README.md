# nzk-airquality

Downloads AirKorea's finalized hourly monitoring-station data for South Korea, quality-controls
it, and summarizes it into annual PM10 and PM2.5 monitor means. APHIAM reads those means
to check InMAP against observations.

## Quick start

```bash
cd nzk-airquality
make install                              # needs Python 3.11+ and creates .venv
cp .env.example .env                      # add DATA_GO_KR_API_KEY (station registry only)
make build START_YEAR=2014 END_YEAR=2025  # omit the years for the full history from 2001
```

`make build` downloads the annual archives that are missing (or that AirKorea has since
finalized) and archives the station registry once. It then runs the three steps for
PM10 and PM2.5 and writes the output for APHIAM, holding only the requested years, to
`data/processed/air_quality/handover/`. `make help` lists every target.

APHIAM compares InMAP with the station measurements for 2021. An output that holds
2015-2020 fails APHIAM's `check-package`, because more than 5% of those years'
analysis-ready PM2.5 monitors cannot be located from the current registry
([`docs/workflow.md`](docs/workflow.md), Station-year coordinates).

Every step reuses what is already on disk while its inputs and code version are
unchanged, and rebuilds the rest by itself. An interrupted build picks up where it
stopped, and a new release rebuilds what it changed. `--overwrite` only forces a rebuild.

`nzk-airquality build` takes these options (`make build BUILD_ARGS="..."` passes them on):

| Option | Effect |
|---|---|
| `--start-year`, `--end-year` | Inclusive range of years. The output holds only these |
| `--output-dir` | Where the output goes |
| `--no-fetch` | Use only the archives and registry already on disk |
| `--overwrite` | Force the requested years' partitions to be rebuilt |
| `--config` | QC and aggregation settings in place of the packaged `qc.yaml` |
| `--historical-stations <csv>` | Annual-report station coordinates (`station_id,year,latitude,longitude`) for years the registry cannot locate, mainly before 2014 |
| `--dust-days <csv>` | An official list of Asian dust (황사) days with a `<csv>.source.json` record. It fills `dust_days` and `annual_mean_excl_dust` |

**Memory.** Steps work on one year and pollutant at a time. QC of a full pollutant-year
peaks at about 2.5 GB for 2021 PM2.5 (5.2 million hourly rows). The 0.1.0 QC needed 23 GB.
Each QC partition records `max_rss_mb`, the peak memory of the whole process up to the end
of that partition. `build` runs every step in one process, so this is an upper bound on
the partition's own peak and can reflect an earlier step or partition.

## What it produces

| Step | Output, under the workspace root | Make |
|---|---|---|
| Download | `data/raw/airkorea/hourly_finalized/*.zip` with `metadata.json` (checksums, provisional flags at download, history), and `data/raw/airkorea/stations/` (frozen registry snapshot) | `scrape`, `stations` |
| 1. Canonicalize | `data/interim/air_quality/raw_merged/`: one Parquet row per source row, with `observation_start`, plus station-year coordinates, station type and region | `canonicalize` |
| 2. QC | `data/processed/air_quality/hourly_qc/`: rule flags per year and pollutant. Only invalid values and stuck PM instruments are masked, and everything else gets a qualifier flag. No statistical model | `qc` |
| 3. Aggregate | Monthly raw and QC tables, and `airkorea_annual_pm_monitor.{parquet,csv}` with hour counts, sensitivity annual means and data completeness criteria that follow the structure of 40 CFR Part 50, Appendix N | `aggregate` |
| Output for APHIAM | `handover/manifest.json` and `annual_monitor_means.parquet` | `build` |

[`docs/workflow.md`](docs/workflow.md) explains how each step works. The method
decisions are in [`docs/decisions.csv`](docs/decisions.csv), and the open work is in [`docs/roadmap.md`](docs/roadmap.md).
[`docs/handover.md`](docs/handover.md) says what APHIAM may rely on in the output, and
[`docs/data_provenance.md`](docs/data_provenance.md) lists the sources and their terms.

## Using it from APHIAM

APHIAM's region config names this package as Korea's air quality package and runs its
`build` command, for the evaluation year only, in a workspace APHIAM chooses:

```yaml
providers:
  air_quality:
    package: nzk-airquality
    source: git+https://github.com/yh7649/nzk-airquality.git@<full 40-character commit>
    commit: <the same commit>
    command: [nzk-airquality, build, --start-year, "{evaluation_year}", --end-year,
              "{evaluation_year}", --output-dir, "{output_dir}"]
    home_env: NZK_AIRQUALITY_HOME
    schema: aphiam/airquality-obs/2
```

APHIAM refuses a short commit, and a `git+` source that does not end with the pinned
commit. To try a local change before pinning it:

```bash
aphiam install --role air_quality --source air_quality=../NZK/nzk-airquality
```

APHIAM reads only the manifest and the table it names. Sampling InMAP at the stations,
selecting the stations to compare and any data fusion (an interpolated residual surface)
happen in APHIAM's comparison step (`aphiam run compare`). The table's station type,
`station_type`, lets that step leave out roadside and port stations.

## Layout

| Path | Role |
|---|---|
| `src/nzk_airquality/scrape/` | `archives.py` (annual hourly archives) and `stations.py` (station registry snapshot) |
| `src/nzk_airquality/canonical.py` | Step 1: canonical row-preserving merge and the time convention |
| `src/nzk_airquality/station_crosswalk.py`, `attributes.py` | Step 1: station-year coordinates, station type and region |
| `src/nzk_airquality/qc.py`, `qc_rules.py` | Step 2: the QC rules, masks and qualifier flags |
| `src/nzk_airquality/aggregation.py` | Step 3: monthly tables, annual PM10 and PM2.5 means, hour counts and sensitivity annual means |
| `src/nzk_airquality/workflow.py` | The step commands (`python -m nzk_airquality.workflow`) |
| `src/nzk_airquality/pipeline.py`, `handover.py`, `provenance.py` | `nzk-airquality build`, the output for APHIAM, and the producer stamp |
| `src/nzk_airquality/config/qc.yaml`, `config/paths.py` | Default QC and aggregation settings (`--config` overrides them), and the workspace layout |
| `docs/` | Workflow, output for APHIAM (how this package fills `aphiam/airquality-obs/2`), data provenance, the decision log (`decisions.csv`) and the open work (`roadmap.md`) |
| `tests/` | `make test` |

Downloads and generated files go under a workspace root and are not tracked. The root is
the current directory unless `NZK_AIRQUALITY_HOME` says otherwise.

## Development

`make check` formats, lints and runs the tests. Repository conventions are in
[`AGENTS.md`](AGENTS.md). The code was extracted from NZK-APHIAM at commit `7f4300d`.

The dependencies are pandas, NumPy, PyArrow, PyYAML, openpyxl, requests, urllib3 and
python-dotenv. There is no machine-learning dependency. Make targets that run Python stop
with instructions when `PYTHON_INTERPRETER` (default `.venv/bin/python`) is missing. If
the checkout lives in an iCloud-synced folder, create the venv outside it.

**0.2.0** changed the QC method: only invalid values and stuck PM instruments are
masked, and the statistical model and the neighbor check are gone (History in
[`docs/workflow.md`](docs/workflow.md)). It also locates most of the monitors 0.1.0 could
not, and adds optional output columns and manifest keys. It wrote
`aphiam/airquality-obs/1`, and [`docs/handover.md`](docs/handover.md) lists its value changes.

**0.3.0** writes `aphiam/airquality-obs/2`. `monitor_id` is now `station_id`, the `site_*`
columns are `station_*`, and `site_type_native` is gone, because `historical_network_type`
holds the same labels. No value changes. Each workspace rebuilds its partitions once. A
`--historical-stations` CSV now needs a `station_id` column in place of `monitor_id`.

**0.3.1** no longer checks PM10 spikes and dropouts against PM2.5 (aq-Q5), because a coarse
burst such as dust moves PM10 alone. `annual_mean` and `analysis_ready` are unchanged for every
station-year. For PM10, `annual_mean_excl_unconfirmed_spikes` now equals `annual_mean`. It still
writes `aphiam/airquality-obs/2`. Each workspace rebuilds its QC stage once.

## Licenses

The code and the project's own documentation are under the MIT license
([`LICENSE`](LICENSE)). The MIT license does not cover the source data, and this
repository ships none of it. Both sources are downloaded at run time into the workspace's
`data/` folder, and the station registry needs the user's own data.go.kr key. Their terms,
as checked on 2026-12-10:

| Source | What is downloaded | License or terms |
|---|---|---|
| Station registry, Korea Environment Corporation (KECO) via data.go.kr (dataset 15073877, `getMsrstnList`) | Station names, addresses, network labels and coordinates | KOGL Type 3 (attribution, no derivatives). data.go.kr marks it as including third-party rights (제3자 권리 포함) |
| Final confirmed hourly measurements (최종확정 측정자료), National Institute of Environmental Research (NIER) via AirKorea | One ZIP of hourly workbooks per year | No KOGL mark. AirKorea's footer reads "All rights reserved" (KECO), and KECO's copyright policy asks users to consult its staff before using material without a KOGL mark |

Check these terms before you redistribute a download or anything derived from it.
[`docs/data_provenance.md`](docs/data_provenance.md) describes both sources in detail.
