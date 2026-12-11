PYTHON_INTERPRETER ?= .venv/bin/python
export NZK_AIRQUALITY_HOME ?= $(CURDIR)

# Optional overrides:
#   START_YEAR=2014 END_YEAR=2025    inclusive range (default: every advertised year).
#                                    The workflow steps need both or neither
#   OUTPUT_DIR=<path>                where `make build` writes the output for APHIAM
#   BUILD_ARGS="..."                 extra `nzk-airquality build` options, e.g. --no-fetch,
#                                    --overwrite, --historical-stations <csv> or
#                                    --dust-days <csv>
#   WORKFLOW_ARGS="..."              extra step arguments, e.g. --pollutants PM25,
#                                    --overwrite, --historical-stations <csv> (canonicalize),
#                                    or --dust-days <csv> (aggregate)
YEAR_ARGS := $(if $(START_YEAR),--start-year $(START_YEAR),) $(if $(END_YEAR),--end-year $(END_YEAR),)

# Every recipe runs Python through $(PYTHON), which stops with instructions when the
# interpreter is missing instead of failing with "No such file or directory". iCloud
# (Desktop and Documents sync) can drop a venv's python links and hide its .pth files,
# which leaves .venv/bin/python missing, a link to nothing, or unable to import the
# package. The shell's `command -v` accepts a path or a command on PATH and, unlike
# $(wildcard), follows links, so a link to a missing interpreter counts as missing.
PYTHON_FOUND = $(shell command -v '$(PYTHON_INTERPRETER)' 2>/dev/null)
PYTHON_MISSING = $(PYTHON_INTERPRETER) not found or not runnable. Run `make install` to create .venv, or \
	pass PYTHON_INTERPRETER=<path to python>. If this checkout is in an iCloud-synced folder, \
	iCloud can break the venv: recreate it outside the synced folder and pass its python as \
	PYTHON_INTERPRETER
PYTHON = $(if $(PYTHON_FOUND),$(PYTHON_INTERPRETER),$(error $(PYTHON_MISSING)))

.PHONY: help install build scrape stations canonicalize qc aggregate workflow \
	format lint test check clean

help:
	@awk 'BEGIN {FS = ":.*?## "} /^##@/ {printf "\n\033[1m%s\033[0m\n", substr($$0, 5)} \
		/^[a-zA-Z-]+:.*?## / {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

##@ Quick start: put DATA_GO_KR_API_KEY in .env, then `make install build`

install:  ## Create the venv and install the package with dev extras
	python3 -m venv .venv
	.venv/bin/pip install -e ".[dev]"

build:  ## Download what is missing, run every step for PM10 and PM2.5, and write the output for APHIAM
	$(PYTHON) -m nzk_airquality.pipeline build $(YEAR_ARGS) \
		$(if $(OUTPUT_DIR),--output-dir "$(OUTPUT_DIR)",) $(BUILD_ARGS)

##@ Downloads

scrape:  ## Download hourly annual archives from AirKorea, and re-download years since finalized
	$(PYTHON) -m nzk_airquality.scrape.archives $(YEAR_ARGS)

stations:  ## Archive the station registry once from data.go.kr (needs DATA_GO_KR_API_KEY)
	$(PYTHON) -m nzk_airquality.scrape.stations

##@ Workflow steps (all six pollutants unless WORKFLOW_ARGS says otherwise)

canonicalize:  ## Step 1: row-preserving Parquet merge with station-year coordinates, station type and region
	$(PYTHON) -m nzk_airquality.workflow canonicalize $(YEAR_ARGS) $(WORKFLOW_ARGS)

qc:  ## Step 2: mask invalid values and stuck PM instruments, give the rest a qualifier flag
	$(PYTHON) -m nzk_airquality.workflow clean $(YEAR_ARGS) $(WORKFLOW_ARGS)

aggregate:  ## Step 3: monthly tables and valid annual PM10 and PM2.5 monitor means
	$(PYTHON) -m nzk_airquality.workflow aggregate $(YEAR_ARGS) $(WORKFLOW_ARGS)

workflow:  ## Steps 1-3 in order
	$(PYTHON) -m nzk_airquality.workflow all $(YEAR_ARGS) $(WORKFLOW_ARGS)

##@ Maintenance

format:  ## Apply the formatter and fix import order
	$(PYTHON) -m ruff check --select I --fix src tests
	$(PYTHON) -m ruff format src tests

lint:  ## Check formatting and lint
	$(PYTHON) -m ruff format --check src tests
	$(PYTHON) -m ruff check src tests

test:  ## Run the test suite
	$(PYTHON) -m pytest -q

check: format lint test  ## Everything that must pass before a commit

clean:  ## Remove caches and build artifacts (never data/)
	find . -name '__pycache__' -type d -prune -exec rm -rf {} +
	rm -rf .pytest_cache .ruff_cache build dist *.egg-info
