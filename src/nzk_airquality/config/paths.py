"""Filesystem layout for nzk-airquality.

Two roots matter here. The default QC settings ship *inside* the package so that a
consumer only has to install it, while every downloaded and generated file lands under
a workspace root the caller controls. Set ``NZK_AIRQUALITY_HOME`` to point it somewhere
other than the current working directory.
"""

from __future__ import annotations

import os
from pathlib import Path

# Packaged, read-only settings.
PACKAGE_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_QC_CONFIG = PACKAGE_ROOT / "config" / "qc.yaml"


def _workspace_root() -> Path:
    configured = os.environ.get("NZK_AIRQUALITY_HOME")
    return Path(configured).expanduser().resolve() if configured else Path.cwd().resolve()


WORKSPACE_ROOT = _workspace_root()

DATA_DIR = WORKSPACE_ROOT / "data"

# Provider-shaped downloads: finalized annual archives and the station registry.
AIRKOREA_RAW_DIR = DATA_DIR / "raw" / "airkorea"
AIRKOREA_ARCHIVE_DIR = AIRKOREA_RAW_DIR / "hourly_finalized"
AIRKOREA_STATION_RAW_DIR = AIRKOREA_RAW_DIR / "stations"

# Canonical merge and crosswalk (interim), QC and aggregates (processed).
AIRKOREA_INTERIM_DIR = DATA_DIR / "interim" / "air_quality"
AIRKOREA_PROCESSED_DIR = DATA_DIR / "processed" / "air_quality"

# The annual monitor table and manifest APHIAM reads (aphiam/airquality-obs/2).
HANDOVER_DIR = AIRKOREA_PROCESSED_DIR / "handover"
