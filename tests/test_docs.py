"""The docs keep up with the code, and the Makefile explains a missing interpreter.

- README's layout table names every module under ``src/nzk_airquality``.
- The random forest removed in 0.2.0 is mentioned only where ``docs/workflow.md`` records
  its history, never as part of the current method.
- ``docs/decisions.csv`` has nzk-emissions' columns, unique ``aq-`` IDs and a known status.
- ``docs/workflow.md`` names every QC flag, and ``docs/handover.md`` every contract column
  and hour count.
- ``make`` stops with instructions, before running anything, when ``PYTHON_INTERPRETER``
  does not exist or is a link to an interpreter that is gone.
"""

from __future__ import annotations

import csv
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest

from nzk_airquality.aggregation import HOUR_COUNT_COLUMNS
from nzk_airquality.handover import REQUIRED_COLUMNS
from nzk_airquality.qc_rules import FLAG_COLUMNS

REPO = Path(__file__).resolve().parents[1]
PACKAGE = REPO / "src" / "nzk_airquality"
DOCS = [REPO / "README.md", REPO / "AGENTS.md", *sorted((REPO / "docs").glob("*.md"))]
FOREST = re.compile(r"\bforest\b", flags=re.IGNORECASE)
# The same columns as nzk-emissions' decision log.
DECISION_COLUMNS = [
    "id",
    "short_name",
    "decision",
    "status",
    "date",
    "decided_by_and_notes",
    "folder",
    "code",
    "in_code",
    "tables",
]


def _section(text: str, heading: str) -> str:
    """The lines under a '## ' heading, up to the next heading of that level."""
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", text, re.M | re.S)
    assert match, f"no '## {heading}' section"
    return match.group(1)


def test_readme_layout_names_every_module() -> None:
    layout = _section((REPO / "README.md").read_text(encoding="utf-8"), "Layout")
    modules = sorted(
        path.relative_to(PACKAGE)
        for path in [*PACKAGE.rglob("*.py"), *PACKAGE.rglob("*.yaml")]
        if path.name != "__init__.py"
    )
    missing = [str(module) for module in modules if module.name not in layout]
    assert not missing, f"README.md's layout table does not name {missing}"


def test_random_forest_is_only_history() -> None:
    misplaced = []
    for path in DOCS:
        subsection = ""
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            # A heading is checked too, as part of the section it opens.
            if line.startswith("## "):
                subsection = ""
            elif line.startswith("### "):
                subsection = line[4:].strip()
            allowed = path.name == "workflow.md" and subsection == "History"
            if FOREST.search(line) and not allowed:
                misplaced.append(f"{path.relative_to(REPO)}:{number}")
    assert not misplaced, (
        f"the removed random forest is described outside its History: {misplaced}"
    )


def test_docs_name_every_flag_and_handover_column() -> None:
    workflow = (REPO / "docs" / "workflow.md").read_text(encoding="utf-8")
    handover = (REPO / "docs" / "handover.md").read_text(encoding="utf-8")
    assert [flag for flag in FLAG_COLUMNS if f"`{flag}`" not in workflow] == []
    assert [name for name in HOUR_COUNT_COLUMNS if f"`{name}`" not in workflow] == []
    assert [name for name in HOUR_COUNT_COLUMNS if f"`{name}`" not in handover] == []
    contract = _section(handover, "The table")
    assert [column for column in REQUIRED_COLUMNS if f"`{column}`" not in contract] == []


def test_decision_log_has_the_shared_columns_and_prefixed_ids() -> None:
    with (REPO / "docs" / "decisions.csv").open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        rows = list(reader)
    assert reader.fieldnames == DECISION_COLUMNS
    ids = [row["id"] for row in rows]
    assert len(ids) == len(set(ids)), "repeated decision IDs"
    assert [i for i in ids if not re.fullmatch(r"aq-[A-Z]\d+", i)] == []
    assert {row["status"] for row in rows} <= {"decided", "open", "withdrawn"}
    assert all(row["decision"] and row["decided_by_and_notes"] for row in rows)


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
def test_make_stops_early_without_interpreter(tmp_path: Path) -> None:
    missing = tmp_path / "no-venv" / "bin" / "python"
    # A venv whose python link points at an interpreter that is gone, as happens when the
    # base Python is upgraded or removed, or iCloud drops the link target.
    dangling = tmp_path / "broken-venv" / "bin" / "python"
    dangling.parent.mkdir(parents=True)
    dangling.symlink_to(tmp_path / "removed" / "python3.11")
    for interpreter in (missing, dangling):
        result = subprocess.run(
            ["make", "-n", "test", f"PYTHON_INTERPRETER={interpreter}"],
            cwd=REPO,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode != 0, interpreter
        assert f"{interpreter} not found" in result.stderr
        assert "make install" in result.stderr
        assert "iCloud" in result.stderr
        assert "pytest" not in result.stdout

    # A path, or a command name found on PATH, is accepted.
    executable = Path(sys.executable)
    path = os.pathsep.join([str(executable.parent), os.environ.get("PATH", "")])
    for interpreter in (str(executable), executable.name):
        found = subprocess.run(
            ["make", "-n", "test", f"PYTHON_INTERPRETER={interpreter}"],
            cwd=REPO,
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PATH": path},
        )
        assert found.returncode == 0, found.stderr
        assert f"{interpreter} -m pytest" in found.stdout
