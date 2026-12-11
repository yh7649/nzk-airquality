"""Which nzk-airquality wrote an output: its version and the commit it was installed from.

Every handover manifest carries this as ``producer`` so APHIAM can record, and check, the
provider release a run used. ``version`` is the version of the code that runs
(``nzk_airquality.__version__``), not the one in the installed package metadata. An
editable install keeps the metadata of the day it was installed, so after a version bump
it would label new code with the old release. When the two differ, ``installed_version``
records the metadata's and a warning says to reinstall. A git install records its commit
in pip's ``direct_url.json``. An editable install is asked through git in its own checkout.

The stage manifests (attributes sidecar, QC and aggregate partitions) carry the same
record. A local install's ``file://`` source is a machine path, so ``source`` keeps only
the checkout's folder name. The commit identifies the code. ``portable_url`` applies the
same rule to any URL written into a manifest.
"""

from __future__ import annotations

from importlib import metadata
import json
from pathlib import Path
import subprocess
from urllib.parse import unquote, urlparse
import warnings

from nzk_airquality import __version__

DISTRIBUTION = "nzk-airquality"


def portable_url(url: str | None) -> str | None:
    """``url`` unchanged, except that a local ``file:`` URL becomes its last path part.

    A ``file:`` URL names a folder on one machine, which must not travel in a manifest.
    """
    if not isinstance(url, str) or not url.startswith("file:"):
        return url
    return Path(unquote(urlparse(url).path)).name or None


def _git(checkout: Path, *args: str) -> str | None:
    try:
        result = subprocess.run(
            ["git", "-C", str(checkout), *args], capture_output=True, text=True, check=True
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return result.stdout.strip()


def producer() -> dict[str, object]:
    """Package, version, commit, whether the checkout had uncommitted changes, and source.

    Adds ``installed_version`` only when the installed metadata names another version
    than the running code.
    """
    record: dict[str, object] = {
        "package": DISTRIBUTION,
        "version": __version__,
        "commit": None,
        "uncommitted_changes": None,
        "source": None,
    }
    try:
        distribution = metadata.distribution(DISTRIBUTION)
    except metadata.PackageNotFoundError:
        return record
    if distribution.version != __version__:
        record["installed_version"] = distribution.version
        warnings.warn(
            f"The installed {DISTRIBUTION} metadata says {distribution.version}, but the "
            f"code that runs is {__version__}; outputs record {__version__} (and "
            "installed_version). Reinstall the package (pip install -e .) to clear this.",
            stacklevel=2,
        )
    direct = distribution.read_text("direct_url.json")
    if not direct:
        return record
    info = json.loads(direct)
    record["source"] = info.get("url")
    commit = info.get("vcs_info", {}).get("commit_id")
    if commit:
        record["commit"] = commit
        record["uncommitted_changes"] = False
    elif info.get("dir_info", {}).get("editable") and str(info.get("url", "")).startswith("file:"):
        checkout = Path(unquote(urlparse(info["url"]).path))
        record["commit"] = _git(checkout, "rev-parse", "HEAD")
        status = _git(checkout, "status", "--porcelain", "--untracked-files=no")
        record["uncommitted_changes"] = None if status is None else bool(status)
    source = record["source"]
    record["source"] = portable_url(source) if isinstance(source, str) else source
    return record
