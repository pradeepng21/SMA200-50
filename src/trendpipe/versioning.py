"""The code version recorded with every ingestion and strategy run."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

from trendpipe import __version__


def code_version() -> str:
    """Git commit of the running code, with a '-dirty' suffix for uncommitted changes.

    Docker images carry no .git directory, so the build passes the commit in through
    TRENDPIPE_CODE_VERSION. Outside a repository the package version is used and marked
    '+nogit', so a run is never labelled with a commit it did not come from.
    """
    pinned = os.environ.get("TRENDPIPE_CODE_VERSION")
    if pinned:
        return pinned
    here = Path(__file__).resolve().parent
    try:
        sha = _git(here, "rev-parse", "--short=12", "HEAD")
        dirty = _git(here, "status", "--porcelain", "--untracked-files=no")
    except (OSError, subprocess.SubprocessError):
        return f"{__version__}+nogit"
    return f"{sha}-dirty" if dirty else sha


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args], cwd=cwd, capture_output=True, text=True, check=True, timeout=5
    )
    return result.stdout.strip()
