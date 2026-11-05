"""Process environment shared by every SparkSession this project builds."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from functools import lru_cache
from pathlib import Path

JAVA_CHECK = Path(__file__).resolve().parents[1] / "scripts" / "require_java17.sh"


@lru_cache(maxsize=1)
def find_java17_home() -> str | None:
    """JAVA_HOME of a Java 17+ runtime, found by ``scripts/require_java17.sh``; else None."""
    try:
        result = subprocess.run(["bash", str(JAVA_CHECK)], capture_output=True, text=True)
    except OSError:
        return None
    match = re.search(r"JAVA_HOME=(.+)\)\s*$", result.stdout)
    return match.group(1) if result.returncode == 0 and match else None


def prepare_spark_env() -> None:
    """Prepare the environment for a local SparkSession.

    - ``PYSPARK_PYTHON``: Spark's Python workers use this interpreter (the
      driver's). Otherwise workers start whatever ``python3`` is first on PATH,
      and PySpark refuses to run when its minor version differs from the
      driver's (``PYTHON_VERSION_MISMATCH``), e.g. Homebrew 3.13 next to the
      project's 3.12 venv.
    - ``JAVA_HOME``: if unset, point it at a Java 17+ install (Homebrew's
      openjdk@17 is not on PATH by default).

    Values already set in the environment are respected.
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    if not os.environ.get("JAVA_HOME"):
        home = find_java17_home()
        if home:
            os.environ["JAVA_HOME"] = home
