"""Process environment shared by every SparkSession this project builds."""

from __future__ import annotations

import os
import sys


def pin_spark_python() -> None:
    """Make Spark's Python workers use this interpreter (the driver's).

    Otherwise workers start whatever ``python3`` is first on PATH, and PySpark
    refuses to run when its minor version differs from the driver's
    (``PYTHON_VERSION_MISMATCH``), e.g. a Homebrew Python 3.13 next to the
    project's 3.12 venv. An explicit ``PYSPARK_PYTHON`` is respected.
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
