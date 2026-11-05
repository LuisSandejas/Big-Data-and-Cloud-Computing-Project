"""Shared project-root and import-path helpers.

Every package lives under ``app/``, ``pipelines/``, ``experiments/`` or
``tests/``. Scripts still read ``data/`` and ``results/`` from the project
root, so callers should run from ``cloudproj/`` or import this helper.
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def ensure_sys_path() -> Path:
    """Put the cloudproj/ root on ``sys.path`` and return it."""
    root = str(ROOT)
    if root not in sys.path:
        sys.path.insert(0, root)
    return ROOT
