"""Shared YAML config loader for simulator, surge and experiment entry points."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml


def load_config(path: str | Path) -> dict[str, Any]:
    """Read a run config (e.g. ``config_phase0_day.yaml``) into a plain dict.

    Relative paths resolve against the working directory, so run from ``cloudproj/``.
    """
    with open(path) as f:
        return yaml.safe_load(f)
