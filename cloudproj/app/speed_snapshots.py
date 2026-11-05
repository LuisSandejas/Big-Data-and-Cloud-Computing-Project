"""Map simulated clock → 15-minute historical speed slot.

Prefers ``data/graph/speed_slots/edges_HHMM.parquet`` (median congestion ratio
across ≥7 archived days). If no matching slot, returns a labelled miss so the
dashboard can hide the vs-free-flow delta.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import time
from pathlib import Path

import pandas as pd

SLOTS_DIR = Path("data/graph/speed_slots")
SLOTS_INDEX = SLOTS_DIR / "index.parquet"
GRAPH = Path("data/graph")


@dataclass
class SpeedChoice:
    path: Path | None
    label: str
    is_fallback: bool
    has_matching_slot: bool
    slot_hhmm: str | None


def _slot_hhmm(t: time) -> str:
    # Floor to 15-minute slot.
    m = (t.minute // 15) * 15
    return f"{t.hour:02d}{m:02d}"


def choose_edges_for_clock(sim_clock: time) -> SpeedChoice:
    """Pick the historical 15-minute speed slot for ``sim_clock``.

    Never substitutes another time of day: a missing slot is reported as such.
    """
    slot = _slot_hhmm(sim_clock)
    slot_path = SLOTS_DIR / f"edges_{slot}.parquet"
    if slot_path.exists():
        return SpeedChoice(
            path=slot_path,
            label=f"historical slot {slot[:2]}:{slot[2:]} (15-min median)",
            is_fallback=False,
            has_matching_slot=True,
            slot_hhmm=slot,
        )

    # Nearest available slot from index, if any.
    if SLOTS_INDEX.exists():
        idx = pd.read_parquet(SLOTS_INDEX)
        if not idx.empty and "slot_minutes" in idx.columns:
            target = sim_clock.hour * 60 + (sim_clock.minute // 15) * 15
            idx = idx.copy()
            idx["dist"] = (idx["slot_minutes"] - target).abs()
            # Circular TOD distance
            idx["dist"] = idx["dist"].map(lambda d: min(int(d), 24 * 60 - int(d)))
            # Only accept within 15 minutes — otherwise "no matching-time speeds"
            best = idx.sort_values("dist").iloc[0]
            if int(best["dist"]) <= 0:
                p = Path(str(best["path"]))
                hhmm = str(best["slot_hhmm"])
                return SpeedChoice(
                    path=p if p.exists() else None,
                    label=f"historical slot {hhmm[:2]}:{hhmm[2:]}",
                    is_fallback=False,
                    has_matching_slot=True,
                    slot_hhmm=hhmm,
                )

    return SpeedChoice(
        path=None,
        label="no matching-time speeds",
        is_fallback=True,
        has_matching_slot=False,
        slot_hhmm=None,
    )


def freeflow_edges_path() -> Path:
    """Path of the static (free-flow) edge table."""
    return GRAPH / "edges.parquet"
