"""Historical 15-minute speed-slot selection checks."""

from __future__ import annotations

from datetime import time

from app.speed_snapshots import choose_edges_for_clock


def test_matching_slot() -> None:
    choice = choose_edges_for_clock(time(8, 30))
    assert choice.has_matching_slot
    assert choice.path is not None and choice.path.exists()
    assert choice.slot_hhmm == "0830"


def test_missing_slot_is_honest() -> None:
    # This archive range has no 15:45 sample; do not silently use another TOD.
    choice = choose_edges_for_clock(time(15, 45))
    assert not choice.has_matching_slot
    assert choice.path is None
    assert choice.label == "no matching-time speeds"


if __name__ == "__main__":
    test_matching_slot()
    test_missing_slot_is_honest()
    print("ALL PASS")
