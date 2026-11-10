"""Hourly demand calibration from rawSpeedVol snapshots (synthetic XML, no data needed)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from pipelines.build_demand_profile import (
    collect_periods,
    hourly_weights_from_volumes,
    parse_lane_volumes,
)


def _snapshot(path: Path, day: str, t: str, lanes: list[tuple[int, str]]) -> Path:
    lane_xml = "".join(
        f"<lane><lane_id>L{i}</lane_id><speed>50</speed><volume>{v}</volume><valid>{ok}</valid></lane>"
        for i, (v, ok) in enumerate(lanes)
    )
    path.write_text(
        f"<raw_speed_volume_list><date>{day}</date><periods><period>"
        f"<period_from>{t}</period_from><period_to>{t}</period_to><detectors><detector>"
        f"<detector_id>D1</detector_id><lanes>{lane_xml}</lanes></detector>"
        f"</detectors></period></periods></raw_speed_volume_list>"
    )
    return path


def test_period_timed_from_file_contents_and_invalid_lanes_dropped(tmp_path: Path) -> None:
    f = _snapshot(tmp_path / "1115.xml", "2026-10-29", "11:08:00", [(6, "Y"), (9, "N"), (4, "Y")])
    p = parse_lane_volumes(f)
    assert p["timestamp"].iloc[0] == pd.Timestamp("2026-10-29 11:08:00")  # not 11:15
    assert p["volume_sum"].iloc[0] == 10 and p["n_lanes"].iloc[0] == 2


def _periods(day_vols: dict[str, dict[int, tuple[float, int]]]) -> pd.DataFrame:
    rows = []
    for day, hours in day_vols.items():
        for h, (vol, lanes) in hours.items():
            for minute in range(0, 60, 15):
                rows.append(
                    {
                        "timestamp": pd.Timestamp(f"{day} {h:02d}:{minute:02d}"),
                        "volume_sum": vol,
                        "n_lanes": lanes,
                        "snapshot": "x",
                    }
                )
    return pd.DataFrame(rows)


def test_detector_outage_does_not_look_like_low_demand() -> None:
    # Same traffic per lane every hour, but hour 3 has half the detectors online.
    hours = {h: ((50.0, 100) if h == 3 else (100.0, 200)) for h in range(24)}
    weights, cov = hourly_weights_from_volumes(_periods({"2026-10-29": hours}))
    assert weights["source"].iloc[0] == "detector_volume_weekday"
    assert weights["weight"].round(6).eq(1.0).all()
    assert cov["n_periods"].min() == 4


def test_weekday_filter_and_mean_one() -> None:
    weekday = {h: (float(10 + h), 1) for h in range(24)}
    weekend = {h: (1000.0, 1) for h in range(24)}  # Saturday 2026-10-31 must be ignored
    weights, _ = hourly_weights_from_volumes(
        _periods({"2026-10-29": weekday, "2026-10-31": weekend})
    )
    assert abs(weights["weight"].mean() - 1.0) < 1e-3
    assert (
        weights.loc[weights["hour"] == 23, "weight"].item()
        > weights.loc[weights["hour"] == 0, "weight"].item()
    )


def test_thin_coverage_keeps_hand_profile() -> None:
    hours = {h: (10.0, 1) for h in range(23)}  # hour 23 missing
    weights, cov = hourly_weights_from_volumes(_periods({"2026-10-29": hours}))
    assert weights["source"].iloc[0] == "fallback_hand"
    assert cov.loc[cov["hour"] == 23, "n_periods"].item() == 0


def test_duplicate_versions_counted_once(tmp_path: Path) -> None:
    a = _snapshot(tmp_path / "0800.xml", "2026-10-29", "07:58:00", [(5, "Y")])
    b = _snapshot(tmp_path / "0815.xml", "2026-10-29", "07:58:00", [(5, "Y")])
    assert len(collect_periods([a, b])) == 1
