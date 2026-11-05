"""Download ≥7 days of TD rawSpeedVol via data.gov.hk historical archive.

Uses ``api.data.gov.hk/v1/historical-archive`` with timestamps at 15-minute
slots (one snapshot per slot per day). Writes XML under
``data/raw/speed_vol_hist/YYYYMMDD/HHMM.xml``.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

FEED_URL = "https://resource.data.one.gov.hk/td/traffic-detectors/rawSpeedVol-all.xml"
LIST_URL = "https://api.data.gov.hk/v1/historical-archive/list-file-versions"
GET_URL = "https://api.data.gov.hk/v1/historical-archive/get-file"
OUT_ROOT = Path("data/raw/speed_vol_hist")
META = Path("results/historical_speeds_download.meta.json")


def list_timestamps(start: date, end: date) -> list[str]:
    """Archived rawSpeedVol timestamps between ``start`` and ``end``."""
    params = {
        "url": FEED_URL,
        "start": start.strftime("%Y%m%d"),
        "end": end.strftime("%Y%m%d"),
    }
    r = requests.get(LIST_URL, params=params, timeout=120)
    r.raise_for_status()
    data = r.json()
    return list(data.get("timestamps") or [])


def _ts_minutes(ts: str) -> int | None:
    if len(ts) < 13 or "-" not in ts:
        return None
    day, hm = ts.split("-", 1)
    if len(hm) != 4 or not hm.isdigit() or len(day) != 8:
        return None
    return int(day) * 24 * 60 + int(hm[:2]) * 60 + int(hm[2:])


def pick_slot_timestamps(all_ts: list[str], *, every_min: int = 15) -> list[tuple[str, str]]:
    """Map each day×15-min slot → nearest available archive timestamp.

    Returns list of (slot_key YYYYMMDDHHMM, archive_ts YYYYMMDD-HHMM).
    """
    by_day: dict[str, list[str]] = {}
    for ts in all_ts:
        if "-" not in ts:
            continue
        day, hm = ts.split("-", 1)
        if len(hm) != 4 or not hm.isdigit():
            continue
        by_day.setdefault(day, []).append(ts)

    out: list[tuple[str, str]] = []
    for day, stamps in sorted(by_day.items()):
        # minutes-from-midnight → ts
        parsed = []
        for ts in stamps:
            hm = ts.split("-", 1)[1]
            parsed.append((int(hm[:2]) * 60 + int(hm[2:]), ts))
        parsed.sort()
        for slot_m in range(0, 24 * 60, every_min):
            # nearest archive within ±(every_min/2 + 2) minutes
            best = None
            best_d = 10**9
            for m, ts in parsed:
                d = abs(m - slot_m)
                if d < best_d:
                    best_d = d
                    best = ts
            if best is not None and best_d <= every_min // 2 + 2:
                hhmm = f"{slot_m // 60:02d}{slot_m % 60:02d}"
                out.append((f"{day}{hhmm}", best))
    return out


def download_one(ts: str, dest: Path) -> bool:
    """Download one archived snapshot; False if skipped or it already exists."""
    if dest.exists() and dest.stat().st_size > 1000:
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    r = requests.get(
        GET_URL, params={"url": FEED_URL, "time": ts}, timeout=120, allow_redirects=True
    )
    if r.status_code != 200:
        print(f"  skip {ts} status={r.status_code}", flush=True)
        return False
    dest.write_bytes(r.content)
    return True


def main() -> None:
    """CLI entry point: ``python -m pipelines.download_historical_speeds`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--every-min", type=int, default=15)
    ap.add_argument("--sleep", type=float, default=0.15, help="Polite pause between GETs")
    ap.add_argument("--end-date", default=None, help="YYYYMMDD inclusive (default: yesterday HKT)")
    args = ap.parse_args()

    hk = timezone(timedelta(hours=8))
    if args.end_date:
        end = datetime.strptime(args.end_date, "%Y%m%d").date()
    else:
        end = datetime.now(hk).date() - timedelta(days=1)
    start = end - timedelta(days=args.days - 1)
    print(f"Listing archive versions {start} → {end} …", flush=True)
    all_ts = list_timestamps(start, end)
    print(f"  total versions={len(all_ts)}", flush=True)
    slots = pick_slot_timestamps(all_ts, every_min=args.every_min)
    print(f"  slot assignments={len(slots)} (every {args.every_min} min)", flush=True)

    downloaded = skipped = failed = 0
    for i, (slot_key, ts) in enumerate(slots):
        day, hm = slot_key[:8], slot_key[8:]
        dest = OUT_ROOT / day / f"{hm}.xml"
        try:
            fresh = download_one(ts, dest)
            if fresh:
                downloaded += 1
                print(
                    f"[{i + 1}/{len(slots)}] saved {dest} from {ts} ({dest.stat().st_size} B)",
                    flush=True,
                )
            else:
                skipped += 1
        except Exception as e:
            failed += 1
            print(f"[{i + 1}/{len(slots)}] ERROR {ts}: {e}", flush=True)
        time.sleep(args.sleep)

    meta = {
        "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        "start": start.isoformat(),
        "end": end.isoformat(),
        "every_min": args.every_min,
        "n_slot_assignments": len(slots),
        "downloaded": downloaded,
        "skipped_existing": skipped,
        "failed": failed,
        "out_root": str(OUT_ROOT),
        "feed_url": FEED_URL,
    }
    META.parent.mkdir(parents=True, exist_ok=True)
    META.write_text(json.dumps(meta, indent=2))
    print(json.dumps(meta, indent=2), flush=True)


if __name__ == "__main__":
    main()
