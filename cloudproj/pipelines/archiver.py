"""Archive TD 2nd-generation strategic/major-road detector feeds.

Feeds (DATA.GOV.HK dataset hk-td-sm_4, *not* the retiring 1st-gen speed map):
  - rawSpeedVol-all.xml  — raw detector speed/volume/occupancy (~1 min)
  - irnAvgSpeed-all.xml  — processed speeds on road-network segments (~2 min)

Only writes a file when content MD5 changes. Run under caffeinate/nohup.
"""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import pathlib
import time

import requests

FEEDS = [
    {
        "name": "irnAvgSpeed",
        "url": "https://resource.data.one.gov.hk/td/traffic-detectors/irnAvgSpeed-all.xml",
        "out_dir": pathlib.Path("data/raw/speed"),
        "prefix": "speed",
        "compress": True,
    },
    {
        "name": "rawSpeedVol",
        "url": "https://resource.data.one.gov.hk/td/traffic-detectors/rawSpeedVol-all.xml",
        "out_dir": pathlib.Path("data/raw/speed_vol"),
        "prefix": "rawSpeedVol",
        "compress": True,
    },
]

POLL_SECONDS = 60


def _save(feed: dict, content: bytes, digest: str) -> pathlib.Path:
    out_dir: pathlib.Path = feed["out_dir"]
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if feed["compress"]:
        path = out_dir / f"{feed['prefix']}_{ts}.xml.gz"
        with gzip.open(path, "wb") as f:
            f.write(content)
    else:
        path = out_dir / f"{feed['prefix']}_{ts}.xml"
        path.write_bytes(content)
    print(
        f"saved {feed['name']} {path.name} md5={digest} bytes={len(content)}",
        flush=True,
    )
    return path


def main() -> None:
    """CLI entry point: ``python -m pipelines.archiver`` (see module docstring)."""
    last = {f["name"]: None for f in FEEDS}
    while True:
        for feed in FEEDS:
            try:
                r = requests.get(feed["url"], timeout=30)
                r.raise_for_status()
                digest = hashlib.md5(r.content).hexdigest()
                if digest != last[feed["name"]]:
                    _save(feed, r.content, digest)
                    last[feed["name"]] = digest
                else:
                    print(f"unchanged {feed['name']} md5={digest}", flush=True)
            except Exception as e:
                print(f"error {feed['name']}: {e}", flush=True)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
