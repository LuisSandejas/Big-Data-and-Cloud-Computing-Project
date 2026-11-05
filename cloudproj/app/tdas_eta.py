"""Official HK Transport Department point-to-point traffic ETA client."""

from __future__ import annotations

from dataclasses import dataclass

import requests

TDAS_ROUTE_URL = "https://tdas-api.hkemobility.gov.hk/tdas/api/route"
USER_AGENT = "COMP4651-HK-Mobility-Intelligence/1.0 (university course project)"


@dataclass(frozen=True)
class TDASEta:
    available: bool
    eta_minutes: float | None = None
    distance_km: float | None = None
    average_speed_kph: float | None = None
    error: str | None = None


def _eta_minutes(value: object) -> float:
    parts = str(value).strip().split(":")
    if len(parts) != 2:
        raise ValueError(f"unexpected TDAS ETA value: {value!r}")
    return float(int(parts[0]) * 60 + int(parts[1]))


def _speed_kph(value: object) -> float | None:
    try:
        return float(str(value).lower().replace("km/h", "").strip())
    except (TypeError, ValueError):
        return None


def fetch_tdas_eta(
    origin_lat: float,
    origin_lon: float,
    destination_lat: float,
    destination_lon: float,
    *,
    timeout: float = 10.0,
) -> TDASEta:
    """Fetch a current ETA for any OD pair; no place-specific rules are used."""
    payload = {
        "start": {
            "lat": float(origin_lat),
            "long": float(origin_lon),
            "buffer": 300,
        },
        "end": {
            "lat": float(destination_lat),
            "long": float(destination_lon),
            "buffer": 300,
        },
        "departIn": 0,
        "lang": "en",
        "type": "ST",
    }
    try:
        response = requests.post(
            TDAS_ROUTE_URL,
            json=payload,
            headers={"Accept": "application/json", "User-Agent": USER_AGENT},
            timeout=timeout,
        )
        response.raise_for_status()
        data = response.json()
        eta = _eta_minutes(data["eta"])
        distance_m = float(data["distM"])
        if eta <= 0 or distance_m <= 0:
            raise ValueError("TDAS returned a non-positive ETA or distance")
        return TDASEta(
            available=True,
            eta_minutes=eta,
            distance_km=distance_m / 1000.0,
            average_speed_kph=_speed_kph(data.get("jSpeed")),
        )
    except (requests.RequestException, KeyError, TypeError, ValueError) as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        detail = f"HTTP {status}" if status is not None else type(exc).__name__
        return TDASEta(available=False, error=detail)
