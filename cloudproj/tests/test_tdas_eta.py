"""Unit tests for the generic official point-to-point ETA client."""

from unittest.mock import Mock, patch

import requests

from app.tdas_eta import fetch_tdas_eta


def test_tdas_uses_supplied_coordinates_and_parses_response() -> None:
    response = Mock()
    response.raise_for_status.return_value = None
    response.json.return_value = {
        "eta": "00:23",
        "distM": 11840,
        "jSpeed": "31 km/h",
    }
    with patch("app.tdas_eta.requests.post", return_value=response) as post:
        result = fetch_tdas_eta(22.33, 114.26, 22.30, 114.19)

    assert result.available
    assert result.eta_minutes == 23
    assert result.distance_km == 11.84
    assert result.average_speed_kph == 31
    payload = post.call_args.kwargs["json"]
    assert payload["start"]["lat"] == 22.33
    assert payload["start"]["long"] == 114.26
    assert payload["end"]["lat"] == 22.30
    assert payload["end"]["long"] == 114.19


def test_tdas_failure_is_explicit() -> None:
    response = Mock()
    response.status_code = 403
    response.raise_for_status.side_effect = requests.HTTPError(response=response)
    with patch("app.tdas_eta.requests.post", return_value=response):
        result = fetch_tdas_eta(22.33, 114.26, 22.30, 114.19)
    assert not result.available
    assert result.error == "HTTP 403"
