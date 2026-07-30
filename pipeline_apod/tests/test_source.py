from unittest.mock import Mock, patch

import pytest
import requests

import source


def test_fetch_apod_returns_parsed_json():
    fake_response = Mock()
    fake_response.json.return_value = {
        "date": "2026-07-30",
        "title": "A Beautiful Nebula",
        "explanation": "Some long explanation text about the nebula.",
        "media_type": "image",
        "url": "https://apod.nasa.gov/apod/image/2607/nebula.jpg",
        "hdurl": "https://apod.nasa.gov/apod/image/2607/nebula_hd.jpg",
    }
    fake_response.raise_for_status.return_value = None

    with patch("source.requests.get", return_value=fake_response) as mock_get:
        result = source.fetch_apod()

    assert result["title"] == "A Beautiful Nebula"
    mock_get.assert_called_once_with(
        "https://api.nasa.gov/planetary/apod",
        params={"api_key": "DEMO_KEY"},
        timeout=10,
    )


def test_fetch_apod_uses_env_var_api_key(monkeypatch):
    monkeypatch.setenv("NASA_API_KEY", "my-real-key")
    fake_response = Mock()
    fake_response.json.return_value = {"title": "x"}
    fake_response.raise_for_status.return_value = None

    with patch("source.requests.get", return_value=fake_response) as mock_get:
        source.fetch_apod()

    mock_get.assert_called_once_with(
        "https://api.nasa.gov/planetary/apod",
        params={"api_key": "my-real-key"},
        timeout=10,
    )


def test_fetch_apod_raises_source_unavailable_on_network_error():
    with patch("source.requests.get", side_effect=requests.ConnectionError("boom")):
        with pytest.raises(source.SourceUnavailableError):
            source.fetch_apod()
