import os

import requests

BASE_URL = "https://api.nasa.gov/planetary/apod"

# DEMO_KEY works out of the box but is rate-limited (30 req/hour, 50 req/day
# per IP). Get a free personal key at https://api.nasa.gov and set it as
# NASA_API_KEY to raise that limit.
DEFAULT_API_KEY = "DEMO_KEY"


class SourceUnavailableError(Exception):
    """Raised when api.nasa.gov cannot be reached, or rejects the request."""


def fetch_apod() -> dict:
    """Fetch today's Astronomy Picture of the Day.

    With no `date` param, NASA's API returns whatever the current day's
    entry is (falling back to the most recent one if today's hasn't been
    published yet).
    """
    # Read the env var at call time (not at import time) so it can be
    # overridden per-process/per-test rather than baked in at import.
    api_key = os.environ.get("NASA_API_KEY", DEFAULT_API_KEY)
    try:
        response = requests.get(BASE_URL, params={"api_key": api_key}, timeout=10)
        response.raise_for_status()
    except requests.RequestException as exc:
        raise SourceUnavailableError(
            "Could not reach api.nasa.gov — check your internet connection "
            "or NASA_API_KEY rate limit"
        ) from exc

    return response.json()
