import pandas as pd
from dagster import (
    AssetCheckResult,
    Definitions,
    ScheduleDefinition,
    asset,
    asset_check,
    define_asset_job,
)

import db
import source


@asset
def raw_apod() -> pd.DataFrame:
    """Today's Astronomy Picture of the Day: title, explanation, image/video
    URL, and date."""
    payload = source.fetch_apod()
    row = {
        "apod_date": payload.get("date"),
        "title": payload.get("title"),
        "explanation": payload.get("explanation"),
        "media_type": payload.get("media_type"),
        "url": payload.get("url"),
        "hdurl": payload.get("hdurl"),
    }
    return pd.DataFrame([row])


@asset_check(asset=raw_apod)
def raw_apod_completeness_check(raw_apod: pd.DataFrame) -> AssetCheckResult:
    """Fails if today's entry is missing a title, explanation, or media URL —
    catches a malformed/empty NASA response before it reaches the warehouse.
    """
    row = raw_apod.iloc[0]
    has_title = bool(row["title"]) and pd.notna(row["title"])
    has_explanation = bool(row["explanation"]) and pd.notna(row["explanation"])
    has_url = bool(row["url"]) and pd.notna(row["url"])
    valid_media_type = row["media_type"] in ("image", "video")

    passed = has_title and has_explanation and has_url and valid_media_type
    return AssetCheckResult(
        passed=passed,
        metadata={
            "apod_date": str(row["apod_date"]),
            "has_title": has_title,
            "has_explanation": has_explanation,
            "has_url": has_url,
            "media_type": str(row["media_type"]),
        },
    )


@asset
def apod_history_table(raw_apod: pd.DataFrame) -> int:
    """Appends today's entry onto the running `apod_history` table."""
    return db.append_table(raw_apod, "apod_history")


refresh_apod_job = define_asset_job(name="refresh_apod_job")

refresh_apod_daily = ScheduleDefinition(
    name="refresh_apod_daily",
    job=refresh_apod_job,
    cron_schedule="0 6 * * *",
)

defs = Definitions(
    assets=[raw_apod, apod_history_table],
    asset_checks=[raw_apod_completeness_check],
    jobs=[refresh_apod_job],
    schedules=[refresh_apod_daily],
)
