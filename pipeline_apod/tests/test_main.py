from unittest.mock import patch

import pandas as pd
from dagster import materialize

import db
import source
from main import apod_history_table, raw_apod, raw_apod_completeness_check

FAKE_PAYLOAD = {
    "date": "2026-07-30",
    "title": "A Beautiful Nebula",
    "explanation": "Some long explanation text about the nebula.",
    "media_type": "image",
    "url": "https://apod.nasa.gov/apod/image/2607/nebula.jpg",
    "hdurl": "https://apod.nasa.gov/apod/image/2607/nebula_hd.jpg",
}


def test_apod_pipeline_loads_expected_row_and_check_passes():
    loaded = {}

    def fake_append_table(df: pd.DataFrame, table_name: str) -> int:
        loaded[table_name] = df
        return len(df)

    with patch.object(source, "fetch_apod", return_value=FAKE_PAYLOAD), patch.object(
        db, "append_table", side_effect=fake_append_table
    ):
        result = materialize(
            [raw_apod, apod_history_table, raw_apod_completeness_check]
        )

    assert result.success
    table = loaded["apod_history"]
    assert table.loc[0, "title"] == "A Beautiful Nebula"
    assert table.loc[0, "apod_date"] == "2026-07-30"

    check_evaluations = result.get_asset_check_evaluations()
    assert len(check_evaluations) == 1
    assert check_evaluations[0].passed


def test_apod_completeness_check_fails_on_missing_title():
    loaded = {}

    def fake_append_table(df: pd.DataFrame, table_name: str) -> int:
        loaded[table_name] = df
        return len(df)

    broken_payload = {**FAKE_PAYLOAD, "title": None}

    with patch.object(source, "fetch_apod", return_value=broken_payload), patch.object(
        db, "append_table", side_effect=fake_append_table
    ):
        result = materialize(
            [raw_apod, apod_history_table, raw_apod_completeness_check],
            raise_on_error=False,
        )

    check_evaluations = result.get_asset_check_evaluations()
    assert len(check_evaluations) == 1
    assert not check_evaluations[0].passed
