from unittest.mock import MagicMock, patch

import pandas as pd

import db


def test_get_engine_builds_expected_connection_string(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_USER", "u")
    monkeypatch.setenv("WAREHOUSE_PASSWORD", "p")
    monkeypatch.setenv("WAREHOUSE_HOST", "h")
    monkeypatch.setenv("WAREHOUSE_PORT", "5432")
    monkeypatch.setenv("WAREHOUSE_DB", "d")

    with patch("db.create_engine") as mock_create_engine:
        db.get_engine()

    mock_create_engine.assert_called_once_with("postgresql+psycopg2://u:p@h:5432/d")


def test_get_engine_falls_back_to_sqlite_when_no_warehouse_host(monkeypatch):
    monkeypatch.delenv("WAREHOUSE_HOST", raising=False)
    monkeypatch.delenv("WAREHOUSE_SQLITE_PATH", raising=False)

    with patch("db.create_engine") as mock_create_engine:
        db.get_engine()

    mock_create_engine.assert_called_once_with("sqlite:///warehouse.db")


def test_append_table_writes_dataframe_and_returns_row_count(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_USER", "u")
    monkeypatch.setenv("WAREHOUSE_PASSWORD", "p")
    monkeypatch.setenv("WAREHOUSE_HOST", "h")
    monkeypatch.setenv("WAREHOUSE_PORT", "5432")
    monkeypatch.setenv("WAREHOUSE_DB", "d")

    df = pd.DataFrame({"apod_date": ["2026-07-30"], "title": ["A Beautiful Nebula"]})
    fake_engine = MagicMock()

    with patch("db.create_engine", return_value=fake_engine):
        with patch.object(pd.DataFrame, "to_sql") as mock_to_sql:
            row_count = db.append_table(df, "apod_history")

    mock_to_sql.assert_called_once_with(
        "apod_history", fake_engine, if_exists="append", index=False
    )
    assert row_count == 1


def test_read_table_queries_expected_table(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_USER", "u")
    monkeypatch.setenv("WAREHOUSE_PASSWORD", "p")
    monkeypatch.setenv("WAREHOUSE_HOST", "h")
    monkeypatch.setenv("WAREHOUSE_PORT", "5432")
    monkeypatch.setenv("WAREHOUSE_DB", "d")

    fake_engine = MagicMock()
    fake_df = pd.DataFrame({"apod_date": ["2026-07-30"]})

    with patch("db.create_engine", return_value=fake_engine):
        with patch("db.pd.read_sql", return_value=fake_df) as mock_read_sql:
            result = db.read_table("apod_history")

    mock_read_sql.assert_called_once_with("SELECT * FROM apod_history", fake_engine)
    assert result.equals(fake_df)
