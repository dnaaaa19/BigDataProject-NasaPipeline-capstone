import os

import pandas as pd
from sqlalchemy import create_engine


def get_engine():
    """Build a SQLAlchemy engine for the warehouse.

    Uses the shared Postgres warehouse when WAREHOUSE_* env vars are set
    (Docker Compose / production). If they're not set, falls back to a
    local SQLite file so this pipeline can be run and materialized locally
    with zero external dependencies (no Postgres, no Docker required).
    """
    host = os.environ.get("WAREHOUSE_HOST")
    if not host:
        db_path = os.environ.get("WAREHOUSE_SQLITE_PATH", "warehouse.db")
        return create_engine(f"sqlite:///{db_path}")

    user = os.environ["WAREHOUSE_USER"]
    password = os.environ["WAREHOUSE_PASSWORD"]
    port = os.environ["WAREHOUSE_PORT"]
    db_name = os.environ["WAREHOUSE_DB"]
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db_name}")


def append_table(df: pd.DataFrame, table_name: str) -> int:
    """Append rows onto `table_name` instead of replacing it — apod_history
    is a running log, so each day's entry should add a row, not overwrite
    the previous ones."""
    engine = get_engine()
    df.to_sql(table_name, engine, if_exists="append", index=False)
    return len(df)


def read_table(table_name: str) -> pd.DataFrame:
    engine = get_engine()
    return pd.read_sql(f"SELECT * FROM {table_name}", engine)
