"""Shared SQL Server (mssql_local) helpers for the warehouse DAGs.

Reads the `mssql_local` Airflow connection (defined in docker-compose as
AIRFLOW_CONN_MSSQL_LOCAL) and builds a SQLAlchemy engine via pymssql.

The DDL/query helpers take a live SQLAlchemy **connection** (not an engine) so
the caller owns the transaction — that lets a DAG run drop + create + inserts in
one `engine.begin()` block and have everything roll back together on failure.
"""

from __future__ import annotations

CONN_ID = "mssql_local"


def get_connection():
    """Return the Airflow Connection object for the SQL Server."""
    from airflow.hooks.base import BaseHook

    return BaseHook.get_connection(CONN_ID)


def get_engine(database: str | None = None):
    """SQLAlchemy engine for the given database (defaults to the conn's database)."""
    from sqlalchemy import create_engine
    from sqlalchemy.engine import URL

    conn = get_connection()
    url = URL.create(
        "mssql+pymssql",
        username=conn.login,
        password=conn.password,
        host=conn.host,
        port=conn.port or 1433,
        database=database or conn.schema,
    )
    return create_engine(url)


def ensure_database() -> str:
    """Create the target database (conn.schema) if it doesn't exist; return its name.

    CREATE DATABASE can't run inside a transaction, so this uses its own
    AUTOCOMMIT connection to `master` — it is intentionally outside any
    data-loading transaction.
    """
    db_name = get_connection().schema
    engine = get_engine("master")
    try:
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as cur:
            cur.exec_driver_sql(
                f"IF DB_ID(N'{db_name}') IS NULL CREATE DATABASE [{db_name}]"
            )
    finally:
        engine.dispose()
    return db_name


def existing_tables(conn, names=None) -> set:
    """Base tables in dbo (optionally intersected with `names`). Runs on `conn`."""
    rows = conn.exec_driver_sql("SELECT name FROM sys.tables").fetchall()
    found = {r[0] for r in rows}
    return found & set(names) if names is not None else found


def drop_tables(conn, table_names) -> None:
    """Drop the given tables if they exist (pass children before parents)."""
    for table in table_names:
        conn.exec_driver_sql(
            f"IF OBJECT_ID(N'dbo.[{table}]', N'U') IS NOT NULL DROP TABLE dbo.[{table}]"
        )


def execute_script(conn, sql_text: str) -> None:
    """Run a multi-statement SQL script (statements separated by ';') on `conn`."""
    for stmt in (s.strip() for s in sql_text.split(";")):
        if stmt:
            conn.exec_driver_sql(stmt)


# --------------------------------------------------------------------------- #
# Incremental-load watermark (dbo.etl_watermark control table)
# --------------------------------------------------------------------------- #
def _ensure_watermark_table(conn) -> None:
    conn.exec_driver_sql(
        "IF OBJECT_ID(N'dbo.etl_watermark', N'U') IS NULL "
        "CREATE TABLE dbo.etl_watermark ("
        "  pipeline VARCHAR(100) NOT NULL CONSTRAINT PK_etl_watermark PRIMARY KEY, "
        "  last_order_id BIGINT NOT NULL, "
        "  updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME())"
    )


def get_watermark(engine, pipeline: str) -> int:
    """Last processed order_id for a pipeline (0 if never run)."""
    with engine.begin() as conn:
        _ensure_watermark_table(conn)
        row = conn.exec_driver_sql(
            f"SELECT last_order_id FROM dbo.etl_watermark WHERE pipeline = N'{pipeline}'"
        ).fetchone()
    return int(row[0]) if row else 0


def set_watermark(engine, pipeline: str, value: int) -> None:
    """Upsert the watermark — call this LAST, only after outputs are committed."""
    with engine.begin() as conn:
        _ensure_watermark_table(conn)
        conn.exec_driver_sql(
            "MERGE dbo.etl_watermark AS t "
            f"USING (SELECT N'{pipeline}' AS pipeline, {int(value)} AS last_order_id) AS s "
            "ON t.pipeline = s.pipeline "
            "WHEN MATCHED THEN UPDATE SET last_order_id = s.last_order_id, updated_at = SYSUTCDATETIME() "
            "WHEN NOT MATCHED THEN INSERT (pipeline, last_order_id) VALUES (s.pipeline, s.last_order_id);"
        )


def reset_watermarks(engine) -> None:
    """Clear all watermarks — used after a full source reload invalidates them."""
    with engine.begin() as conn:
        _ensure_watermark_table(conn)
        conn.exec_driver_sql("DELETE FROM dbo.etl_watermark")
