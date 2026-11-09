"""DBA tasks for `ecom_oltp`: database, logins, schemas, CDC. Every function is idempotent."""

from __future__ import annotations

import logging
import time

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import DBAPIError

from storefront.config import Settings
from storefront.db import make_engine, wait_for_server
from storefront.schema import CAPTURED_TABLES, dbo, debezium_signal, ops, sim

log = logging.getLogger(__name__)

CDC_TABLES = [t.name for t in CAPTURED_TABLES] + [debezium_signal.name]


def _secret(value: str, name: str) -> str:
    # quotes/brackets would break the DDL; % confuses pymssql's parameter formatting
    if len(value) < 12 or any(ch in value for ch in "']%"):
        raise ValueError(f"{name} must be at least 12 characters and contain no ', ] or %")
    return value


def _logins(settings: Settings) -> dict[str, str]:
    return {
        "storefront": _secret(settings.oltp_storefront_password, "OLTP_STOREFRONT_PASSWORD"),
        "debezium": _secret(settings.oltp_debezium_password, "OLTP_DEBEZIUM_PASSWORD"),
        "etl_read": _secret(settings.oltp_etl_read_password, "OLTP_ETL_READ_PASSWORD"),
        "reverse_etl": _secret(settings.oltp_reverse_etl_password, "OLTP_REVERSE_ETL_PASSWORD"),
    }


def _autocommit(engine: Engine) -> Connection:
    return engine.connect().execution_options(isolation_level="AUTOCOMMIT")


def init_db(settings: Settings) -> None:
    """Create the database, logins, users, schemas and any missing tables."""
    wait_for_server(settings)
    db = settings.oltp_database
    logins = _logins(settings)

    master = make_engine(settings, admin=True, database="master")
    with _autocommit(master) as conn:
        conn.exec_driver_sql(f"IF DB_ID(N'{db}') IS NULL CREATE DATABASE [{db}]")
        for login, password in logins.items():
            conn.exec_driver_sql(
                f"IF SUSER_ID(N'{login}') IS NULL "
                f"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF, DEFAULT_DATABASE = [{db}] "
                f"ELSE ALTER LOGIN [{login}] WITH PASSWORD = N'{password}'"
            )
        conn.exec_driver_sql("GRANT VIEW SERVER STATE TO [debezium]")
    master.dispose()

    engine = make_engine(settings, admin=True)
    with _autocommit(engine) as conn:
        for schema in ("ops", "sim"):
            conn.exec_driver_sql(f"IF SCHEMA_ID(N'{schema}') IS NULL EXEC(N'CREATE SCHEMA [{schema}]')")
        for login in logins:
            conn.exec_driver_sql(f"IF USER_ID(N'{login}') IS NULL CREATE USER [{login}] FOR LOGIN [{login}]")
        for role, member in (("db_datareader", "storefront"), ("db_datawriter", "storefront"),
                             ("db_datareader", "etl_read"), ("db_datareader", "debezium")):
            conn.exec_driver_sql(f"ALTER ROLE [{role}] ADD MEMBER [{member}]")
        conn.exec_driver_sql("GRANT VIEW DATABASE STATE TO [debezium]")
        conn.exec_driver_sql("GRANT SELECT, INSERT, UPDATE, DELETE ON SCHEMA::ops TO [reverse_etl]")
        conn.exec_driver_sql("GRANT SELECT ON SCHEMA::dbo TO [reverse_etl]")
    with engine.begin() as conn:
        for md in (dbo, ops, sim):
            md.create_all(conn, checkfirst=True)
    engine.dispose()
    log.info("database %s ready (logins: %s)", db, ", ".join(logins))


def cdc_enabled(engine: Engine) -> bool:
    with engine.connect() as conn:
        value = conn.execute(
            text("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()")
        ).scalar()
    return bool(value)


def reset_tables(engine: Engine) -> None:
    """Drop and recreate the store and simulation tables (ops is kept). CDC must be off."""
    if cdc_enabled(engine):
        raise RuntimeError("CDC is enabled on the store database; run `storefront cdc-disable` first")
    with engine.begin() as conn:
        sim.drop_all(conn, checkfirst=True)
        dbo.drop_all(conn, checkfirst=True)
        dbo.create_all(conn)
        sim.create_all(conn)


def cdc_enable(settings: Settings, attempts: int = 5) -> list[str]:
    """Enable CDC on the database and every captured table; tune the capture job.

    sp_cdc_enable_db / sp_cdc_enable_table can lose a deadlock (error 1205) to SQL Server Agent
    starting the CDC jobs. Every step checks what is already done, so the whole thing is retried.
    """
    for attempt in range(1, attempts + 1):
        try:
            return _cdc_enable_once(settings)
        except DBAPIError as exc:
            if "1205" not in str(exc.orig) or attempt == attempts:
                raise
            log.warning("deadlock while enabling CDC (attempt %d/%d), retrying", attempt, attempts)
            time.sleep(5 * attempt)
    raise AssertionError("unreachable")


def capture_job_running(conn: Connection) -> bool:
    """Is SQL Server Agent running this database's CDC capture job right now?"""
    return bool(conn.execute(text(
        "SELECT COUNT(*) FROM msdb.dbo.sysjobs j "
        "JOIN msdb.dbo.sysjobactivity a ON a.job_id = j.job_id "
        "WHERE j.name = 'cdc.' + DB_NAME() + '_capture' "
        "AND a.start_execution_date IS NOT NULL AND a.stop_execution_date IS NULL "
        "AND a.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)"
    )).scalar())


def _restart_capture_job(conn: Connection, timeout: float = 90.0) -> None:
    """Stop the capture job, wait until it has stopped, start it, and make sure it runs.

    sp_cdc_stop_job returns before the job has stopped; a start issued too early fails and the
    job stays stopped, so nothing is captured. Raise rather than leave CDC silently off.
    """
    if capture_job_running(conn):
        conn.exec_driver_sql("EXEC sys.sp_cdc_stop_job @job_type = N'capture'")
        deadline = time.monotonic() + timeout
        while capture_job_running(conn) and time.monotonic() < deadline:
            time.sleep(1)
    deadline = time.monotonic() + timeout
    while not capture_job_running(conn):
        if time.monotonic() > deadline:
            raise RuntimeError("the CDC capture job did not start; is SQL Server Agent running?")
        try:
            conn.exec_driver_sql("EXEC sys.sp_cdc_start_job @job_type = N'capture'")
        except DBAPIError as exc:  # e.g. still stopping: try again
            log.info("starting the capture job: %s", exc.orig)
        time.sleep(2)
    log.info("CDC capture job running")


def _cdc_enable_once(settings: Settings) -> list[str]:
    engine = make_engine(settings, admin=True)
    enabled: list[str] = []
    with _autocommit(engine) as conn:
        if not conn.execute(text("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()")).scalar():
            conn.exec_driver_sql("EXEC sys.sp_cdc_enable_db")
        tracked = {row[0] for row in conn.execute(text(
            "SELECT t.name FROM sys.tables t WHERE t.is_tracked_by_cdc = 1 AND SCHEMA_NAME(t.schema_id) = 'dbo'"
        ))}
        for name in CDC_TABLES:
            if name not in tracked:
                conn.exec_driver_sql(
                    "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', "
                    f"@source_name = N'{name}', @role_name = N'cdc_reader', @supports_net_changes = 0"
                )
                enabled.append(name)
        conn.exec_driver_sql("EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 1")
        conn.exec_driver_sql("EXEC sys.sp_cdc_change_job @job_type = N'cleanup', @retention = 4320")
        _restart_capture_job(conn)  # the 1-second polling interval takes effect on restart
        conn.exec_driver_sql("ALTER ROLE [cdc_reader] ADD MEMBER [debezium]")
        conn.exec_driver_sql("GRANT SELECT ON SCHEMA::cdc TO [debezium]")
    engine.dispose()
    log.info("CDC enabled on %d new tables (%d total)", len(enabled), len(CDC_TABLES))
    return enabled


def cdc_disable(settings: Settings) -> None:
    engine = make_engine(settings, admin=True)
    if cdc_enabled(engine):
        with _autocommit(engine) as conn:
            conn.exec_driver_sql("EXEC sys.sp_cdc_disable_db")
        log.info("CDC disabled")
    engine.dispose()


def cdc_status(settings: Settings) -> dict[str, object]:
    engine = make_engine(settings, admin=True)
    with engine.connect() as conn:
        db_enabled = bool(conn.execute(
            text("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()")).scalar())
        tracked = sorted(row[0] for row in conn.execute(text(
            "SELECT t.name FROM sys.tables t WHERE t.is_tracked_by_cdc = 1")))
        orders = conn.execute(text(
            "SELECT CASE WHEN OBJECT_ID(N'dbo.orders') IS NULL THEN 0 ELSE 1 END")).scalar()
        order_count = conn.execute(text("SELECT COUNT_BIG(*) FROM dbo.orders")).scalar() if orders else 0
    engine.dispose()
    return {"cdc_enabled": db_enabled, "tracked_tables": tracked, "orders": int(order_count or 0)}
