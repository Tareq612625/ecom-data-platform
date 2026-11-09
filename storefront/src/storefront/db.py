"""SQLAlchemy engines for the store database."""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine

from storefront.config import Settings

log = logging.getLogger(__name__)


def utcnow() -> datetime:
    """Naive UTC with millisecond precision, matching DATETIME2(3)."""
    now = datetime.now(UTC).replace(tzinfo=None)
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


def make_engine(settings: Settings, *, admin: bool = False, database: str | None = None) -> Engine:
    """`admin=True` connects as sa (DBA work only); otherwise as the `storefront` login."""
    url = URL.create(
        "mssql+pymssql",
        username="sa" if admin else "storefront",
        password=settings.mssql_sa_password if admin else settings.oltp_storefront_password,
        host=settings.oltp_host,
        port=settings.oltp_port,
        database=database or settings.oltp_database,
    )
    return create_engine(url, pool_pre_ping=True, pool_size=2, max_overflow=2)


def wait_for_server(settings: Settings, timeout_s: int = 300) -> None:
    engine = make_engine(settings, admin=True, database="master")
    deadline = time.monotonic() + timeout_s
    try:
        while True:
            try:
                with engine.connect() as conn:
                    conn.execute(text("SELECT 1"))
                return
            except Exception as exc:
                if time.monotonic() > deadline:
                    where = f"{settings.oltp_host}:{settings.oltp_port}"
                    raise RuntimeError(f"SQL Server at {where} not reachable") from exc
                log.info("waiting for SQL Server (%s)", type(exc).__name__)
                time.sleep(5)
    finally:
        engine.dispose()
