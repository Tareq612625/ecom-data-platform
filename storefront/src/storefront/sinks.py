"""Where the engine's writes go.

The order engine is written once and runs against either sink:

* `MemorySink` keeps rows in memory and bulk-inserts them at the end (history seeding: tens of
  thousands of orders in a few minutes, with every lifecycle step applied in memory first).
* `SqlSink` writes each change to SQL Server inside the caller's transaction (live simulation:
  every step is a real commit that CDC picks up).
"""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import datetime
from typing import Any, Protocol

from sqlalchemy import and_, update
from sqlalchemy.engine import Connection, Engine

from storefront.schema import ALL_METADATA, TABLES, pk_columns

log = logging.getLogger(__name__)

Row = dict[str, Any]


class Sink(Protocol):
    def insert(self, table: str, row: Row, now: datetime) -> None: ...

    def update(self, table: str, key: Row, values: Row, now: datetime) -> None: ...

    def increment(self, table: str, key: Row, deltas: dict[str, int], now: datetime) -> None: ...


def _with_audit(table: str, row: Row, now: datetime) -> Row:
    cols = TABLES[table].c
    out = dict(row)
    if "created_at" in cols and "created_at" not in out:
        out["created_at"] = now
    if "updated_at" in cols and "updated_at" not in out:
        out["updated_at"] = now
    return out


def _touch(table: str, values: Row, now: datetime) -> Row:
    if "updated_at" in TABLES[table].c and "updated_at" not in values:
        return {**values, "updated_at": now}
    return values


class MemorySink:
    """Accumulates final row versions; `flush` writes them in foreign-key order."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[tuple, Row]] = defaultdict(dict)

    def _key(self, table: str, row: Row) -> tuple:
        return tuple(row[c] for c in pk_columns(table))

    def insert(self, table: str, row: Row, now: datetime) -> None:
        full = _with_audit(table, row, now)
        key = self._key(table, full)
        if key in self.rows[table]:
            raise ValueError(f"duplicate primary key {key} in {table}")
        self.rows[table][key] = full

    def update(self, table: str, key: Row, values: Row, now: datetime) -> None:
        self.rows[table][self._key(table, key)].update(_touch(table, values, now))

    def increment(self, table: str, key: Row, deltas: dict[str, int], now: datetime) -> None:
        row = self.rows[table][self._key(table, key)]
        for col, delta in deltas.items():
            row[col] += delta
        row.update(_touch(table, {}, now))

    def count(self, table: str) -> int:
        return len(self.rows.get(table, {}))

    def flush(self, engine: Engine) -> dict[str, int]:
        """Insert everything with multi-row VALUES statements (SQL Server: ≤1000 rows, ≤2100 params)."""
        counts: dict[str, int] = {}
        order = [t.name for md in ALL_METADATA for t in md.sorted_tables]
        with engine.begin() as conn:
            for name in order:
                rows = list(self.rows.get(name, {}).values())
                if not rows:
                    continue
                rows.sort(key=lambda r: tuple(r[c] for c in pk_columns(name)))
                table = TABLES[name]
                width = len(rows[0])
                chunk = max(1, min(1000, 2000 // width))
                for i in range(0, len(rows), chunk):
                    conn.execute(table.insert().values(rows[i : i + chunk]))
                counts[name] = len(rows)
                log.info("loaded %8d rows into %s.%s", len(rows), table.schema, name)
        return counts


class SqlSink:
    """Writes straight to SQL Server on the given connection (the caller owns the transaction)."""

    def __init__(self, conn: Connection) -> None:
        self.conn = conn

    def insert(self, table: str, row: Row, now: datetime) -> None:
        self.conn.execute(TABLES[table].insert().values(**_with_audit(table, row, now)))

    def update(self, table: str, key: Row, values: Row, now: datetime) -> None:
        tbl = TABLES[table]
        where = and_(*(tbl.c[k] == v for k, v in key.items()))
        self.conn.execute(update(tbl).where(where).values(**_touch(table, values, now)))

    def increment(self, table: str, key: Row, deltas: dict[str, int], now: datetime) -> None:
        tbl = TABLES[table]
        where = and_(*(tbl.c[k] == v for k, v in key.items()))
        values: Row = {col: tbl.c[col] + delta for col, delta in deltas.items()}
        self.conn.execute(update(tbl).where(where).values(**_touch(table, values, now)))
