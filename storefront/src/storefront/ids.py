"""Primary-key allocation.

The storefront is the only writer of `ecom_oltp.dbo` and `sim`, so keys come from in-memory
counters initialised from `MAX(pk) + 1`. This keeps bulk seeding fast (no round trip per row)
and makes keys deterministic for a given random seed.
"""

from __future__ import annotations

from collections import defaultdict

from sqlalchemy import func, select
from sqlalchemy.engine import Connection

from storefront.schema import TABLES, pk_columns


class Ids:
    def __init__(self, start: dict[str, int] | None = None) -> None:
        self._next: dict[str, int] = defaultdict(lambda: 1)
        self._next.update(start or {})

    def next(self, table: str) -> int:
        value = self._next[table]
        self._next[table] = value + 1
        return value

    @classmethod
    def from_db(cls, conn: Connection) -> Ids:
        start: dict[str, int] = {}
        for name, table in TABLES.items():
            pks = pk_columns(name)
            if len(pks) != 1 or table.schema == "ops":
                continue
            current = conn.execute(select(func.max(table.c[pks[0]]))).scalar()
            if isinstance(current, int):
                start[name] = current + 1
        return cls(start)
