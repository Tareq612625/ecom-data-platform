"""Daily files from the outside world, written to `<data_dir>/landing/`:

  settlements/<gateway>/<YYYY-MM-DD>.csv   what each payment gateway paid out for that Dhaka day
  remittances/<courier>/<YYYY-MM-DD>.csv   COD cash each courier handed over that day

They're built from `sim.gateway_ledger` (the gateways' truth, including captures the store never
recorded) and delivered COD shipments. Injected discrepancies are decided by a hash of the
transaction or tracking number, so regenerating a day always gives the same file, and each one
is written once to `sim.ground_truth`.
"""

from __future__ import annotations

import csv
import hashlib
import logging
import os
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from sqlalchemy import select, text
from sqlalchemy.engine import Engine

from storefront.catalog import dhaka_midnight_utc
from storefront.ids import Ids
from storefront.scenarios import BACKGROUND_CHAOS
from storefront.schema import ground_truth

log = logging.getLogger(__name__)

DHAKA = timedelta(hours=6)


def dhaka_date(ts: datetime) -> date:
    return (ts + DHAKA).date()


def next_banking_day(day: date) -> date:
    """Bangladesh banks close on Friday and Saturday."""
    nxt = day + timedelta(days=1)
    while nxt.weekday() in (4, 5):
        nxt += timedelta(days=1)
    return nxt


def _unit(key: str, salt: str) -> float:
    return int(hashlib.sha256(f"{salt}:{key}".encode()).hexdigest()[:8], 16) / 0xFFFFFFFF


def _write_csv(path: Path, header: list[str], rows: list[list[object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        writer.writerows(rows)
    os.replace(tmp, path)


class ReportWriter:
    def __init__(self, engine: Engine, landing: Path, ids: Ids) -> None:
        self.engine = engine
        self.landing = landing
        self.ids = ids

    def _truth(self, conn, rule: str, ref_key: str, order_id: int | None, amount: Decimal | None,
               detail: str, at: datetime) -> None:
        exists = conn.execute(select(ground_truth.c.gt_id).where(
            ground_truth.c.rule_id == rule, ground_truth.c.ref == ref_key)).first()
        if not exists:
            conn.execute(ground_truth.insert().values(
                gt_id=self.ids.next("ground_truth"), rule_id=rule, ref=ref_key, order_id=order_id,
                amount=amount, detail=detail, injected_at=at))

    def pending_days(self, today: date) -> list[date]:
        """Every Dhaka day with activity, before today, that has no settlement file yet."""
        with self.engine.connect() as conn:
            first = conn.execute(text("SELECT MIN(occurred_at) FROM sim.gateway_ledger")).scalar()
        if first is None:
            return []
        days, day = [], dhaka_date(first)
        while day < today:
            if not (self.landing / "settlements" / "_done" / f"{day}.ok").exists():
                days.append(day)
            day += timedelta(days=1)
        return days

    def write_day(self, day: date) -> None:
        start, end = dhaka_midnight_utc(day), dhaka_midnight_utc(day + timedelta(days=1))
        with self.engine.begin() as conn:
            self._settlements(conn, day, start, end)
            self._remittances(conn, day, start)
        marker = self.landing / "settlements" / "_done" / f"{day}.ok"
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.touch()
        log.info("reports written for %s", day)

    def _settlements(self, conn, day: date, start: datetime, end: datetime) -> None:
        rows = conn.execute(text("""
            SELECT l.gateway, l.gateway_txn_id, l.order_number, l.kind, l.amount, l.fee, l.occurred_at,
                   l.recorded_in_store, o.order_id
            FROM sim.gateway_ledger l LEFT JOIN dbo.orders o ON o.order_number = l.order_number
            WHERE l.occurred_at >= :start AND l.occurred_at < :end
            ORDER BY l.occurred_at"""), {"start": start, "end": end}).all()
        settle_on = next_banking_day(day)
        by_gateway: dict[str, list[list[object]]] = {}
        for gateway, txn, order_ref, kind, amount, fee, at, recorded, order_id in rows:
            if kind == "capture" and recorded and _unit(txn, "E2") < BACKGROUND_CHAOS["E2"]:
                self._truth(conn, "E2", txn, order_id, amount, "captured in the store, never settled", at)
                continue
            signed = amount if kind == "capture" else -amount
            by_gateway.setdefault(gateway, []).append(
                [settle_on.isoformat(), txn, order_ref, kind, f"{signed:.2f}", f"{fee:.2f}",
                 f"{signed - fee:.2f}", at.isoformat(sep=" ")])
        header = ["settlement_date", "gateway_txn_id", "order_ref", "type",
                  "amount", "fee", "net_amount", "occurred_at"]
        for gateway in ("bkash", "nagad", "rocket", "card"):
            _write_csv(self.landing / "settlements" / gateway / f"{day}.csv", header, by_gateway.get(gateway, []))

    def _remittances(self, conn, day: date, start: datetime) -> None:
        # a parcel delivered on day D is remitted on D+2 … D+5 (by hash of its tracking number)
        rows = conn.execute(text("""
            SELECT c.name, s.tracking_no, s.cod_amount, s.delivered_at, s.order_id
            FROM dbo.shipments s JOIN dbo.couriers c ON c.courier_id = s.courier_id
            WHERE s.cod_amount > 0 AND s.status = 'delivered'
              AND s.delivered_at >= :lo AND s.delivered_at < :hi"""),
            {"lo": start - timedelta(days=5), "hi": start - timedelta(days=1)}).all()
        by_courier: dict[str, list[list[object]]] = {}
        rate = BACKGROUND_CHAOS["DQ-005"]
        for courier, tracking, cod, delivered_at, order_id in rows:
            lag = 2 + int(_unit(tracking, "lag") * 4)
            if dhaka_date(delivered_at) + timedelta(days=lag) != day:
                continue
            roll = _unit(tracking, "DQ-005")
            if roll < rate:
                self._truth(conn, "DQ-005", tracking, order_id, cod, "COD collected, never remitted", delivered_at)
                continue
            remitted = cod
            if roll < rate * 1.5:
                remitted = cod - Decimal(50 + int(_unit(tracking, "short") * 150))
                self._truth(conn, "DQ-005", f"{tracking}:short", order_id, cod - remitted, "COD short-remitted",
                            delivered_at)
            by_courier.setdefault(courier, []).append(
                [day.isoformat(), tracking, f"{cod:.2f}", f"{remitted:.2f}", delivered_at.isoformat(sep=" ")])
        header = ["remittance_date", "tracking_no", "cod_amount", "remitted_amount", "delivered_at"]
        couriers = [name for (name,) in conn.execute(text("SELECT name FROM dbo.couriers")).all()]
        for courier in couriers:
            slug = courier.lower().replace(" ", "_")
            _write_csv(self.landing / "remittances" / slug / f"{day}.csv", header, by_courier.get(courier, []))
