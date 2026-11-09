"""Live store: real wall-clock timestamps, one SQL transaction per business step.

Lifecycle delays are simulated time divided by `time_scale` (default 120: two simulated days
pass in about 24 real minutes), so CDC sees a steady, realistic mix of inserts and updates.
"""

from __future__ import annotations

import heapq
import itertools
import logging
import math
import random
import signal
import time
from pathlib import Path

from sqlalchemy import text

from storefront.clickstream import Clickstream
from storefront.config import Settings
from storefront.db import make_engine, utcnow
from storefront.engine import OrderCtx, StoreEngine
from storefront.ids import Ids
from storefront.loader import load_open_orders, load_world
from storefront.reports import ReportWriter, dhaka_date
from storefront.scenarios import ControlListener, ScenarioManager
from storefront.sinks import SqlSink

log = logging.getLogger(__name__)

PERIODIC = {"restock": 60.0, "price": 300.0, "profile": 120.0, "signup": 180.0, "reports": 600.0, "stats": 60.0}


class Simulator:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.rng = random.Random(settings.random_seed + int(time.time()))
        self.scenarios = ScenarioManager()
        self.control = ControlListener(settings.kafka_bootstrap, settings.control_topic)
        self.db = make_engine(settings)
        self.due: list[tuple[float, int, OrderCtx]] = []
        self.seq = itertools.count()
        self.store: StoreEngine | None = None
        self.click: Clickstream | None = None
        self.reports: ReportWriter | None = None
        self.running = True
        self.placed = 0
        self.steps = 0

    # ------------------------------------------------------------------ setup
    def _wait_for_seed(self) -> None:
        while self.running:
            try:
                with self.db.connect() as conn:
                    if conn.execute(text("SELECT COUNT_BIG(*) FROM dbo.orders")).scalar():
                        return
            except Exception as exc:  # noqa: BLE001 - database or tables not there yet
                log.debug("store not ready: %s", exc)
            log.info("waiting for the store to be seeded (Airflow DAG seed_ecom_history)")
            self._sleep(15)

    def bootstrap(self) -> None:
        self._wait_for_seed()
        with self.db.connect() as conn:
            world = load_world(conn)
            ids = Ids.from_db(conn)
            open_orders = load_open_orders(conn, self.rng)
        self.store = StoreEngine(world, ids, self.rng, self.scenarios.current)
        self.click = Clickstream(self.settings, world, self.rng)
        self.reports = ReportWriter(self.db, Path(self.settings.data_dir) / "landing", ids)
        self.due.clear()
        now = time.monotonic()
        for ctx in open_orders:
            self._schedule(ctx, now + self.rng.uniform(1, 120))
        log.info("store loaded: %d customers, %d SKUs, %d orders in flight",
                 len(world.customers), len(world.skus), len(open_orders))

    def _schedule(self, ctx: OrderCtx, at_monotonic: float) -> None:
        heapq.heappush(self.due, (at_monotonic, next(self.seq), ctx))

    def _sim_delay(self, seconds: float) -> float:
        return seconds / self.settings.time_scale

    # ------------------------------------------------------------------ main loop
    def run(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: self.stop())
        self.bootstrap()
        next_order = time.monotonic()
        next_run = {name: time.monotonic() for name in PERIODIC}
        while self.running:
            self._handle_control()
            if self.scenarios.paused:
                self._sleep(1)
                continue
            scenario = self.scenarios.current()
            mono = time.monotonic()
            try:
                rate = self.settings.orders_per_minute / 60 * scenario.order_rate_multiplier
                while mono >= next_order:
                    self._place()
                    next_order += self.rng.expovariate(rate)
                while self.due and self.due[0][0] <= mono:
                    _, _, ctx = heapq.heappop(self.due)
                    self._advance(ctx)
                for name, every in PERIODIC.items():
                    if mono >= next_run[name]:
                        getattr(self, f"_job_{name}")()
                        next_run[name] = mono + every
                self.click.background(utcnow(), sessions=self._poisson(rate * self.settings.sessions_per_order * 0.2))
            except Exception:
                log.exception("step failed; reloading state from the database")
                self._sleep(5)
                self.bootstrap()
            self._sleep(0.2)
        if self.click is not None:
            self.click.flush()
        self.control.close()

    def _poisson(self, lam: float) -> int:
        count, threshold, p = 0, math.exp(-lam), 1.0
        while True:
            p *= self.rng.random()
            if p <= threshold:
                return count
            count += 1

    def _place(self) -> None:
        now = utcnow()
        with self.db.begin() as conn:
            placed = self.store.place_order(SqlSink(conn), now)
        for ctx, delay in placed:
            self.placed += 1
            self._schedule(ctx, time.monotonic() + self._sim_delay(delay))
            self.click.for_order(ctx, now)

    def _advance(self, ctx: OrderCtx) -> None:
        now = utcnow()
        with self.db.begin() as conn:
            delay = self.store.advance(SqlSink(conn), ctx, now)
        self.steps += 1
        if delay is not None:
            self._schedule(ctx, time.monotonic() + self._sim_delay(delay))

    # ------------------------------------------------------------------ periodic jobs
    def _job_restock(self) -> None:
        with self.db.begin() as conn:
            self.store.restock_low(SqlSink(conn), utcnow())

    def _job_price(self) -> None:
        with self.db.begin() as conn:
            self.store.change_price(SqlSink(conn), utcnow())

    def _job_profile(self) -> None:
        with self.db.begin() as conn:
            self.store.update_customer(SqlSink(conn), utcnow())

    def _job_signup(self) -> None:
        with self.db.begin() as conn:
            self.store.signup(SqlSink(conn), utcnow())

    def _job_reports(self) -> None:
        for day in self.reports.pending_days(dhaka_date(utcnow())):
            self.reports.write_day(day)

    def _job_stats(self) -> None:
        log.info("scenario=%s placed=%d steps=%d in_flight=%d click_events=%d",
                 self.scenarios.current().name, self.placed, self.steps, len(self.due), self.click.sent)

    # ------------------------------------------------------------------ control
    def _handle_control(self) -> None:
        for message in self.control.poll():
            was_paused = self.scenarios.paused
            self.scenarios.apply(message)
            if self.scenarios.paused and not was_paused:
                log.info("paused: releasing database connections")
                self.db.dispose()
            elif was_paused and not self.scenarios.paused:
                log.info("resumed: reloading the store from the database")
                self.bootstrap()

    def stop(self) -> None:
        self.running = False

    def _sleep(self, seconds: float) -> None:
        """Sleep in small slices so SIGTERM stops the loop quickly."""
        end = time.monotonic() + seconds
        while self.running:
            remaining = end - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(0.2, remaining))
