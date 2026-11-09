"""History seeding: replays N days of store activity on a simulated clock, then bulk-loads it.

Orders arrive as a Poisson process shaped by hour of day, weekday and campaigns. Every order
is advanced through the same lifecycle code the live simulator uses, so history and live data
look alike. Orders still in flight at "now" are picked up by the live simulator on start.
"""

from __future__ import annotations

import heapq
import itertools
import logging
import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from storefront import admin
from storefront import reference as ref
from storefront.catalog import build_catalog
from storefront.config import Settings
from storefront.db import make_engine, utcnow
from storefront.engine import OrderCtx, StoreEngine, World
from storefront.ids import Ids
from storefront.scenarios import Scenario
from storefront.sinks import MemorySink, Sink

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class SeedPlan:
    days: int = 60
    orders_per_day: int = 300
    customers: int = 10_000
    sellers: int = 50
    products: int = 250
    random_seed: int = 7
    chaos_multiplier: float = 1.0


def demand_rate(world: World, t: datetime, orders_per_day: float) -> float:
    """Expected orders per second at time t."""
    local = t + timedelta(hours=6)
    campaign = world.active_campaign(t)
    multiplier = campaign.demand_multiplier if campaign else 1.0
    return orders_per_day / 86400 * ref.HOURLY_PROFILE[local.hour] * ref.WEEKDAY_PROFILE[local.weekday()] * multiplier


def simulate_history(sink: Sink, plan: SeedPlan, now: datetime) -> tuple[World, int, int]:
    """Run the store from `now - days` to `now`. Returns (world, orders placed, orders still open)."""
    rng = random.Random(plan.random_seed)
    ids = Ids()
    start = now - timedelta(days=plan.days)
    world = build_catalog(sink, ids, rng, now=now, history_start=start, n_customers=plan.customers,
                          n_sellers=plan.sellers, n_products=plan.products)
    scenario = Scenario(name="history", chaos_multiplier=plan.chaos_multiplier)
    store = StoreEngine(world, ids, rng, lambda: scenario)

    due: list[tuple[datetime, int, OrderCtx]] = []
    seq = itertools.count()

    def drain(until: datetime) -> None:
        while due and due[0][0] <= until:
            at, _, ctx = heapq.heappop(due)
            delay = store.advance(sink, ctx, at)
            if delay is not None:
                heapq.heappush(due, (at + timedelta(seconds=delay), next(seq), ctx))

    placed = 0
    t = start
    while True:
        t += timedelta(seconds=rng.expovariate(max(demand_rate(world, t, plan.orders_per_day), 1e-6)))
        if t >= now:
            break
        drain(t)
        for ctx, delay in store.place_order(sink, t):
            placed += 1
            heapq.heappush(due, (t + timedelta(seconds=delay), next(seq), ctx))
    drain(now)
    return world, placed, len(due)


def run_seed(settings: Settings, plan: SeedPlan) -> dict[str, object]:
    admin.init_db(settings)
    engine = make_engine(settings, admin=True)
    admin.reset_tables(engine)

    now = utcnow().replace(second=0, microsecond=0)
    sink = MemorySink()
    log.info("simulating %d days at ~%d orders/day ...", plan.days, plan.orders_per_day)
    _, placed, still_open = simulate_history(sink, plan, now)
    log.info("simulated %d orders (%d still in flight); loading ...", placed, still_open)
    counts = sink.flush(engine)
    engine.dispose()
    return {"orders": placed, "in_flight": still_open, "rows": sum(counts.values()), "tables": counts,
            "until": now.isoformat()}
