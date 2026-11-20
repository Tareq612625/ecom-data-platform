"""The simulated store: places orders and moves each one through its lifecycle.

`StoreEngine.advance(ctx)` applies the next step of one order and returns how many simulated
seconds until the step after it (or None when the order is finished). The same code runs
for history seeding (MemorySink, simulated clock) and live simulation (SqlSink, wall clock).

Every injected data-quality fault is written to `sim.ground_truth`, so detection can be
measured exactly (docs/05-data-quality.md §6).
"""

from __future__ import annotations

import bisect
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

from storefront import domain as d
from storefront import reference as ref
from storefront.ids import Ids
from storefront.scenarios import Scenario
from storefront.sinks import Sink

CENT = Decimal("0.01")
MINUTE, HOUR, DAY = 60.0, 3600.0, 86400.0
FREE_SHIPPING_FROM = Decimal("1500")


def money(value: Decimal | float | int | str) -> Decimal:
    return Decimal(str(value)).quantize(CENT, ROUND_HALF_UP)


SERIAL_REFUSER_SHARE = 0.07


def serial_refuser(customer_id: int) -> bool:
    """Hidden, fixed trait: about 7 % of customers habitually refuse COD parcels.

    Derived from the id (multiplicative hash), not stored, so it survives simulator restarts and
    is the same for history seeding and live trading without a schema change."""
    return (customer_id * 2654435761) % 2**32 < SERIAL_REFUSER_SHARE * 2**32


# --------------------------------------------------------------------------- world model
@dataclass
class Customer:
    customer_id: int
    signup_at: datetime
    phone_verified: bool
    segment: str
    orders: int = 0


@dataclass
class Address:
    address_id: int
    customer_id: int
    division: str
    district: str
    is_default: bool


@dataclass
class Sku:
    sku_id: int
    product_id: int
    seller_id: int
    top_category: str
    list_price: Decimal
    price_id: int
    weight: float


@dataclass
class Stock:
    on_hand: int
    reserved: int

    @property
    def available(self) -> int:
        return self.on_hand - self.reserved


@dataclass
class Campaign:
    campaign_id: int
    name: str
    starts_at: datetime
    ends_at: datetime
    discount_pct: Decimal
    demand_multiplier: float


@dataclass
class Coupon:
    coupon_id: int
    code: str
    discount_type: str
    value: Decimal
    min_order: Decimal
    max_uses: int
    used: int
    valid_from: datetime
    valid_to: datetime


@dataclass
class World:
    """In-memory mirror of the reference data the engine needs to make decisions."""

    customers: list[Customer]  # sorted by signup_at
    addresses: dict[int, list[Address]]
    skus: list[Sku]
    stock: dict[tuple[int, int], Stock]
    warehouses: dict[int, tuple[str, str]]  # id -> (name, division)
    couriers: dict[int, tuple[str, float]]  # id -> (name, transit factor)
    campaigns: list[Campaign]
    coupons: list[Coupon]
    signup_times: list[datetime] = field(default_factory=list)
    by_id: dict[int, Customer] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.customers.sort(key=lambda c: c.signup_at)
        self.signup_times = [c.signup_at for c in self.customers]
        self.by_id = {c.customer_id: c for c in self.customers}
        self._sku_weights = [s.weight for s in self.skus]

    def add_customer(self, customer: Customer, address: Address) -> None:
        self.customers.append(customer)
        self.signup_times.append(customer.signup_at)
        self.by_id[customer.customer_id] = customer
        self.addresses.setdefault(customer.customer_id, []).append(address)

    def pick_customer(self, now: datetime, rng: random.Random) -> Customer | None:
        eligible = bisect.bisect_right(self.signup_times, now)
        return self.customers[rng.randrange(eligible)] if eligible else None

    def default_address(self, customer_id: int) -> Address:
        addrs = self.addresses[customer_id]
        return next((a for a in addrs if a.is_default), addrs[0])

    def pick_skus(self, rng: random.Random, k: int) -> list[Sku]:
        picked: dict[int, Sku] = {}
        for sku in rng.choices(self.skus, weights=self._sku_weights, k=k * 3):
            picked.setdefault(sku.sku_id, sku)
            if len(picked) == k:
                break
        return list(picked.values())

    def active_campaign(self, now: datetime) -> Campaign | None:
        return next((c for c in self.campaigns if c.starts_at <= now < c.ends_at), None)

    def warehouse_for(self, division: str) -> list[int]:
        """Warehouses ordered by preference: same division first, then Dhaka, then the rest."""
        ids = list(self.warehouses)
        return sorted(ids, key=lambda w: (self.warehouses[w][1] != division, self.warehouses[w][1] != "Dhaka", w))


# --------------------------------------------------------------------------- order context
@dataclass
class Line:
    order_item_id: int
    sku_id: int
    product_id: int
    seller_id: int
    warehouse_id: int
    quantity: int
    line_total: Decimal
    top_category: str


@dataclass
class OrderCtx:
    order_id: int
    order_number: str
    customer_id: int
    division: str
    payment_method: str
    status: str
    total: Decimal
    lines: list[Line]
    payment_id: int
    paid: bool = False
    attempts: int = 0
    shipment_id: int | None = None
    courier_id: int | None = None
    warehouse_id: int | None = None
    promised_at: datetime | None = None
    shipped_at: datetime | None = None
    delivery_failures: int = 0
    refuses: bool = False
    late: bool = False
    after_delivery: str | None = None
    return_id: int | None = None
    return_line: Line | None = None
    coupon_discount: Decimal = Decimal(0)  # order-level; lines carry only campaign discounts
    skip_refund: bool = False

    @property
    def prepaid(self) -> bool:
        return self.payment_method != "cod"


# --------------------------------------------------------------------------- engine
class StoreEngine:
    def __init__(
        self,
        world: World,
        ids: Ids,
        rng: random.Random,
        scenario: Callable[[], Scenario],
    ) -> None:
        self.world = world
        self.ids = ids
        self.rng = rng
        self.scenario = scenario

    # ---------------------------------------------------------------- helpers
    def _chaos(self, rule: str) -> bool:
        rate = self.scenario().chaos_rate(rule)
        return rate > 0 and self.rng.random() < rate

    def _truth(self, sink: Sink, rule: str, ref_key: str, order_id: int | None,
               amount: Decimal | None, detail: str, now: datetime) -> None:
        sink.insert("ground_truth", {
            "gt_id": self.ids.next("ground_truth"), "rule_id": rule, "ref": ref_key,
            "order_id": order_id, "amount": amount, "detail": detail, "injected_at": now,
        }, now)

    def _ledger(self, sink: Sink, gateway: str, order_number: str, kind: str, amount: Decimal,
                now: datetime, *, recorded: bool) -> str:
        ledger_id = self.ids.next("gateway_ledger")
        txn = f"{ref.GATEWAY_PREFIX.get(gateway, 'BK')}{ledger_id:010d}"
        fee_pct = Decimal(str(ref.GATEWAY_FEE_PCT.get(gateway, 0.015)))
        sink.insert("gateway_ledger", {
            "ledger_id": ledger_id, "gateway": gateway, "gateway_txn_id": txn,
            "order_number": order_number, "kind": kind, "amount": amount,
            "fee": money(amount * fee_pct) if kind == "capture" else money(0),
            "recorded_in_store": recorded, "occurred_at": now,
        }, now)
        return txn

    def _status(self, sink: Sink, ctx: OrderCtx, new: str, now: datetime, actor: str = "system") -> None:
        sink.insert("order_status_history", {
            "history_id": self.ids.next("order_status_history"), "order_id": ctx.order_id,
            "from_status": ctx.status, "to_status": new, "actor": actor, "changed_at": now,
        }, now)
        sink.update("orders", {"order_id": ctx.order_id}, {"status": new}, now)
        ctx.status = new

    def _shipment_event(self, sink: Sink, ctx: OrderCtx, event: str, status: str, now: datetime,
                        **extra: object) -> None:
        location = self.world.warehouses[ctx.warehouse_id][0] if event in ("picked", "rto_received") else ctx.division
        sink.insert("shipment_events", {
            "event_id": self.ids.next("shipment_events"), "shipment_id": ctx.shipment_id,
            "event_type": event, "location": location, "event_at": now,
        }, now)
        sink.update("shipments", {"shipment_id": ctx.shipment_id}, {"status": status, **extra}, now)

    def _move_stock(self, sink: Sink, sku_id: int, wh: int, now: datetime, *, on_hand: int = 0,
                    reserved: int = 0, reason: str | None = None, order_id: int | None = None) -> None:
        stock = self.world.stock[(sku_id, wh)]
        stock.on_hand += on_hand
        stock.reserved += reserved
        deltas = {k: v for k, v in (("on_hand", on_hand), ("reserved", reserved)) if v}
        if deltas:
            sink.increment("inventory", {"sku_id": sku_id, "warehouse_id": wh}, deltas, now)
        if on_hand and reason:
            sink.insert("inventory_movements", {
                "movement_id": self.ids.next("inventory_movements"), "sku_id": sku_id,
                "warehouse_id": wh, "qty_delta": on_hand, "reason": reason, "ref_order_id": order_id,
            }, now)

    def restock(self, sink: Sink, sku_id: int, wh: int, now: datetime, qty: int | None = None) -> None:
        self._move_stock(sink, sku_id, wh, now, on_hand=qty or self.rng.randint(100, 300), reason="restock")

    def _release(self, sink: Sink, ctx: OrderCtx, now: datetime) -> None:
        for line in ctx.lines:
            self._move_stock(sink, line.sku_id, line.warehouse_id, now, reserved=-line.quantity)

    # ---------------------------------------------------------------- placing orders
    def place_order(self, sink: Sink, now: datetime) -> list[tuple[OrderCtx, float]]:
        customer = self.world.pick_customer(now, self.rng)
        if customer is None:
            return []
        address = self.world.default_address(customer.customer_id)
        cart = self._cart(sink, address.division, now)
        method = self.rng.choices(list(ref.PAYMENT_METHOD_WEIGHTS), list(ref.PAYMENT_METHOD_WEIGHTS.values()))[0]
        channel = self.rng.choices(d.CHANNELS, (0.35, 0.65))[0]
        placed = [self._create_order(sink, now, customer, address, cart, method, channel)]
        if self._chaos("DQ-001"):
            # double submit: same cart again, new idempotency key, seconds later
            dup = self._create_order(sink, now, customer, address, cart, method, channel)
            self._truth(sink, "DQ-001", f"order:{dup[0].order_id}", dup[0].order_id, dup[0].total,
                        f"duplicate of order {placed[0][0].order_id}", now)
            placed.append(dup)
        return placed

    def _cart(self, sink: Sink, division: str, now: datetime) -> list[tuple[Sku, int, int]]:
        n_lines = self.rng.choices((1, 2, 3, 4), (0.55, 0.28, 0.12, 0.05))[0]
        cart = []
        for sku in self.world.pick_skus(self.rng, n_lines):
            qty = self.rng.choices((1, 2, 3), (0.8, 0.15, 0.05))[0]
            preferred = self.world.warehouse_for(division)
            wh = next((w for w in preferred if self.world.stock[(sku.sku_id, w)].available >= qty), None)
            if wh is None:
                wh = preferred[0]
                self.restock(sink, sku.sku_id, wh, now)
            cart.append((sku, qty, wh))
        return cart

    def _create_order(self, sink: Sink, now: datetime, customer: Customer, address: Address,
                      cart: list[tuple[Sku, int, int]], method: str, channel: str) -> tuple[OrderCtx, float]:
        order_id = self.ids.next("orders")
        campaign = self.world.active_campaign(now)
        pct = (campaign.discount_pct if campaign else Decimal(0)) + Decimal(str(self.scenario().discount_boost_pct))

        lines: list[Line] = []
        item_rows = []
        for sku, qty, wh in cart:
            # stock may have moved since the cart was built (duplicate submits share a cart)
            if self.world.stock[(sku.sku_id, wh)].available < qty:
                self.restock(sink, sku.sku_id, wh, now)
            gross = sku.list_price * qty
            discount = money(gross * pct / 100)
            line = Line(self.ids.next("order_items"), sku.sku_id, sku.product_id, sku.seller_id, wh, qty,
                        gross - discount, sku.top_category)
            lines.append(line)
            item_rows.append({
                "order_item_id": line.order_item_id, "order_id": order_id, "sku_id": sku.sku_id,
                "seller_id": sku.seller_id, "fulfilment_warehouse_id": wh, "quantity": qty,
                "unit_price": sku.list_price, "discount": discount, "line_total": line.line_total,
            })

        subtotal = sum((line.line_total for line in lines), Decimal(0))
        coupon, coupon_discount = self._coupon(subtotal, now)
        if self._chaos("DQ-008"):
            subtotal += money(self.rng.randint(5, 60))  # header no longer equals the sum of its lines
            self._truth(sink, "DQ-008", f"order:{order_id}", order_id, None, "subtotal differs from Σ line_total", now)
        shipping = Decimal(0) if subtotal >= FREE_SHIPPING_FROM else Decimal(60 if address.division == "Dhaka" else 120)
        total = subtotal - coupon_discount + shipping
        order_number = f"BD{order_id:09d}"

        sink.insert("orders", {
            "order_id": order_id, "order_number": order_number,
            "idempotency_key": f"{self.rng.getrandbits(128):032x}", "customer_id": customer.customer_id,
            "shipping_address_id": address.address_id, "campaign_id": campaign.campaign_id if campaign else None,
            "channel": channel, "status": "placed", "payment_method": method, "subtotal": subtotal,
            "discount_total": coupon_discount, "shipping_fee": shipping, "total_amount": total, "placed_at": now,
        }, now)
        for row in item_rows:
            sink.insert("order_items", row, now)
        for line in lines:
            self._move_stock(sink, line.sku_id, line.warehouse_id, now, reserved=line.quantity)
        if coupon is not None:
            coupon.used += 1
            sink.insert("order_coupons", {"order_id": order_id, "coupon_id": coupon.coupon_id,
                                          "discount_amount": coupon_discount}, now)
            sink.increment("coupons", {"coupon_id": coupon.coupon_id}, {"used_count": 1}, now)

        payment_id = self.ids.next("payments")
        sink.insert("payments", {
            "payment_id": payment_id, "order_id": order_id, "method": method,
            "provider": method if method != "cod" else "cash", "gateway_txn_id": None, "amount": total,
            "status": "pending", "captured_at": None,
        }, now)

        ctx = OrderCtx(order_id, order_number, customer.customer_id, address.division, method, "placed",
                       total, lines, payment_id, coupon_discount=coupon_discount)
        sink.insert("order_status_history", {
            "history_id": self.ids.next("order_status_history"), "order_id": order_id, "from_status": None,
            "to_status": "placed", "actor": "customer", "changed_at": now,
        }, now)
        ctx.refuses = method == "cod" and self.rng.random() < self._refusal_risk(
            customer, total, address, now, coupon_used=coupon_discount > 0)
        customer.orders += 1
        if ctx.prepaid:
            self._status(sink, ctx, "payment_pending", now)
            return ctx, self.rng.uniform(5, 60)
        self._status(sink, ctx, "confirmed", now)
        return ctx, self.rng.uniform(2 * HOUR, 8 * HOUR)

    def _coupon(self, subtotal: Decimal, now: datetime) -> tuple[Coupon | None, Decimal]:
        if self.rng.random() > 0.2:
            return None, Decimal(0)
        usable = [c for c in self.world.coupons
                  if c.valid_from <= now < c.valid_to and c.used < c.max_uses and subtotal >= c.min_order]
        if not usable:
            return None, Decimal(0)
        coupon = self.rng.choice(usable)
        raw = subtotal * coupon.value / 100 if coupon.discount_type == "pct" else coupon.value
        return coupon, money(min(raw, subtotal * Decimal("0.3")))

    def _refusal_risk(self, customer: Customer, total: Decimal, address: Address, now: datetime,
                      coupon_used: bool = False) -> float:
        """Hidden truth behind COD refusals; the RTO model (P7) tries to learn it.

        Every input is something the model can see (or learn from history): order value, first
        order, account age, phone verification, division, hour, coupon, and the customer's own
        habit. The habit matters most, as in real Bangladeshi COD: a few customers (fake or prank
        orders, "order now, decide at the door") refuse again and again, which the model sees as
        past_rto_rate once they have history.
        """
        local_hour = (now + timedelta(hours=6)).hour
        risk = 0.03
        risk += 0.10 if customer.orders == 0 else 0.0
        risk += 0.06 if total > 5000 else 0.0
        risk += 0.08 if not customer.phone_verified else 0.0
        risk += -0.02 if address.division == "Dhaka" else 0.04
        risk += 0.05 if local_hour < 6 else 0.0
        risk += 0.05 if (now - customer.signup_at) < timedelta(days=3) else 0.0
        risk += 0.03 if coupon_used else 0.0
        risk += 0.40 if serial_refuser(customer.customer_id) else 0.0
        return min(0.95, max(0.01, risk))

    # ---------------------------------------------------------------- lifecycle
    def advance(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float | None:
        handler = {
            "payment_pending": self._pay,
            "paid": self._confirm,
            "confirmed": self._pack_or_cancel,
            "packed": self._ship,
            "shipped": self._out_for_delivery,
            "out_for_delivery": self._attempt_delivery,
            "delivery_failed": self._retry_or_rto,
            "rto": self._receive_rto,
            "delivered": self._after_delivery,
            "return_requested": self._receive_return,
            "returned": self._refund_return,
            "cancelled": self._refund_cancelled,
        }.get(ctx.status)
        return handler(sink, ctx, now) if handler else None

    def _pay(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float | None:
        if self._chaos("DQ-004"):
            # process bug: order confirmed although nothing was captured; it ships and gets delivered
            self._status(sink, ctx, "confirmed", now)
            self._truth(sink, "DQ-004", f"order:{ctx.order_id}", ctx.order_id, ctx.total,
                        "confirmed and fulfilled without a captured payment", now)
            return self.rng.uniform(2 * HOUR, 8 * HOUR)

        ctx.attempts += 1
        latency = int(self.rng.lognormvariate(6.2, 0.5))
        success = self.rng.random() < self.scenario().payment_success(ctx.payment_method)

        if success and self._chaos("DQ-003"):
            # the gateway captured the money but its callback never reached the store
            txn = self._ledger(sink, ctx.payment_method, ctx.order_number, "capture", ctx.total, now, recorded=False)
            self._attempt(sink, ctx, "timeout", "CALLBACK_LOST", latency, now)
            self._truth(sink, "DQ-003", txn, ctx.order_id, ctx.total, "gateway captured, store never recorded it", now)
            return self._fail_payment(sink, ctx, now)

        if success:
            txn = self._ledger(sink, ctx.payment_method, ctx.order_number, "capture", ctx.total, now, recorded=True)
            self._attempt(sink, ctx, "success", None, latency, now)
            sink.update("payments", {"payment_id": ctx.payment_id},
                        {"status": "captured", "gateway_txn_id": txn, "captured_at": now}, now)
            ctx.paid = True
            if self._chaos("DQ-002"):
                dup_txn = self._ledger(sink, ctx.payment_method, ctx.order_number, "capture", ctx.total, now,
                                       recorded=True)
                dup_id = self.ids.next("payments")
                sink.insert("payments", {
                    "payment_id": dup_id, "order_id": ctx.order_id, "method": ctx.payment_method,
                    "provider": ctx.payment_method, "gateway_txn_id": dup_txn, "amount": ctx.total,
                    "status": "captured", "captured_at": now,
                }, now)
                self._truth(sink, "DQ-002", dup_txn, ctx.order_id, ctx.total, "customer charged twice", now)
            self._status(sink, ctx, "paid", now, actor="gateway")
            return self.rng.uniform(1 * MINUTE, 10 * MINUTE)

        result = self.rng.choices(("declined", "timeout", "error"), (0.6, 0.3, 0.1))[0]
        code = {"declined": "INSUFFICIENT_BALANCE", "timeout": "GATEWAY_TIMEOUT", "error": "GATEWAY_5XX"}[result]
        self._attempt(sink, ctx, result, code, latency, now)
        if ctx.attempts < 3:
            return self.rng.uniform(30, 180)
        return self._fail_payment(sink, ctx, now)

    def _attempt(self, sink: Sink, ctx: OrderCtx, result: str, code: str | None, latency: int,
                 now: datetime) -> None:
        sink.insert("payment_attempts", {
            "attempt_id": self.ids.next("payment_attempts"), "payment_id": ctx.payment_id,
            "gateway": ctx.payment_method, "result": result, "error_code": code,
            "gateway_latency_ms": latency, "attempted_at": now,
        }, now)

    def _fail_payment(self, sink: Sink, ctx: OrderCtx, now: datetime) -> None:
        sink.update("payments", {"payment_id": ctx.payment_id}, {"status": "failed"}, now)
        self._release(sink, ctx, now)
        self._status(sink, ctx, "cancelled", now)
        return None

    def _confirm(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float:
        self._status(sink, ctx, "confirmed", now)
        return self.rng.uniform(2 * HOUR, 8 * HOUR)

    def _pack_or_cancel(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float | None:
        if self.rng.random() < 0.03:
            return self._cancel(sink, ctx, now)
        courier_id = self._courier(ctx.division)
        ctx.shipment_id = self.ids.next("shipments")
        ctx.courier_id = courier_id
        ctx.warehouse_id = ctx.lines[0].warehouse_id
        days = 2 if ctx.division == "Dhaka" else 3 if ctx.division == "Chattogram" else 4
        ctx.promised_at = now + timedelta(days=days)
        sink.insert("shipments", {
            "shipment_id": ctx.shipment_id, "order_id": ctx.order_id, "courier_id": courier_id,
            "warehouse_id": ctx.warehouse_id, "tracking_no": f"TRK{ctx.shipment_id:010d}",
            "cod_amount": ctx.total if not ctx.prepaid else Decimal(0), "status": "created",
            "promised_at": ctx.promised_at, "shipped_at": None, "delivered_at": None,
        }, now)
        self._status(sink, ctx, "packed", now)
        return self.rng.uniform(2 * HOUR, 10 * HOUR)

    def _courier(self, division: str) -> int:
        ids = list(self.world.couriers)
        weights = [1.6 if self.world.couriers[c][1] < 1 and division == "Dhaka" else 1.0 for c in ids]
        return self.rng.choices(ids, weights)[0]

    def _cancel(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float | None:
        self._release(sink, ctx, now)
        self._status(sink, ctx, "cancelled", now, actor="customer")
        if not ctx.paid:
            sink.update("payments", {"payment_id": ctx.payment_id}, {"status": "cancelled"}, now)
            return None
        if self._chaos("DQ-006"):
            ctx.skip_refund = True
            self._truth(sink, "DQ-006", f"order:{ctx.order_id}", ctx.order_id, ctx.total,
                        "cancelled after payment, refund never issued", now)
            return None
        return self.rng.uniform(1 * DAY, 3 * DAY)

    def _ship(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float:
        self._shipment_event(sink, ctx, "picked", "picked", now)
        self._shipment_event(sink, ctx, "in_transit", "in_transit", now, shipped_at=now)
        for line in ctx.lines:
            self._move_stock(sink, line.sku_id, line.warehouse_id, now, on_hand=-line.quantity,
                             reserved=-line.quantity, reason="sale", order_id=ctx.order_id)
        ctx.shipped_at = now
        self._status(sink, ctx, "shipped", now)
        name, factor = self.world.couriers[ctx.courier_id]
        base = (6, 20) if ctx.division == "Dhaka" else (18, 48) if ctx.division == "Chattogram" else (24, 60)
        return self.rng.uniform(*base) * HOUR * factor * self.scenario().courier_factor(name)

    def _out_for_delivery(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float:
        self._shipment_event(sink, ctx, "out_for_delivery", "out_for_delivery", now)
        self._status(sink, ctx, "out_for_delivery", now, actor="courier")
        return self.rng.uniform(1 * HOUR, 6 * HOUR)

    def _attempt_delivery(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float | None:
        fail_rate = 0.02 if ctx.prepaid else 0.04
        if ctx.refuses or self.rng.random() < fail_rate:
            ctx.delivery_failures += 1
            self._shipment_event(sink, ctx, "failed_attempt", "delivery_failed", now)
            self._status(sink, ctx, "delivery_failed", now, actor="courier")
            return self.rng.uniform(12 * HOUR, 30 * HOUR)

        delivered_at = now
        if self._chaos("DQ-011") and ctx.shipped_at is not None:
            delivered_at = ctx.shipped_at - timedelta(hours=2)
            self._truth(sink, "DQ-011", f"shipment:{ctx.shipment_id}", ctx.order_id, None,
                        "delivered_at earlier than shipped_at", now)
        self._shipment_event(sink, ctx, "delivered", "delivered", now, delivered_at=delivered_at)
        self._status(sink, ctx, "delivered", now, actor="courier")
        if not ctx.prepaid:
            courier = self.world.couriers[ctx.courier_id][0]
            sink.update("payments", {"payment_id": ctx.payment_id},
                        {"status": "captured", "provider": courier, "captured_at": now}, now)
            ctx.paid = True

        ctx.late = ctx.promised_at is not None and now > ctx.promised_at
        return_rate = max(ref.CATEGORIES[line.top_category][2] for line in ctx.lines) + (0.08 if ctx.late else 0)
        roll = self.rng.random()
        if roll < return_rate:
            ctx.after_delivery = "return"
            return self.rng.uniform(1 * DAY, 7 * DAY)
        if roll < return_rate + 0.25:
            ctx.after_delivery = "review"
            return self.rng.uniform(1 * DAY, 10 * DAY)
        return None

    def _retry_or_rto(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float:
        give_up = ctx.delivery_failures >= 2 or (ctx.refuses and self.rng.random() < 0.7)
        if give_up:
            self._shipment_event(sink, ctx, "rto_initiated", "rto_initiated", now)
            self._status(sink, ctx, "rto", now, actor="courier")
            if not ctx.prepaid:
                sink.update("payments", {"payment_id": ctx.payment_id}, {"status": "cancelled"}, now)
            return self.rng.uniform(2 * DAY, 4 * DAY)
        self._shipment_event(sink, ctx, "out_for_delivery", "out_for_delivery", now)
        self._status(sink, ctx, "out_for_delivery", now, actor="courier")
        return self.rng.uniform(1 * HOUR, 6 * HOUR)

    def _receive_rto(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float | None:
        self._shipment_event(sink, ctx, "rto_received", "rto_received", now)
        for line in ctx.lines:
            self._move_stock(sink, line.sku_id, line.warehouse_id, now, on_hand=line.quantity,
                             reason="return", order_id=ctx.order_id)
        if ctx.prepaid and ctx.paid:
            self._refund(sink, ctx, ctx.total, None, now)
            self._status(sink, ctx, "refunded", now)
        return None

    def _after_delivery(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float | None:
        if ctx.after_delivery == "review":
            self._review(sink, ctx, self.rng.choice(ctx.lines), now)
            return None
        if ctx.after_delivery != "return":
            return None
        line = self.rng.choice(ctx.lines)
        reasons = ref.RETURN_REASONS.get(line.top_category, ref.DEFAULT_RETURN_REASONS)
        reason = "late_delivery" if ctx.late and self.rng.random() < 0.5 else \
            self.rng.choices(list(reasons), list(reasons.values()))[0]
        ctx.return_id = self.ids.next("returns")
        ctx.return_line = line
        sink.insert("returns", {
            "return_id": ctx.return_id, "order_id": ctx.order_id, "customer_id": ctx.customer_id,
            "reason_code": reason, "status": "requested", "requested_at": now, "received_at": None,
        }, now)
        self._status(sink, ctx, "return_requested", now, actor="customer")
        return self.rng.uniform(2 * DAY, 5 * DAY)

    def _receive_return(self, sink: Sink, ctx: OrderCtx, now: datetime) -> float:
        line = ctx.return_line or ctx.lines[0]
        condition = self.rng.choices(d.ITEM_CONDITIONS, (0.5, 0.35, 0.15))[0]
        sink.update("returns", {"return_id": ctx.return_id}, {"status": "received", "received_at": now}, now)
        sink.insert("return_items", {
            "return_item_id": self.ids.next("return_items"), "return_id": ctx.return_id,
            "order_item_id": line.order_item_id, "quantity": line.quantity, "item_condition": condition,
        }, now)
        if condition != "damaged":
            self._move_stock(sink, line.sku_id, line.warehouse_id, now, on_hand=line.quantity,
                             reason="return", order_id=ctx.order_id)
        self._status(sink, ctx, "returned", now, actor="ops")
        return self.rng.uniform(1 * DAY, 3 * DAY)

    def _refund_return(self, sink: Sink, ctx: OrderCtx, now: datetime) -> None:
        line = ctx.return_line or ctx.lines[0]
        # what the customer paid for the line: its price minus its share of the order's coupon
        goods = sum((x.line_total for x in ctx.lines), Decimal(0))
        coupon_share = ctx.coupon_discount * line.line_total / goods if goods else Decimal(0)
        amount = min(money(line.line_total - coupon_share), ctx.total)
        if self._chaos("DQ-010"):
            amount = money(ctx.total * Decimal("1.5"))
            self._truth(sink, "DQ-010", f"order:{ctx.order_id}", ctx.order_id, amount - ctx.total,
                        "refund larger than the captured payment", now)
        self._refund(sink, ctx, amount, ctx.return_id, now)
        sink.update("returns", {"return_id": ctx.return_id}, {"status": "refunded"}, now)
        self._status(sink, ctx, "refunded", now)
        if self.rng.random() < 0.4:
            self._review(sink, ctx, line, now, negative=True)
        return None

    def _refund_cancelled(self, sink: Sink, ctx: OrderCtx, now: datetime) -> None:
        if ctx.paid and not ctx.skip_refund:
            self._refund(sink, ctx, ctx.total, None, now)
            self._status(sink, ctx, "refunded", now)
        return None

    def _refund(self, sink: Sink, ctx: OrderCtx, amount: Decimal, return_id: int | None, now: datetime) -> None:
        gateway = ctx.payment_method if ctx.prepaid else "bkash"  # COD refunds are paid out by bKash
        txn = self._ledger(sink, gateway, ctx.order_number, "refund", amount, now, recorded=True)
        sink.insert("refunds", {
            "refund_id": self.ids.next("refunds"), "payment_id": ctx.payment_id, "return_id": return_id,
            "gateway_refund_id": txn, "amount": amount, "status": "completed", "refunded_at": now,
        }, now)
        status = "refunded" if amount >= ctx.total else "partially_refunded"
        sink.update("payments", {"payment_id": ctx.payment_id}, {"status": status}, now)

    def _review(self, sink: Sink, ctx: OrderCtx, line: Line, now: datetime, *, negative: bool = False) -> None:
        if negative:
            rating = self.rng.choice((1, 2))
        else:
            rating = self.rng.choices((5, 4, 3, 2, 1), (0.48, 0.27, 0.12, 0.06, 0.07))[0]
            if ctx.late:
                rating = max(1, rating - 1)
        sentiment = "positive" if rating >= 4 else "neutral" if rating == 3 else "negative"
        language = self.rng.choices(list(ref.REVIEW_LANGUAGE_WEIGHTS), list(ref.REVIEW_LANGUAGE_WEIGHTS.values()))[0]
        texts = ref.REVIEW_TEXT[sentiment][language]
        body = " ".join(self.rng.sample(texts, k=min(2, len(texts))))
        review_id = self.ids.next("reviews")
        sink.insert("reviews", {
            "review_id": review_id, "order_item_id": line.order_item_id, "customer_id": ctx.customer_id,
            "product_id": line.product_id, "rating": rating, "title": None, "body": body, "status": "published",
        }, now)
        # only customers who had signed up by now can vote
        candidates = (self.world.pick_customer(now, self.rng) for _ in range(3))
        voters = sorted({c.customer_id for c in candidates if c is not None} - {ctx.customer_id})
        for voter in voters[: self.rng.randint(0, 3)]:
            sink.insert("review_votes", {"review_id": review_id, "customer_id": voter,
                                         "is_helpful": self.rng.random() < 0.8}, now)

    # ---------------------------------------------------------------- slowly changing data (live)
    def restock_low(self, sink: Sink, now: datetime, limit: int = 20) -> int:
        low = [key for key, s in self.world.stock.items() if s.available < 15][:limit]
        for sku_id, wh in low:
            self.restock(sink, sku_id, wh, now)
        return len(low)

    def change_price(self, sink: Sink, now: datetime) -> None:
        sku = self.rng.choice(self.world.skus)
        new_price = money(sku.list_price * Decimal(str(self.rng.uniform(0.85, 1.12))))
        sink.update("product_variants", {"sku_id": sku.sku_id}, {"list_price": new_price}, now)
        sink.update("price_history", {"price_id": sku.price_id}, {"valid_to": now}, now)
        sku.price_id = self.ids.next("price_history")
        sink.insert("price_history", {"price_id": sku.price_id, "sku_id": sku.sku_id, "price": new_price,
                                      "valid_from": now, "valid_to": None}, now)
        sku.list_price = new_price

    def signup(self, sink: Sink, now: datetime) -> None:
        from storefront.people import new_customer

        row, addr_rows = new_customer(self.ids, self.rng, now)
        sink.insert("customers", row, now)
        for addr in addr_rows:
            sink.insert("addresses", addr, now)
        first = addr_rows[0]
        self.world.add_customer(
            Customer(row["customer_id"], now, row["phone_verified"], row["segment"]),
            Address(first["address_id"], row["customer_id"], first["division"], first["district"], True),
        )
        for extra in addr_rows[1:]:
            self.world.addresses[row["customer_id"]].append(
                Address(extra["address_id"], row["customer_id"], extra["division"], extra["district"], False))

    def update_customer(self, sink: Sink, now: datetime) -> None:
        """Profile changes feed the SCD2 customer dimension (segment upgrades, moving house)."""
        customer = self.world.pick_customer(now, self.rng)
        if customer is None:
            return
        if customer.orders >= 3 and customer.segment != "vip" and self.rng.random() < 0.6:
            customer.segment = "vip" if customer.segment == "regular" else "regular"
            sink.update("customers", {"customer_id": customer.customer_id}, {"segment": customer.segment}, now)
            return
        address = self.world.default_address(customer.customer_id)
        division = self.rng.choices(list(ref.DIVISION_WEIGHTS), list(ref.DIVISION_WEIGHTS.values()))[0]
        address.division, address.district = division, self.rng.choice(ref.DIVISIONS[division])
        sink.update("addresses", {"address_id": address.address_id},
                    {"division": address.division, "district": address.district,
                     "address_line": f"House {self.rng.randint(1, 300)}, Road {self.rng.randint(1, 40)}"}, now)
