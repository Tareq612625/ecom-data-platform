"""Rebuilds the engine's world and in-flight orders from the database (live start / restart)."""

from __future__ import annotations

import random
from collections import defaultdict
from decimal import Decimal

from sqlalchemy import text
from sqlalchemy.engine import Connection

from storefront import reference as ref
from storefront.engine import Address, Campaign, Coupon, Customer, Line, OrderCtx, Sku, Stock, World

# Orders that still have a next step. `delivered` is excluded: post-delivery choices are not
# persisted, so a restart simply ends those lifecycles.
OPEN_STATUSES = ("payment_pending", "paid", "confirmed", "packed", "shipped", "out_for_delivery",
                 "delivery_failed", "rto", "return_requested", "returned", "cancelled")


def load_world(conn: Connection) -> World:
    q = lambda sql: conn.execute(text(sql)).all()  # noqa: E731

    order_counts = dict(q("SELECT customer_id, COUNT(*) FROM dbo.orders GROUP BY customer_id"))
    customers = [Customer(cid, signup, bool(verified), segment, order_counts.get(cid, 0))
                 for cid, signup, verified, segment in
                 q("SELECT customer_id, signup_at, phone_verified, segment FROM dbo.customers")]
    addresses: dict[int, list[Address]] = defaultdict(list)
    for aid, cid, division, district, default in q(
            "SELECT address_id, customer_id, division, district, is_default FROM dbo.addresses"):
        addresses[cid].append(Address(aid, cid, division, district, bool(default)))

    sales = dict(q("SELECT sku_id, COUNT(*) FROM dbo.order_items GROUP BY sku_id"))
    skus = [Sku(sku, product, seller, top, Decimal(price), price_id or 0, 1.0 + sales.get(sku, 0))
            for sku, product, seller, top, price, price_id in q("""
                SELECT v.sku_id, v.product_id, p.seller_id, tc.name, v.list_price, ph.price_id
                FROM dbo.product_variants v
                JOIN dbo.products p ON p.product_id = v.product_id
                JOIN dbo.categories c ON c.category_id = p.category_id
                JOIN dbo.categories tc ON tc.category_id = COALESCE(c.parent_id, c.category_id)
                LEFT JOIN dbo.price_history ph ON ph.sku_id = v.sku_id AND ph.valid_to IS NULL
                WHERE p.status = 'active'""")]
    stock = {(sku, wh): Stock(on_hand, reserved)
             for sku, wh, on_hand, reserved in q("SELECT sku_id, warehouse_id, on_hand, reserved FROM dbo.inventory")}
    warehouses = {wh: (name, division) for wh, name, division in
                  q("SELECT warehouse_id, name, division FROM dbo.warehouses")}
    factors = {name: factor for name, _, factor in ref.COURIERS}
    couriers = {cid: (name, factors.get(name, 1.0)) for cid, name in q("SELECT courier_id, name FROM dbo.couriers")}
    campaigns = [Campaign(cid, name, starts, ends, Decimal(pct), 3.0 if kind == "double_date" else 1.5)
                 for cid, name, kind, pct, starts, ends in
                 q("SELECT campaign_id, name, campaign_type, discount_pct, starts_at, ends_at FROM dbo.campaigns")]
    coupons = [Coupon(cid, code, kind, Decimal(value), Decimal(min_value), max_uses, used, start, end)
               for cid, code, kind, value, min_value, max_uses, used, start, end in q("""
                   SELECT coupon_id, code, discount_type, discount_value, min_order_value, max_uses, used_count,
                          valid_from, valid_to FROM dbo.coupons""")]
    return World(customers, dict(addresses), skus, stock, warehouses, couriers, campaigns, coupons)


def load_open_orders(conn: Connection, rng: random.Random) -> list[OrderCtx]:
    q = lambda sql: conn.execute(text(sql)).all()  # noqa: E731
    statuses = ", ".join(f"'{s}'" for s in OPEN_STATUSES)
    rows = q(f"""
        SELECT o.order_id, o.order_number, o.customer_id, a.division, o.payment_method, o.status, o.total_amount,
               o.discount_total
        FROM dbo.orders o JOIN dbo.addresses a ON a.address_id = o.shipping_address_id
        WHERE o.status IN ({statuses})""")
    if not rows:
        return []

    first_payment = {oid: (pid, status) for oid, pid, status in q("""
        SELECT p.order_id, p.payment_id, p.status FROM dbo.payments p
        WHERE p.payment_id = (SELECT MIN(payment_id) FROM dbo.payments x WHERE x.order_id = p.order_id)""")}
    attempts = dict(q("SELECT payment_id, COUNT(*) FROM dbo.payment_attempts GROUP BY payment_id"))
    refunded = {pid for (pid,) in q("SELECT DISTINCT payment_id FROM dbo.refunds")}
    no_refund = {int(r.split(":")[1]) for (r,) in q("SELECT ref FROM sim.ground_truth WHERE rule_id = 'DQ-006'")}
    lines: dict[int, list[Line]] = defaultdict(list)
    for oid, item, sku, product, seller, wh, qty, total, top in q("""
            SELECT i.order_id, i.order_item_id, i.sku_id, v.product_id, i.seller_id, i.fulfilment_warehouse_id,
                   i.quantity, i.line_total, tc.name
            FROM dbo.order_items i
            JOIN dbo.product_variants v ON v.sku_id = i.sku_id
            JOIN dbo.products p ON p.product_id = v.product_id
            JOIN dbo.categories c ON c.category_id = p.category_id
            JOIN dbo.categories tc ON tc.category_id = COALESCE(c.parent_id, c.category_id)"""):
        lines[oid].append(Line(item, sku, product, seller, wh, qty, Decimal(total), top))
    shipments = {row[0]: tuple(row[1:]) for row in q(
        "SELECT order_id, shipment_id, courier_id, warehouse_id, promised_at, shipped_at, status FROM dbo.shipments")}
    failures = dict(q("SELECT shipment_id, COUNT(*) FROM dbo.shipment_events "
                      "WHERE event_type = 'failed_attempt' GROUP BY shipment_id"))
    returns = {oid: rid for oid, rid in q("SELECT order_id, MAX(return_id) FROM dbo.returns GROUP BY order_id")}
    returned_line = dict(q("SELECT r.return_id, MIN(ri.order_item_id) FROM dbo.return_items ri "
                           "JOIN dbo.returns r ON r.return_id = ri.return_id GROUP BY r.return_id"))

    out: list[OrderCtx] = []
    for oid, number, cid, division, method, status, total, coupon_discount in rows:
        payment_id, payment_status = first_payment.get(oid, (None, None))
        if payment_id is None or oid not in lines:
            continue
        paid = payment_status in ("captured", "refunded", "partially_refunded")
        if status == "cancelled" and (not paid or payment_id in refunded or oid in no_refund):
            continue  # nothing left to do (or a deliberately unrefunded DQ-006 case)
        ctx = OrderCtx(oid, number, cid, division, method, status, Decimal(total), lines[oid], payment_id,
                       paid=paid, attempts=attempts.get(payment_id, 0),
                       coupon_discount=Decimal(coupon_discount or 0))
        if oid in shipments:
            sid, courier, wh, promised, shipped, ship_status = shipments[oid]
            if status == "rto" and ship_status == "rto_received":
                continue
            ctx.shipment_id, ctx.courier_id, ctx.warehouse_id = sid, courier, wh
            ctx.promised_at, ctx.shipped_at = promised, shipped
            ctx.delivery_failures = failures.get(sid, 0)
            ctx.refuses = method == "cod" and ctx.delivery_failures > 0 and rng.random() < 0.5
        if oid in returns:
            ctx.return_id = returns[oid]
            item = returned_line.get(ctx.return_id)
            ctx.return_line = next((ln for ln in ctx.lines if ln.order_item_id == item), ctx.lines[0])
        out.append(ctx)
    return out
