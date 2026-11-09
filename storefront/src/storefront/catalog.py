"""Builds the store's reference data for a fresh seed and returns the matching World."""

from __future__ import annotations

import math
import random
from datetime import date, datetime, timedelta
from decimal import Decimal

from storefront import reference as ref
from storefront.engine import Address, Campaign, Coupon, Customer, Sku, Stock, World, money
from storefront.ids import Ids
from storefront.people import new_customer
from storefront.sinks import Sink

DHAKA_OFFSET = timedelta(hours=6)


def dhaka_midnight_utc(day: date) -> datetime:
    """00:00 in Dhaka (UTC+6) as a naive UTC datetime."""
    return datetime(day.year, day.month, day.day) - DHAKA_OFFSET


def campaign_calendar(first: date, last: date) -> list[tuple[str, str, datetime, datetime, Decimal, float]]:
    """(name, type, starts_at, ends_at, discount %, demand multiplier) for every campaign in range."""
    out = []
    month = date(first.year, first.month, 1)
    while month <= last:
        y, m = month.year, month.month
        out.append((f"{m}.{m} Mega Sale", "double_date", dhaka_midnight_utc(date(y, m, m)),
                    dhaka_midnight_utc(date(y, m, m) + timedelta(days=1)), Decimal("15.00"), 3.0))
        out.append((f"Payday Sale {y}-{m:02d}", "payday", dhaka_midnight_utc(date(y, m, 1)),
                    dhaka_midnight_utc(date(y, m, 3)), Decimal("5.00"), 1.3))
        for fm, fd, name, length, pct in ref.FESTIVALS_FIXED:
            if fm == m:
                start = date(y, fm, fd)
                out.append((f"{name} {y}", "festival", dhaka_midnight_utc(start),
                            dhaka_midnight_utc(start + timedelta(days=length)), Decimal(pct), 2.0))
        month = date(y + (m == 12), m % 12 + 1, 1)
    for year in range(first.year, last.year + 1):
        for eid, name in ref.FESTIVALS_LUNAR.get(year, ()):
            out.append((f"{name} {year}", "festival", dhaka_midnight_utc(eid - timedelta(days=5)),
                        dhaka_midnight_utc(eid), Decimal("15.00"), 2.5))
    return [c for c in out if c[3] >= dhaka_midnight_utc(first) and c[2] <= dhaka_midnight_utc(last)]


def build_catalog(sink: Sink, ids: Ids, rng: random.Random, *, now: datetime, history_start: datetime,
                  n_customers: int, n_sellers: int, n_products: int) -> World:
    opened = history_start - timedelta(days=400)  # when the store launched

    # categories (2 levels): top -> ids of its sub categories, in reference order
    subs_by_top: dict[str, list[int]] = {}
    for top, (subs, _, _, _) in ref.CATEGORIES.items():
        top_id = ids.next("categories")
        sink.insert("categories", {"category_id": top_id, "parent_id": None, "name": top, "level": 1}, opened)
        subs_by_top[top] = []
        for sub in subs:
            sub_id = ids.next("categories")
            sink.insert("categories", {"category_id": sub_id, "parent_id": top_id, "name": sub, "level": 2}, opened)
            subs_by_top[top].append(sub_id)

    brands: dict[int, str] = {}
    for name in ref.BRANDS:
        brand_id = ids.next("brands")
        sink.insert("brands", {"brand_id": brand_id, "name": name, "is_authorized": rng.random() < 0.6}, opened)
        brands[brand_id] = name

    seller_ids = []
    used_names: set[str] = set()
    for _ in range(n_sellers):
        seller_id = ids.next("sellers")
        name = f"{rng.choice(ref.SELLER_WORDS)} {rng.choice(ref.SELLER_SUFFIXES)}"
        if name in used_names:
            name = f"{name} {seller_id}"
        used_names.add(name)
        joined = opened + timedelta(days=rng.uniform(0, 300))
        division = rng.choices(list(ref.DIVISION_WEIGHTS), list(ref.DIVISION_WEIGHTS.values()))[0]
        sink.insert("sellers", {
            "seller_id": seller_id, "name": name, "trade_licence": f"TRAD/DNCC/{seller_id:06d}/2024",
            "seller_type": "mall" if rng.random() < 0.2 else "regular", "division": division,
            "joined_at": joined, "status": "active",
        }, joined)
        seller_ids.append(seller_id)

    warehouses: dict[int, tuple[str, str]] = {}
    for name, division in ref.WAREHOUSES:
        wh = ids.next("warehouses")
        sink.insert("warehouses", {"warehouse_id": wh, "name": name, "division": division}, opened)
        warehouses[wh] = (name, division)

    couriers: dict[int, tuple[str, float]] = {}
    for name, level, factor in ref.COURIERS:
        cid = ids.next("couriers")
        sink.insert("couriers", {"courier_id": cid, "name": name, "service_level": level}, opened)
        couriers[cid] = (name, factor)

    # products and SKUs, with a long-tail popularity
    skus: list[Sku] = []
    stock: dict[tuple[int, int], Stock] = {}
    tops = list(ref.CATEGORY_WEIGHTS)
    listed = history_start - timedelta(days=60)
    for _ in range(n_products):
        top = rng.choices(tops, list(ref.CATEGORY_WEIGHTS.values()))[0]
        subs, (lo, hi), _, has_sizes = ref.CATEGORIES[top]
        sub_index = rng.randrange(len(subs))
        category_id = subs_by_top[top][sub_index]
        product_id = ids.next("products")
        brand_id = rng.choice(list(brands))
        seller_id = rng.choice(seller_ids)
        title = f"{brands[brand_id]} {subs[sub_index]} {rng.choice('ABCDEFGHKMNPRSTVXZ')}{rng.randint(10, 999)}"
        sink.insert("products", {
            "product_id": product_id, "seller_id": seller_id, "brand_id": brand_id,
            "category_id": category_id, "title": title, "status": "active",
        }, listed)
        base_price = math.exp(rng.uniform(math.log(lo), math.log(hi)))
        if has_sizes:
            sizes = ref.SHOE_SIZES if subs[sub_index] == "Footwear" else ref.SIZES
            variants = [(s, rng.choice(ref.COLORS)) for s in sizes]
        else:
            variants = [(None, c) for c in rng.sample(ref.COLORS, k=rng.randint(1, 3))]
        popularity = 1.0 / (rng.random() ** 1.6 + 0.02)
        for size, color in variants:
            sku_id = ids.next("product_variants")
            price = money(max(lo, round(base_price / 10) * 10 - 1))
            sink.insert("product_variants", {
                "sku_id": sku_id, "product_id": product_id, "sku_code": f"SKU-{product_id:05d}-{sku_id:06d}",
                "size": size, "color": color, "list_price": price,
                "cost_price": money(price * Decimal(str(rng.uniform(0.6, 0.8)))),
                "weight_g": rng.randint(80, 4000),
            }, listed)
            price_id = ids.next("price_history")
            sink.insert("price_history", {"price_id": price_id, "sku_id": sku_id, "price": price,
                                          "valid_from": listed, "valid_to": None}, listed)
            skus.append(Sku(sku_id, product_id, seller_id, top, price, price_id, popularity))
            for wh, (_, division) in warehouses.items():
                qty = rng.randint(40, 200) if division == "Dhaka" else rng.randint(0, 80)
                sink.insert("inventory", {"sku_id": sku_id, "warehouse_id": wh, "on_hand": qty, "reserved": 0}, listed)
                stock[(sku_id, wh)] = Stock(qty, 0)
                if qty:
                    sink.insert("inventory_movements", {
                        "movement_id": ids.next("inventory_movements"), "sku_id": sku_id, "warehouse_id": wh,
                        "qty_delta": qty, "reason": "restock", "ref_order_id": None,
                    }, listed)

    # campaigns and coupons: from history start until 90 days ahead
    campaigns: list[Campaign] = []
    coupons: list[Coupon] = []
    calendar = campaign_calendar(history_start.date(), (now + timedelta(days=90)).date())
    for name, kind, starts, ends, pct, demand in calendar:
        cid = ids.next("campaigns")
        sink.insert("campaigns", {"campaign_id": cid, "name": name, "campaign_type": kind, "discount_pct": pct,
                                  "starts_at": starts, "ends_at": ends}, starts - timedelta(days=7))
        campaigns.append(Campaign(cid, name, starts, ends, pct, demand))
        coupon = Coupon(ids.next("coupons"), f"SAVE{cid:04d}", "pct", Decimal("10.00"), Decimal("1000.00"),
                        2000, 0, starts, ends)
        coupons.append(coupon)
        sink.insert("coupons", {
            "coupon_id": coupon.coupon_id, "code": coupon.code, "campaign_id": cid, "discount_type": "pct",
            "discount_value": coupon.value, "min_order_value": coupon.min_order, "max_uses": coupon.max_uses,
            "used_count": 0, "valid_from": starts, "valid_to": ends,
        }, starts - timedelta(days=7))
    welcome = Coupon(ids.next("coupons"), "WELCOME100", "fixed", Decimal("100.00"), Decimal("500.00"),
                     1_000_000, 0, opened, now + timedelta(days=365))
    coupons.append(welcome)
    sink.insert("coupons", {
        "coupon_id": welcome.coupon_id, "code": welcome.code, "campaign_id": None, "discount_type": "fixed",
        "discount_value": welcome.value, "min_order_value": welcome.min_order, "max_uses": welcome.max_uses,
        "used_count": 0, "valid_from": welcome.valid_from, "valid_to": welcome.valid_to,
    }, opened)

    # customers: most joined before the history window, some during it
    customers: list[Customer] = []
    addresses: dict[int, list[Address]] = {}
    window = (now - history_start).total_seconds()
    for _ in range(n_customers):
        if rng.random() < 0.85:
            signup = opened + timedelta(seconds=rng.uniform(0, (history_start - opened).total_seconds()))
        else:
            signup = history_start + timedelta(seconds=rng.uniform(0, window))
        row, addr_rows = new_customer(ids, rng, signup)
        sink.insert("customers", row, signup)
        for addr in addr_rows:
            sink.insert("addresses", addr, signup)
        customers.append(Customer(row["customer_id"], signup, row["phone_verified"], row["segment"]))
        addresses[row["customer_id"]] = [
            Address(a["address_id"], a["customer_id"], a["division"], a["district"], a["is_default"]) for a in addr_rows
        ]

    return World(customers, addresses, skus, stock, warehouses, couriers, campaigns, coupons)
