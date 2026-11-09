"""Store database schema (`ecom_oltp`): the single source of truth for every table.

Generated from these definitions (`python -m storefront generate`):
  * storefront/sql/oltp_schema.sql                  SQL Server DDL, for review
  * clickhouse/initdb/02_bronze_cdc.sql, 03_silver.sql
  * kafka/connectors/sources/debezium-sqlserver-ecom.json
  * kafka/connectors/sinks/clickhouse-sink-cdc.json

Table `info` keys:
  capture  True for the 27 business tables that CDC streams to the warehouse
  hot      high-volume transactional table: 3 Kafka partitions, 7-day retention, monthly partitions
  signal   the Debezium signalling table (CDC-enabled, never sent to the warehouse)
"""

from __future__ import annotations

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
    Unicode,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.mssql import DATETIME2, TINYINT

from storefront import domain as d

NAMING = {
    "pk": "pk_%(table_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
}

dbo = MetaData(schema="dbo", naming_convention=NAMING)
ops = MetaData(schema="ops", naming_convention=NAMING)
sim = MetaData(schema="sim", naming_convention=NAMING)

CAPTURED = {"capture": True, "hot": False}
CAPTURED_HOT = {"capture": True, "hot": True}


def money() -> Numeric:
    return Numeric(14, 2)


def ts(name: str, *, nullable: bool = False) -> Column:
    return Column(name, DATETIME2(precision=3), nullable=nullable)


def audit() -> list[Column]:
    """created_at / updated_at on every table. The app sets both explicitly (simulated time)."""
    return [
        Column("created_at", DATETIME2(precision=3), nullable=False, server_default=text("SYSUTCDATETIME()")),
        Column("updated_at", DATETIME2(precision=3), nullable=False, server_default=text("SYSUTCDATETIME()")),
    ]


def one_of(column: str, values: tuple[str, ...], name: str | None = None) -> CheckConstraint:
    allowed = ", ".join(f"'{v}'" for v in values)
    return CheckConstraint(f"{column} IN ({allowed})", name=name or column)


# --------------------------------------------------------------------------- customers
customers = Table(
    "customers", dbo,
    Column("customer_id", BigInteger, primary_key=True, autoincrement=False),
    Column("full_name", Unicode(120), nullable=False),
    Column("email", String(160), nullable=False, unique=True),
    Column("phone", String(20), nullable=False, unique=True),
    Column("birth_year", SmallInteger),
    Column("segment", String(20), nullable=False),
    Column("phone_verified", Boolean, nullable=False),
    ts("signup_at"),
    *audit(),
    one_of("segment", d.SEGMENTS),
    info=CAPTURED,
)

addresses = Table(
    "addresses", dbo,
    Column("address_id", BigInteger, primary_key=True, autoincrement=False),
    Column("customer_id", BigInteger, ForeignKey("dbo.customers.customer_id"), nullable=False, index=True),
    Column("label", String(20), nullable=False),
    Column("division", String(30), nullable=False),
    Column("district", String(40), nullable=False),
    Column("area", Unicode(80)),
    Column("address_line", Unicode(200), nullable=False),
    Column("postal_code", String(10)),
    Column("is_default", Boolean, nullable=False),
    *audit(),
    one_of("label", d.ADDRESS_LABELS),
    info=CAPTURED,
)

# --------------------------------------------------------------------------- catalog
categories = Table(
    "categories", dbo,
    Column("category_id", BigInteger, primary_key=True, autoincrement=False),
    Column("parent_id", BigInteger, ForeignKey("dbo.categories.category_id")),
    Column("name", String(80), nullable=False),
    Column("level", TINYINT, nullable=False),
    *audit(),
    info=CAPTURED,
)

brands = Table(
    "brands", dbo,
    Column("brand_id", BigInteger, primary_key=True, autoincrement=False),
    Column("name", String(80), nullable=False, unique=True),
    Column("is_authorized", Boolean, nullable=False),
    *audit(),
    info=CAPTURED,
)

sellers = Table(
    "sellers", dbo,
    Column("seller_id", BigInteger, primary_key=True, autoincrement=False),
    Column("name", Unicode(120), nullable=False),
    Column("trade_licence", String(30), nullable=False, unique=True),
    Column("seller_type", String(20), nullable=False),
    Column("division", String(30), nullable=False),
    ts("joined_at"),
    Column("status", String(20), nullable=False),
    *audit(),
    one_of("seller_type", d.SELLER_TYPES),
    one_of("status", d.SELLER_STATUSES),
    info=CAPTURED,
)

products = Table(
    "products", dbo,
    Column("product_id", BigInteger, primary_key=True, autoincrement=False),
    Column("seller_id", BigInteger, ForeignKey("dbo.sellers.seller_id"), nullable=False, index=True),
    Column("brand_id", BigInteger, ForeignKey("dbo.brands.brand_id"), nullable=False),
    Column("category_id", BigInteger, ForeignKey("dbo.categories.category_id"), nullable=False),
    Column("title", Unicode(200), nullable=False),
    Column("status", String(20), nullable=False),
    *audit(),
    one_of("status", d.ACTIVE_STATUSES),
    info=CAPTURED,
)

product_variants = Table(
    "product_variants", dbo,
    Column("sku_id", BigInteger, primary_key=True, autoincrement=False),
    Column("product_id", BigInteger, ForeignKey("dbo.products.product_id"), nullable=False, index=True),
    Column("sku_code", String(40), nullable=False, unique=True),
    Column("size", String(10)),
    Column("color", String(20)),
    Column("list_price", money(), nullable=False),
    Column("cost_price", money(), nullable=False),
    Column("weight_g", Integer, nullable=False),
    *audit(),
    CheckConstraint("list_price >= 0", name="list_price"),
    CheckConstraint("cost_price >= 0", name="cost_price"),
    info=CAPTURED,
)

price_history = Table(
    "price_history", dbo,
    Column("price_id", BigInteger, primary_key=True, autoincrement=False),
    Column("sku_id", BigInteger, ForeignKey("dbo.product_variants.sku_id"), nullable=False, index=True),
    Column("price", money(), nullable=False),
    ts("valid_from"),
    ts("valid_to", nullable=True),
    *audit(),
    CheckConstraint("price >= 0", name="price"),
    info=CAPTURED,
)

# --------------------------------------------------------------------------- inventory
warehouses = Table(
    "warehouses", dbo,
    Column("warehouse_id", BigInteger, primary_key=True, autoincrement=False),
    Column("name", String(80), nullable=False),
    Column("division", String(30), nullable=False),
    *audit(),
    info=CAPTURED,
)

inventory = Table(
    "inventory", dbo,
    Column("sku_id", BigInteger, ForeignKey("dbo.product_variants.sku_id"),
           primary_key=True, autoincrement=False),
    Column("warehouse_id", BigInteger, ForeignKey("dbo.warehouses.warehouse_id"),
           primary_key=True, autoincrement=False),
    Column("on_hand", Integer, nullable=False),
    Column("reserved", Integer, nullable=False),
    *audit(),
    CheckConstraint("on_hand >= 0", name="on_hand"),
    CheckConstraint("reserved >= 0 AND reserved <= on_hand", name="reserved"),
    info=CAPTURED,
)

inventory_movements = Table(
    "inventory_movements", dbo,
    Column("movement_id", BigInteger, primary_key=True, autoincrement=False),
    Column("sku_id", BigInteger, ForeignKey("dbo.product_variants.sku_id"), nullable=False),
    Column("warehouse_id", BigInteger, ForeignKey("dbo.warehouses.warehouse_id"), nullable=False),
    Column("qty_delta", Integer, nullable=False),
    Column("reason", String(20), nullable=False),
    Column("ref_order_id", BigInteger),
    *audit(),
    one_of("reason", d.MOVEMENT_REASONS),
    Index(None, "sku_id", "warehouse_id"),
    info=CAPTURED_HOT,
)

# --------------------------------------------------------------------------- marketing
campaigns = Table(
    "campaigns", dbo,
    Column("campaign_id", BigInteger, primary_key=True, autoincrement=False),
    Column("name", String(80), nullable=False),
    Column("campaign_type", String(20), nullable=False),
    Column("discount_pct", Numeric(5, 2), nullable=False),
    ts("starts_at"),
    ts("ends_at"),
    *audit(),
    one_of("campaign_type", d.CAMPAIGN_TYPES),
    CheckConstraint("ends_at > starts_at", name="window"),
    info=CAPTURED,
)

coupons = Table(
    "coupons", dbo,
    Column("coupon_id", BigInteger, primary_key=True, autoincrement=False),
    Column("code", String(30), nullable=False, unique=True),
    Column("campaign_id", BigInteger, ForeignKey("dbo.campaigns.campaign_id")),
    Column("discount_type", String(10), nullable=False),
    Column("discount_value", money(), nullable=False),
    Column("min_order_value", money(), nullable=False),
    Column("max_uses", Integer, nullable=False),
    Column("used_count", Integer, nullable=False),
    ts("valid_from"),
    ts("valid_to"),
    *audit(),
    one_of("discount_type", d.DISCOUNT_TYPES),
    CheckConstraint("used_count <= max_uses", name="usage"),
    info=CAPTURED,
)

# --------------------------------------------------------------------------- orders
orders = Table(
    "orders", dbo,
    Column("order_id", BigInteger, primary_key=True, autoincrement=False),
    Column("order_number", String(20), nullable=False, unique=True),
    Column("idempotency_key", String(64), nullable=False, unique=True),
    Column("customer_id", BigInteger, ForeignKey("dbo.customers.customer_id"), nullable=False, index=True),
    Column("shipping_address_id", BigInteger, ForeignKey("dbo.addresses.address_id"), nullable=False),
    Column("campaign_id", BigInteger, ForeignKey("dbo.campaigns.campaign_id")),
    Column("channel", String(10), nullable=False),
    Column("status", String(20), nullable=False),
    Column("payment_method", String(10), nullable=False),
    Column("subtotal", money(), nullable=False),
    Column("discount_total", money(), nullable=False),
    Column("shipping_fee", money(), nullable=False),
    Column("total_amount", money(), nullable=False),
    ts("placed_at"),
    *audit(),
    one_of("channel", d.CHANNELS),
    one_of("status", d.ORDER_STATUSES),
    one_of("payment_method", d.PAYMENT_METHODS),
    CheckConstraint("total_amount = subtotal - discount_total + shipping_fee", name="total"),
    CheckConstraint("subtotal >= 0 AND discount_total >= 0 AND shipping_fee >= 0", name="amounts"),
    Index(None, "updated_at"),
    info=CAPTURED_HOT,
)

order_items = Table(
    "order_items", dbo,
    Column("order_item_id", BigInteger, primary_key=True, autoincrement=False),
    Column("order_id", BigInteger, ForeignKey("dbo.orders.order_id"), nullable=False, index=True),
    Column("sku_id", BigInteger, ForeignKey("dbo.product_variants.sku_id"), nullable=False),
    Column("seller_id", BigInteger, ForeignKey("dbo.sellers.seller_id"), nullable=False),
    Column("fulfilment_warehouse_id", BigInteger, ForeignKey("dbo.warehouses.warehouse_id"), nullable=False),
    Column("quantity", Integer, nullable=False),
    Column("unit_price", money(), nullable=False),
    Column("discount", money(), nullable=False),
    Column("line_total", money(), nullable=False),
    *audit(),
    CheckConstraint("quantity > 0", name="quantity"),
    CheckConstraint("line_total = quantity * unit_price - discount", name="line_total"),
    info=CAPTURED_HOT,
)

order_status_history = Table(
    "order_status_history", dbo,
    Column("history_id", BigInteger, primary_key=True, autoincrement=False),
    Column("order_id", BigInteger, ForeignKey("dbo.orders.order_id"), nullable=False, index=True),
    Column("from_status", String(20)),
    Column("to_status", String(20), nullable=False),
    Column("actor", String(20), nullable=False),
    ts("changed_at"),
    *audit(),
    one_of("to_status", d.ORDER_STATUSES),
    one_of("actor", d.STATUS_ACTORS),
    info=CAPTURED_HOT,
)

order_coupons = Table(
    "order_coupons", dbo,
    Column("order_id", BigInteger, ForeignKey("dbo.orders.order_id"), primary_key=True, autoincrement=False),
    Column("coupon_id", BigInteger, ForeignKey("dbo.coupons.coupon_id"), primary_key=True, autoincrement=False),
    Column("discount_amount", money(), nullable=False),
    *audit(),
    info=CAPTURED_HOT,
)

# --------------------------------------------------------------------------- payments
payments = Table(
    "payments", dbo,
    Column("payment_id", BigInteger, primary_key=True, autoincrement=False),
    Column("order_id", BigInteger, ForeignKey("dbo.orders.order_id"), nullable=False, index=True),
    Column("method", String(10), nullable=False),
    Column("provider", String(30), nullable=False),
    Column("gateway_txn_id", String(64)),
    Column("amount", money(), nullable=False),
    Column("status", String(20), nullable=False),
    ts("captured_at", nullable=True),
    *audit(),
    one_of("method", d.PAYMENT_METHODS),
    one_of("status", d.PAYMENT_STATUSES),
    CheckConstraint("amount >= 0", name="amount"),
    # unique when present: a repeated gateway callback can't create a second payment
    Index("uq_payments_gateway_txn_id", "gateway_txn_id", unique=True, mssql_where=text("gateway_txn_id IS NOT NULL")),
    info=CAPTURED_HOT,
)

payment_attempts = Table(
    "payment_attempts", dbo,
    Column("attempt_id", BigInteger, primary_key=True, autoincrement=False),
    Column("payment_id", BigInteger, ForeignKey("dbo.payments.payment_id"), nullable=False, index=True),
    Column("gateway", String(10), nullable=False),  # rail used; lets stream apps alert per gateway without a join
    Column("result", String(10), nullable=False),
    Column("error_code", String(30)),
    Column("gateway_latency_ms", Integer, nullable=False),
    ts("attempted_at"),
    *audit(),
    one_of("result", d.ATTEMPT_RESULTS),
    info=CAPTURED_HOT,
)

# --------------------------------------------------------------------------- shipping
couriers = Table(
    "couriers", dbo,
    Column("courier_id", BigInteger, primary_key=True, autoincrement=False),
    Column("name", String(40), nullable=False, unique=True),
    Column("service_level", String(20), nullable=False),
    *audit(),
    info=CAPTURED,
)

shipments = Table(
    "shipments", dbo,
    Column("shipment_id", BigInteger, primary_key=True, autoincrement=False),
    Column("order_id", BigInteger, ForeignKey("dbo.orders.order_id"), nullable=False, index=True),
    Column("courier_id", BigInteger, ForeignKey("dbo.couriers.courier_id"), nullable=False),
    Column("warehouse_id", BigInteger, ForeignKey("dbo.warehouses.warehouse_id"), nullable=False),
    Column("tracking_no", String(30), nullable=False, unique=True),
    Column("cod_amount", money(), nullable=False),
    Column("status", String(20), nullable=False),
    ts("promised_at"),
    ts("shipped_at", nullable=True),
    ts("delivered_at", nullable=True),
    *audit(),
    one_of("status", d.SHIPMENT_STATUSES),
    CheckConstraint("cod_amount >= 0", name="cod_amount"),
    info=CAPTURED_HOT,
)

shipment_events = Table(
    "shipment_events", dbo,
    Column("event_id", BigInteger, primary_key=True, autoincrement=False),
    Column("shipment_id", BigInteger, ForeignKey("dbo.shipments.shipment_id"), nullable=False, index=True),
    Column("event_type", String(20), nullable=False),
    Column("location", String(60), nullable=False),
    ts("event_at"),
    *audit(),
    one_of("event_type", d.SHIPMENT_EVENT_TYPES),
    info=CAPTURED_HOT,
)

# --------------------------------------------------------------------------- returns
returns = Table(
    "returns", dbo,
    Column("return_id", BigInteger, primary_key=True, autoincrement=False),
    Column("order_id", BigInteger, ForeignKey("dbo.orders.order_id"), nullable=False, index=True),
    Column("customer_id", BigInteger, ForeignKey("dbo.customers.customer_id"), nullable=False),
    Column("reason_code", String(20), nullable=False),
    Column("status", String(20), nullable=False),
    ts("requested_at"),
    ts("received_at", nullable=True),
    *audit(),
    one_of("reason_code", d.RETURN_REASONS),
    one_of("status", d.RETURN_STATUSES),
    info=CAPTURED_HOT,
)

return_items = Table(
    "return_items", dbo,
    Column("return_item_id", BigInteger, primary_key=True, autoincrement=False),
    Column("return_id", BigInteger, ForeignKey("dbo.returns.return_id"), nullable=False, index=True),
    Column("order_item_id", BigInteger, ForeignKey("dbo.order_items.order_item_id"), nullable=False),
    Column("quantity", Integer, nullable=False),
    Column("item_condition", String(20), nullable=False),
    *audit(),
    CheckConstraint("quantity > 0", name="quantity"),
    one_of("item_condition", d.ITEM_CONDITIONS),
    info=CAPTURED_HOT,
)

refunds = Table(
    "refunds", dbo,
    Column("refund_id", BigInteger, primary_key=True, autoincrement=False),
    Column("payment_id", BigInteger, ForeignKey("dbo.payments.payment_id"), nullable=False, index=True),
    Column("return_id", BigInteger, ForeignKey("dbo.returns.return_id")),
    Column("gateway_refund_id", String(64)),
    Column("amount", money(), nullable=False),
    Column("status", String(20), nullable=False),
    ts("refunded_at", nullable=True),
    *audit(),
    one_of("status", d.REFUND_STATUSES),
    CheckConstraint("amount > 0", name="amount"),
    Index("uq_refunds_gateway_refund_id", "gateway_refund_id", unique=True,
          mssql_where=text("gateway_refund_id IS NOT NULL")),
    info=CAPTURED_HOT,
)

# --------------------------------------------------------------------------- reviews
reviews = Table(
    "reviews", dbo,
    Column("review_id", BigInteger, primary_key=True, autoincrement=False),
    Column("order_item_id", BigInteger, ForeignKey("dbo.order_items.order_item_id"), nullable=False, unique=True),
    Column("customer_id", BigInteger, ForeignKey("dbo.customers.customer_id"), nullable=False),
    Column("product_id", BigInteger, ForeignKey("dbo.products.product_id"), nullable=False, index=True),
    Column("rating", TINYINT, nullable=False),
    Column("title", Unicode(120)),
    Column("body", Unicode(2000), nullable=False),
    Column("status", String(20), nullable=False),
    *audit(),
    CheckConstraint("rating BETWEEN 1 AND 5", name="rating"),
    one_of("status", d.REVIEW_STATUSES),
    info=CAPTURED_HOT,
)

review_votes = Table(
    "review_votes", dbo,
    Column("review_id", BigInteger, ForeignKey("dbo.reviews.review_id"), primary_key=True, autoincrement=False),
    Column("customer_id", BigInteger, ForeignKey("dbo.customers.customer_id"), primary_key=True, autoincrement=False),
    Column("is_helpful", Boolean, nullable=False),
    *audit(),
    info=CAPTURED,
)

# --------------------------------------------------------------------------- CDC control
debezium_signal = Table(
    "debezium_signal", dbo,
    Column("id", String(42), primary_key=True),
    Column("type", String(32), nullable=False),
    Column("data", String(2048)),
    info={"signal": True},
)

# --------------------------------------------------------------------------- ops (reverse ETL writes here)
order_risk_flags = Table(
    "order_risk_flags", ops,
    Column("order_id", BigInteger, primary_key=True, autoincrement=False),
    Column("risk_score", Numeric(5, 4), nullable=False),
    Column("model_version", String(40), nullable=False),
    Column("reason", Unicode(200)),
    Column("action_status", String(20), nullable=False, server_default=text("'open'")),
    ts("flagged_at"),
)

restock_recommendations = Table(
    "restock_recommendations", ops,
    Column("sku_id", BigInteger, primary_key=True, autoincrement=False),
    Column("warehouse_id", BigInteger, primary_key=True, autoincrement=False),
    Column("recommended_qty", Integer, nullable=False),
    Column("days_of_cover", Numeric(8, 2), nullable=False),
    Column("forecast_daily_units", Numeric(10, 2), nullable=False),
    ts("generated_at"),
)

dq_exceptions = Table(
    "dq_exceptions", ops,
    Column("exception_id", String(64), primary_key=True),
    Column("rule_id", String(10), nullable=False),
    Column("severity", String(4), nullable=False),
    Column("order_id", BigInteger),
    Column("status", String(20), nullable=False),
    Column("money_at_risk", money()),
    Column("detail", Unicode(1000)),
    ts("opened_at"),
    ts("updated_at"),
)

# --------------------------------------------------------------------------- sim (the outside world)
# Never captured by CDC: these hold what the payment gateways and the simulator know, so reports and
# acceptance tests can be checked against ground truth.
gateway_ledger = Table(
    "gateway_ledger", sim,
    Column("ledger_id", BigInteger, primary_key=True, autoincrement=False),
    Column("gateway", String(10), nullable=False),
    Column("gateway_txn_id", String(64), nullable=False, unique=True),
    Column("order_number", String(20), nullable=False),
    Column("kind", String(10), nullable=False),
    Column("amount", money(), nullable=False),
    Column("fee", money(), nullable=False),
    Column("recorded_in_store", Boolean, nullable=False),
    ts("occurred_at"),
)

ground_truth = Table(
    "ground_truth", sim,
    Column("gt_id", BigInteger, primary_key=True, autoincrement=False),
    Column("rule_id", String(10), nullable=False),
    Column("ref", String(64), nullable=False),
    Column("order_id", BigInteger),
    Column("amount", money()),
    Column("detail", Unicode(400), nullable=False),
    ts("injected_at"),
    UniqueConstraint("rule_id", "ref"),
)

ALL_METADATA = (dbo, ops, sim)
CAPTURED_TABLES: list[Table] = [t for t in dbo.sorted_tables if t.info.get("capture")]
TABLES: dict[str, Table] = {t.name: t for md in ALL_METADATA for t in md.sorted_tables}


def pk_columns(table: str | Table) -> list[str]:
    tbl = TABLES[table] if isinstance(table, str) else table
    return [c.name for c in tbl.primary_key.columns]
