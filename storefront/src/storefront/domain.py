"""Business vocabulary shared by the schema, the engine and the tests.

Changing a tuple here changes the CHECK constraints in SQL Server, so keep it in step with
docs/02-data-model.md.
"""

from __future__ import annotations

SEGMENTS = ("new", "regular", "vip")
CHANNELS = ("web", "app")
ADDRESS_LABELS = ("home", "work", "other")
SELLER_TYPES = ("mall", "regular")
ACTIVE_STATUSES = ("active", "inactive")
SELLER_STATUSES = ("active", "suspended")
CAMPAIGN_TYPES = ("double_date", "festival", "payday")
DISCOUNT_TYPES = ("pct", "fixed")

PAYMENT_METHODS = ("bkash", "nagad", "rocket", "card", "cod")
PREPAID_METHODS = ("bkash", "nagad", "rocket", "card")

ORDER_STATUSES = (
    "placed",
    "payment_pending",
    "paid",
    "confirmed",
    "packed",
    "shipped",
    "out_for_delivery",
    "delivered",
    "delivery_failed",
    "rto",
    "return_requested",
    "returned",
    "refunded",
    "cancelled",
)

# The order state machine (docs/02-data-model.md §5). `None` is "no previous status".
ALLOWED_TRANSITIONS: dict[str | None, frozenset[str]] = {
    None: frozenset({"placed"}),
    "placed": frozenset({"payment_pending", "confirmed", "cancelled"}),
    "payment_pending": frozenset({"paid", "cancelled"}),
    "paid": frozenset({"confirmed", "cancelled"}),
    "confirmed": frozenset({"packed", "cancelled"}),
    "packed": frozenset({"shipped"}),
    "shipped": frozenset({"out_for_delivery"}),
    "out_for_delivery": frozenset({"delivered", "delivery_failed"}),
    "delivery_failed": frozenset({"out_for_delivery", "rto"}),
    "delivered": frozenset({"return_requested"}),
    "return_requested": frozenset({"returned"}),
    "returned": frozenset({"refunded"}),
    "cancelled": frozenset({"refunded"}),
    "rto": frozenset({"refunded"}),
    "refunded": frozenset(),
}

PAYMENT_STATUSES = (
    "pending",
    "authorized",
    "captured",
    "failed",
    "refunded",
    "partially_refunded",
    "cancelled",
)
ATTEMPT_RESULTS = ("success", "declined", "timeout", "error")
REFUND_STATUSES = ("pending", "completed", "failed")

SHIPMENT_STATUSES = (
    "created",
    "picked",
    "in_transit",
    "out_for_delivery",
    "delivered",
    "delivery_failed",
    "rto_initiated",
    "rto_received",
)
SHIPMENT_EVENT_TYPES = (
    "picked",
    "in_transit",
    "out_for_delivery",
    "delivered",
    "failed_attempt",
    "rto_initiated",
    "rto_received",
)

RETURN_REASONS = ("damaged", "wrong_item", "size_issue", "fake_product", "changed_mind", "late_delivery")
RETURN_STATUSES = ("requested", "approved", "received", "refunded", "rejected")
ITEM_CONDITIONS = ("unopened", "used", "damaged")
REVIEW_STATUSES = ("published", "hidden")
MOVEMENT_REASONS = ("restock", "sale", "return", "adjustment")
STATUS_ACTORS = ("customer", "system", "ops", "courier", "gateway")

# Data-quality rules the simulator can inject on purpose (docs/05-data-quality.md).
CHAOS_RULES = ("DQ-001", "DQ-002", "DQ-003", "DQ-004", "DQ-005", "DQ-006", "DQ-008", "DQ-010", "DQ-011")
