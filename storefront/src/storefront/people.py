"""Synthetic customers. Emails use example.com and phones use the 010 prefix, which no
Bangladeshi operator issues, so no generated contact detail can belong to a real person."""

from __future__ import annotations

import random
from datetime import datetime

from storefront import reference as ref
from storefront.ids import Ids


def new_customer(ids: Ids, rng: random.Random, signup_at: datetime) -> tuple[dict, list[dict]]:
    customer_id = ids.next("customers")
    customer = {
        "customer_id": customer_id,
        "full_name": f"{rng.choice(ref.FIRST_NAMES)} {rng.choice(ref.LAST_NAMES)}",
        "email": f"customer{customer_id}@example.com",
        "phone": f"010{customer_id:08d}",
        "birth_year": rng.randint(1965, 2006),
        "segment": rng.choices(("new", "regular", "vip"), (0.5, 0.4, 0.1))[0],
        "phone_verified": rng.random() < 0.8,
        "signup_at": signup_at,
    }
    addresses = []
    for i in range(rng.choices((1, 2), (0.7, 0.3))[0]):
        division = rng.choices(list(ref.DIVISION_WEIGHTS), list(ref.DIVISION_WEIGHTS.values()))[0]
        area = rng.choice(ref.AREAS)
        addresses.append({
            "address_id": ids.next("addresses"),
            "customer_id": customer_id,
            "label": ("home", "work", "other")[min(i, 2)],
            "division": division,
            "district": rng.choice(ref.DIVISIONS[division]),
            "area": area,
            "address_line": f"House {rng.randint(1, 300)}, Road {rng.randint(1, 40)}, {area}",
            "postal_code": str(rng.randint(1000, 9499)),
            "is_default": i == 0,
        })
    return customer, addresses
