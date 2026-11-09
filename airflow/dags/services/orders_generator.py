"""Generate a richer, RELATIONAL e-commerce dataset and load it straight into SQL Server.

Data is built in memory (pandas) and inserted directly into `ecom_airflow` — no
parquet intermediate. Tables (with primary & foreign keys):

  categories      (category_id PK)                  category_name
  customers       (customer_id PK)                  name, email, city, segment, signup_date
  items           (item_id PK)                       -> categories(category_id)
  addresses       (address_id PK)                    -> customers(customer_id)
  orders          (order_id PK)                       -> customers, -> addresses (shipping)
  order_items     (order_item_id PK)                  -> orders, -> items
  order_payments  (payment_id PK)                     -> orders
  deliveries      (delivery_id PK)                    -> orders

Relationships:
  items.category_id            -> categories.category_id
  addresses.customer_id        -> customers.customer_id
  orders.customer_id           -> customers.customer_id
  orders.shipping_address_id   -> addresses.address_id
  order_items.order_id         -> orders.order_id
  order_items.item_id          -> items.item_id
  order_payments.order_id      -> orders.order_id
  deliveries.order_id          -> orders.order_id
"""

from __future__ import annotations


class OrdersDataGenerator:
    # parents first (tidy load), children first (safe drop / re-run)
    LOAD_ORDER = [
        "categories", "customers", "items", "addresses",
        "orders", "order_items", "order_payments", "deliveries",
    ]
    DROP_ORDER = list(reversed(LOAD_ORDER))

    PKS = {
        "categories": "category_id",
        "customers": "customer_id",
        "items": "item_id",
        "addresses": "address_id",
        "orders": "order_id",
        "order_items": "order_item_id",
        "order_payments": "payment_id",
        "deliveries": "delivery_id",
    }
    # (table, column, ref_table, ref_column)
    FKS = [
        ("items", "category_id", "categories", "category_id"),
        ("addresses", "customer_id", "customers", "customer_id"),
        ("orders", "customer_id", "customers", "customer_id"),
        ("orders", "shipping_address_id", "addresses", "address_id"),
        ("order_items", "order_id", "orders", "order_id"),
        ("order_items", "item_id", "items", "item_id"),
        ("order_payments", "order_id", "orders", "order_id"),
        ("deliveries", "order_id", "orders", "order_id"),
    ]

    # ------------------------------------------------------------------ #
    # 0. create schema (idempotent — only creates missing tables)
    # ------------------------------------------------------------------ #
    @staticmethod
    def create_schema() -> dict:
        import os

        from services import sqlserver

        schema_path = os.path.join(
            os.path.dirname(os.path.dirname(__file__)), "sql", "schema.sql"
        )

        db_name = sqlserver.ensure_database()
        engine = sqlserver.get_engine()
        try:
            with engine.begin() as conn:
                before = sqlserver.existing_tables(conn, OrdersDataGenerator.LOAD_ORDER)
                with open(schema_path, "r", encoding="utf-8") as fh:
                    sqlserver.execute_script(conn, fh.read())  # CREATEs guarded by IF NOT EXISTS
                after = sqlserver.existing_tables(conn, OrdersDataGenerator.LOAD_ORDER)
        finally:
            engine.dispose()

        created = sorted(after - before)
        already = sorted(before)
        for table in OrdersDataGenerator.LOAD_ORDER:
            print(f"{table:<14} {'created' if table in created else 'already exists — skipped'}")

        return {"database": db_name, "created": created, "already_existed": already}

    # ------------------------------------------------------------------ #
    # 1. build the dataset in memory (returns {table_name: DataFrame})
    # ------------------------------------------------------------------ #
    @staticmethod
    def _build_frames(n_orders: int) -> dict:
        import numpy as np
        import pandas as pd

        rng = np.random.default_rng(7)
        base_date = pd.Timestamp("2026-06-18")

        # Bangladesh only — the 8 divisional cities.
        city_country = {
            "Dhaka": "BD", "Chattogram": "BD", "Khulna": "BD", "Sylhet": "BD",
            "Rajshahi": "BD", "Barishal": "BD", "Rangpur": "BD", "Mymensingh": "BD",
        }
        cities = list(city_country.keys())

        # --- categories ---
        cat_names = [
            "Electronics", "Clothing", "Home & Kitchen", "Books",
            "Toys", "Beauty", "Sports", "Grocery",
        ]
        categories = pd.DataFrame(
            {"category_id": np.arange(1, len(cat_names) + 1), "category_name": cat_names}
        )

        # --- items ---
        n_items = 500
        brands = ["Acme", "Globex", "Umbrella", "Soylent", "Initech", "Hooli", "Stark", "Wayne"]
        items = pd.DataFrame(
            {
                "item_id": np.arange(1, n_items + 1),
                "item_name": [f"item_{i}" for i in range(1, n_items + 1)],
                "category_id": rng.integers(1, len(cat_names) + 1, size=n_items),
                "brand": rng.choice(brands, size=n_items),
                "unit_price": rng.uniform(5, 500, size=n_items).round(2),
            }
        )

        # --- customers ---
        n_customers = 2000
        segments = ["new", "regular", "vip"]
        customers = pd.DataFrame(
            {
                "customer_id": np.arange(1, n_customers + 1),
                "customer_name": [f"customer_{i}" for i in range(1, n_customers + 1)],
                "email": [f"customer{i}@example.com" for i in range(1, n_customers + 1)],
                "city": rng.choice(cities, size=n_customers),
                "segment": rng.choice(segments, size=n_customers, p=[0.5, 0.4, 0.1]),
                "signup_date": base_date
                - pd.to_timedelta(rng.integers(30, 1000, size=n_customers), unit="D"),
            }
        )

        # --- addresses (1..2 per customer) ---
        addr_per_customer = rng.integers(1, 3, size=n_customers)
        cust_rep = np.repeat(customers["customer_id"].to_numpy(), addr_per_customer)
        n_addr = cust_rep.size
        addr_city = rng.choice(cities, size=n_addr)
        addresses = pd.DataFrame(
            {
                "address_id": np.arange(1, n_addr + 1),
                "customer_id": cust_rep,
                "label": rng.choice(["home", "work", "other"], size=n_addr, p=[0.6, 0.3, 0.1]),
                "address_line": [
                    f"House {h}, Road {r}"
                    for h, r in zip(
                        rng.integers(1, 300, size=n_addr), rng.integers(1, 30, size=n_addr)
                    )
                ],
                "city": addr_city,
                "postal_code": rng.integers(1000, 9999, size=n_addr).astype(str),
                "country": np.array([city_country[c] for c in addr_city]),
            }
        )

        # --- orders (each references a shipping address of its own customer) ---
        order_status = rng.choice(
            ["completed", "cancelled", "returned"], size=n_orders, p=[0.85, 0.10, 0.05]
        )
        order_customer = rng.integers(1, n_customers + 1, size=n_orders)
        addr_by_customer = addresses.groupby("customer_id")["address_id"].apply(list).to_dict()
        shipping_address_id = np.array(
            [int(rng.choice(addr_by_customer[c])) for c in order_customer]
        )
        orders = pd.DataFrame(
            {
                "order_id": np.arange(1, n_orders + 1),
                "customer_id": order_customer,
                "shipping_address_id": shipping_address_id,
                "order_date": base_date
                - pd.to_timedelta(rng.integers(0, 365, size=n_orders), unit="D"),
                "order_status": order_status,
            }
        )

        # --- order_items (1..5 lines per order) ---
        lines_per_order = rng.integers(1, 6, size=n_orders)
        order_id_rep = np.repeat(orders["order_id"].to_numpy(), lines_per_order)
        n_lines = order_id_rep.size
        chosen_item = rng.integers(1, n_items + 1, size=n_lines)
        qty = rng.integers(1, 6, size=n_lines)
        price_by_item = items.set_index("item_id")["unit_price"]
        line_unit_price = price_by_item.loc[chosen_item].to_numpy()
        order_items = pd.DataFrame(
            {
                "order_item_id": np.arange(1, n_lines + 1),
                "order_id": order_id_rep,
                "item_id": chosen_item,
                "quantity": qty,
                "unit_price": line_unit_price,
                "line_amount": (qty * line_unit_price).round(2),
            }
        )

        # order totals back onto orders
        totals = order_items.groupby("order_id")["line_amount"].sum().round(2)
        orders["total_amount"] = orders["order_id"].map(totals).fillna(0.0)

        # --- payments (one per order) ---
        pay_methods = ["card", "bkash", "nagad", "paypal", "cod"]
        status_arr = orders["order_status"].to_numpy()
        payment_status = np.where(
            status_arr == "cancelled", "failed",
            np.where(status_arr == "returned", "refunded", "paid"),
        )
        order_payments = pd.DataFrame(
            {
                "payment_id": np.arange(1, n_orders + 1),
                "order_id": orders["order_id"].to_numpy(),
                "payment_method": rng.choice(
                    pay_methods, size=n_orders, p=[0.35, 0.25, 0.15, 0.10, 0.15]
                ),
                "amount": orders["total_amount"].to_numpy(),
                "payment_status": payment_status,
                "paid_at": orders["order_date"].to_numpy(),
            }
        )

        # --- deliveries (one per order) ---
        couriers = ["Pathao", "Sundarban", "RedX", "DHL", "FedEx"]
        delivery_status = np.where(
            status_arr == "cancelled", "cancelled",
            np.where(status_arr == "returned", "returned", "delivered"),
        )
        shipped = orders["order_date"] + pd.to_timedelta(
            rng.integers(1, 4, size=n_orders), unit="D"
        )
        delivered = shipped + pd.to_timedelta(rng.integers(1, 7, size=n_orders), unit="D")
        deliveries = pd.DataFrame(
            {
                "delivery_id": np.arange(1, n_orders + 1),
                "order_id": orders["order_id"].to_numpy(),
                "courier": rng.choice(couriers, size=n_orders),
                "delivery_status": delivery_status,
                "shipped_date": shipped,
                "delivered_date": delivered,
            }
        )
        deliveries.loc[deliveries["delivery_status"] != "delivered", "delivered_date"] = pd.NaT

        return {
            "categories": categories,
            "customers": customers,
            "items": items,
            "addresses": addresses,
            "orders": orders,
            "order_items": order_items,
            "order_payments": order_payments,
            "deliveries": deliveries,
        }

    # ------------------------------------------------------------------ #
    # 2. generate + load directly into SQL Server (one transaction)
    # ------------------------------------------------------------------ #
    @staticmethod
    def generate_and_load(n_orders: int = 50000) -> dict:
        import os

        from services import sqlserver

        frames = OrdersDataGenerator._build_frames(n_orders)

        schema_path = os.path.join(
            os.path.dirname(os.path.dirname(__file__)), "sql", "schema.sql"
        )

        db_name = sqlserver.ensure_database()
        engine = sqlserver.get_engine()
        counts = {}
        try:
            # ONE transaction: drop + create + all inserts. If any table fails
            # (e.g. the 4th), the whole block rolls back and the DB is left
            # exactly as it was before this run.
            with engine.begin() as conn:
                # drop children first so existing FKs don't block re-runs
                sqlserver.drop_tables(conn, OrdersDataGenerator.DROP_ORDER)

                # create tables from the explicit DDL (types + PK/FK inline)
                with open(schema_path, "r", encoding="utf-8") as fh:
                    sqlserver.execute_script(conn, fh.read())
                print(f"created schema from {schema_path}")

                # insert rows straight from memory, parents first so FKs hold.
                # to_sql gets the transactional `conn`, so inserts join this tx.
                for name in OrdersDataGenerator.LOAD_ORDER:
                    frame = frames[name]
                    frame.to_sql(name, conn, if_exists="append", index=False, chunksize=1000)
                    counts[name] = int(len(frame))
                    print(f"loaded {len(frame):>7,} rows -> {db_name}.dbo.{name}")
            print("transaction committed — all tables loaded")
            # full source reload invalidates downstream incremental cursors
            sqlserver.reset_watermarks(engine)
            print("reset downstream ETL watermarks (full source refresh)")
        finally:
            engine.dispose()

        return {
            "database": db_name,
            "row_counts": counts,
            "primary_keys": len(OrdersDataGenerator.PKS),
            "foreign_keys": len(OrdersDataGenerator.FKS),
        }
