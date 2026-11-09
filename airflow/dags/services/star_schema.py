"""Build a reporting STAR SCHEMA from the relational ecom_airflow data — INCREMENTALLY.

Designed for a source table that keeps growing (millions of rows):

  * Optimized   - the join + filter run inside SQL Server (no `SELECT *` into pandas);
                  only the columns/rows needed come back, processed in order_id batches
                  so memory stays bounded.
  * Incremental - a watermark (last processed order_id, in dbo.etl_watermark) means each
                  run only reads orders with order_id > watermark.
  * No dupes    - each order_id is processed exactly once; fact files are named by their
                  order_id range, so a re-processed window overwrites, never appends twice.
  * Rollback    - the watermark is the COMMIT marker. It is advanced only AFTER every fact
                  batch is safely written. If the run fails midway the watermark stays put,
                  so the next run re-processes the same window (after deleting any leftover
                  partial files whose range is beyond the watermark) — fully idempotent.

Output (parquet under data/star_schema/):
  dim_date / dim_customer / dim_item   full-refreshed each run (small, idempotent)
  fact_sales/fact_<from>_<to>.parquet  incremental fact partitions (grain = order line)
"""

from __future__ import annotations

DATA_DIR = "/opt/airflow/data"


class StarSchemaBuilder:
    OUT_DIR = f"{DATA_DIR}/star_schema"
    FACT_DIR = f"{OUT_DIR}/fact_sales"
    PIPELINE = "ecom_star_schema"
    BATCH = 200_000  # order_id window per batch — bounds memory for millions of rows

    SOURCE_TABLES = [
        "orders", "order_items", "customers", "items",
        "categories", "order_payments", "deliveries",
    ]

    # ------------------------------------------------------------------ #
    @staticmethod
    def build() -> dict:
        import os

        import pandas as pd

        from services import sqlserver

        os.makedirs(StarSchemaBuilder.FACT_DIR, exist_ok=True)
        engine = sqlserver.get_engine()
        try:
            with engine.connect() as conn:
                present = sqlserver.existing_tables(conn, StarSchemaBuilder.SOURCE_TABLES)
            missing = sorted(set(StarSchemaBuilder.SOURCE_TABLES) - present)
            if missing:
                raise RuntimeError(
                    f"Source tables missing in ecom_airflow: {missing}. "
                    "Run the generate_ecom_orders DAG first."
                )

            # A) dimensions — full refresh (small tables, inherently idempotent)
            dim_counts = StarSchemaBuilder._build_dimensions(engine)

            # B) fact — incremental by order_id watermark
            last_id = sqlserver.get_watermark(engine, StarSchemaBuilder.PIPELINE)
            max_id = int(
                pd.read_sql("SELECT COALESCE(MAX(order_id), 0) AS m FROM orders", engine)["m"].iloc[0]
            )

            # source fully reloaded/shrunk -> rebuild fact from scratch
            if max_id < last_id:
                print(f"source reset (max {max_id} < watermark {last_id}); rebuilding fact")
                StarSchemaBuilder._reset_fact()
                last_id = 0

            if max_id <= last_id:
                print(f"no new orders (watermark={last_id}); fact unchanged")
                return {
                    "out_dir": StarSchemaBuilder.OUT_DIR,
                    "dim_row_counts": dim_counts,
                    "new_fact_rows": 0,
                    "watermark": last_id,
                }

            # clean up any partial files from a previously failed run (range beyond watermark)
            StarSchemaBuilder._remove_leftovers(last_id)

            # process the new window (last_id, max_id] in order_id batches
            new_rows = 0
            for start in range(last_id, max_id, StarSchemaBuilder.BATCH):
                end = min(start + StarSchemaBuilder.BATCH, max_id)
                df = StarSchemaBuilder._extract_fact(engine, start, end)
                tmp = f"{StarSchemaBuilder.FACT_DIR}/.tmp_{start + 1:09d}_{end:09d}.parquet"
                final = f"{StarSchemaBuilder.FACT_DIR}/fact_{start + 1:09d}_{end:09d}.parquet"
                df.to_parquet(tmp, index=False)
                os.replace(tmp, final)  # atomic publish on the same filesystem
                new_rows += len(df)
                print(f"fact orders {start + 1:,}-{end:,}: {len(df):,} rows -> {final}")

            # COMMIT — advance the watermark only after every batch is written
            sqlserver.set_watermark(engine, StarSchemaBuilder.PIPELINE, max_id)
            print(f"watermark advanced -> {max_id}")
        finally:
            engine.dispose()

        return {
            "out_dir": StarSchemaBuilder.OUT_DIR,
            "dim_row_counts": dim_counts,
            "new_fact_rows": new_rows,
            "watermark": max_id,
        }

    # ------------------------------------------------------------------ #
    @staticmethod
    def _build_dimensions(engine) -> dict:
        import os

        import pandas as pd

        # dim_customer — signup_date as ISO string (clean VARCHAR for Trino)
        dim_customer = pd.read_sql(
            "SELECT customer_id AS customer_key, customer_name, city, segment, signup_date "
            "FROM customers",
            engine,
        )
        dim_customer["signup_date"] = (
            pd.to_datetime(dim_customer["signup_date"]).dt.strftime("%Y-%m-%d")
        )

        # dim_item — unit_price as float (DECIMAL -> DOUBLE)
        dim_item = pd.read_sql(
            "SELECT i.item_id AS item_key, i.item_name, c.category_name, i.brand, i.unit_price "
            "FROM items i LEFT JOIN categories c ON i.category_id = c.category_id",
            engine,
        )
        dim_item["unit_price"] = dim_item["unit_price"].astype(float)

        # dim_date — all BIGINT/VARCHAR (no timestamp, keeps Trino types simple)
        dd = pd.read_sql("SELECT DISTINCT CAST(order_date AS date) AS d FROM orders", engine)
        dd["d"] = pd.to_datetime(dd["d"])
        dd = dd.sort_values("d").reset_index(drop=True)
        dim_date = pd.DataFrame(
            {
                "date_key": dd["d"].dt.strftime("%Y%m%d").astype("int64"),
                "date_iso": dd["d"].dt.strftime("%Y-%m-%d"),
                "year": dd["d"].dt.year.astype("int64"),
                "quarter": dd["d"].dt.quarter.astype("int64"),
                "month": dd["d"].dt.month.astype("int64"),
                "month_name": dd["d"].dt.month_name(),
                "day": dd["d"].dt.day.astype("int64"),
                "weekday": dd["d"].dt.day_name(),
            }
        )

        # one directory per table (Trino hive: 1 table = 1 directory)
        out = StarSchemaBuilder.OUT_DIR
        frames = {"dim_customer": dim_customer, "dim_item": dim_item, "dim_date": dim_date}
        counts = {}
        for name, frame in frames.items():
            d = f"{out}/{name}"
            os.makedirs(d, exist_ok=True)
            frame.to_parquet(f"{d}/{name}.parquet", index=False)
            counts[name] = int(len(frame))
            print(f"{name:<14} {len(frame):>8,} rows (full refresh) -> {d}")
        return counts

    # ------------------------------------------------------------------ #
    @staticmethod
    def _extract_fact(engine, start: int, end: int):
        """One SQL query — join + filter pushed down to SQL Server, only needed cols out."""
        import pandas as pd
        from sqlalchemy import text

        q = text(
            "SELECT oi.order_item_id, oi.order_id, "
            "       CAST(CONVERT(varchar(8), o.order_date, 112) AS BIGINT) AS date_key, "
            "       o.customer_id AS customer_key, oi.item_id AS item_key, "
            "       o.order_status, p.payment_method, p.payment_status, d.delivery_status, "
            "       oi.quantity, oi.unit_price, oi.line_amount "
            "FROM order_items oi "
            "JOIN orders o            ON oi.order_id = o.order_id "
            "LEFT JOIN order_payments p ON p.order_id = o.order_id "
            "LEFT JOIN deliveries d     ON d.order_id = o.order_id "
            "WHERE o.order_id > :start AND o.order_id <= :end"
        )
        df = pd.read_sql(q, engine, params={"start": int(start), "end": int(end)})
        # clean types so the parquet maps cleanly to Trino (BIGINT / DOUBLE)
        df["quantity"] = df["quantity"].astype("int64")
        df["unit_price"] = df["unit_price"].astype(float)
        df["line_amount"] = df["line_amount"].astype(float)
        return df

    # ------------------------------------------------------------------ #
    @staticmethod
    def _remove_leftovers(last_id: int) -> None:
        """Delete fact files whose range extends beyond the watermark (failed prior run)."""
        import glob
        import os

        for f in glob.glob(f"{StarSchemaBuilder.FACT_DIR}/fact_*.parquet"):
            try:
                end = int(os.path.basename(f).split("_")[2].split(".")[0])
            except (IndexError, ValueError):
                continue
            if end > last_id:
                os.remove(f)
                print(f"removed leftover {f} (end {end} > watermark {last_id})")
        for f in glob.glob(f"{StarSchemaBuilder.FACT_DIR}/.tmp_*.parquet"):
            os.remove(f)

    # ------------------------------------------------------------------ #
    @staticmethod
    def _reset_fact() -> None:
        import glob
        import os

        for f in glob.glob(f"{StarSchemaBuilder.FACT_DIR}/*.parquet"):
            os.remove(f)
        for f in glob.glob(f"{StarSchemaBuilder.FACT_DIR}/.tmp_*.parquet"):
            os.remove(f)
