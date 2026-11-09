"""Business logic for the `ecommerce_ml` DAG, kept out of the DAG definition.

The DAG file only wires these steps together as Airflow tasks; all the real work
lives here. Heavy imports (numpy/pandas/torch/sklearn) are done *inside* the
methods on purpose, so importing this module stays cheap when the scheduler
parses the DAG.

Layers:
  data/raw/orders.parquet      raw layer (parquet)
  SQL Server `ecom_airflow`    analytical layer (dim_*/fact_*/agg_* tables)
  data/models/return_clf.pt    trained model weights
  data/models/metrics.json     evaluation metrics
"""

from __future__ import annotations

DATA_DIR = "/opt/airflow/data"


class EcommercePipeline:
    """Generate -> warehouse (SQL Server) -> train. Each step is a static method."""

    RAW_PATH = f"{DATA_DIR}/raw/orders.parquet"
    MODEL_DIR = f"{DATA_DIR}/models"

    # ------------------------------------------------------------------ #
    # 1. generate -> raw parquet
    # ------------------------------------------------------------------ #
    @staticmethod
    def generate_data(n_orders: int = 5000) -> str:
        """Create a dummy e-commerce orders dataset and save it as raw parquet."""
        import os

        import numpy as np
        import pandas as pd

        print("=" * 64)
        print(f"STEP 1/3  GENERATE DATA  |  {n_orders:,} dummy orders")
        print("=" * 64)
        rng = np.random.default_rng(42)

        categories = np.array(["Electronics", "Clothing", "Home", "Books", "Toys"])
        cat_base_price = {"Electronics": 300, "Clothing": 40, "Home": 80, "Books": 15, "Toys": 25}
        # per-category effect on return probability (Clothing returned most, Books least)
        cat_risk = {"Electronics": 0.6, "Clothing": 0.9, "Home": 0.2, "Books": -0.3, "Toys": 0.1}
        payments = np.array(["card", "paypal", "cod"])
        countries = np.array(["BD", "IN", "US", "UK", "DE"])

        n_customers = max(50, n_orders // 10)
        n_products = 200

        # --- product catalog ---
        product_category = rng.choice(categories, size=n_products)
        product_price = np.array(
            [cat_base_price[c] * rng.uniform(0.6, 1.6) for c in product_category]
        ).round(2)
        print(f"  [1] product catalog : {n_products} products in {len(categories)} categories")

        # --- orders ---
        prod_idx = rng.integers(0, n_products, size=n_orders)
        category = product_category[prod_idx]
        unit_price = product_price[prod_idx]
        quantity = rng.integers(1, 6, size=n_orders)
        discount_pct = rng.choice(
            [0.0, 0.05, 0.1, 0.2, 0.3, 0.5],
            size=n_orders,
            p=[0.40, 0.20, 0.15, 0.15, 0.07, 0.03],
        )
        order_amount = (quantity * unit_price * (1 - discount_pct)).round(2)
        payment = rng.choice(payments, size=n_orders, p=[0.60, 0.25, 0.15])
        country = rng.choice(countries, size=n_orders)
        customer_id = rng.integers(1, n_customers + 1, size=n_orders)
        print(f"  [2] order rows      : {n_orders:,} (qty, price, discount, payment, country)")

        # --- learnable return signal (logistic) ---
        risk = np.array([cat_risk[c] for c in category])
        logit = (
            -2.2
            + 3.0 * discount_pct
            + 0.25 * quantity
            + 0.8 * (payment == "cod")
            + risk
            + rng.normal(0, 0.4, size=n_orders)
        )
        prob = 1 / (1 + np.exp(-logit))
        is_returned = (rng.uniform(size=n_orders) < prob).astype(int)
        print("  [3] return label    : logistic signal (discount + qty + COD + category risk)")

        # order dates spread over a year (fixed reference for reproducibility)
        base = pd.Timestamp("2025-06-18")
        order_date = base + pd.to_timedelta(rng.integers(0, 365, size=n_orders), unit="D")

        df = pd.DataFrame(
            {
                "order_id": np.arange(1, n_orders + 1),
                "order_date": order_date,
                "customer_id": customer_id,
                "country": country,
                "product_id": prod_idx + 1,
                "category": category,
                "quantity": quantity,
                "unit_price": unit_price,
                "discount_pct": discount_pct,
                "order_amount": order_amount,
                "payment_method": payment,
                "is_returned": is_returned,
            }
        )

        os.makedirs(os.path.dirname(EcommercePipeline.RAW_PATH), exist_ok=True)
        df.to_parquet(EcommercePipeline.RAW_PATH, index=False)
        print(f"  [4] saved raw parquet -> {EcommercePipeline.RAW_PATH}")
        print(f"      rows={len(df):,}  return rate={df['is_returned'].mean():.1%}")
        return EcommercePipeline.RAW_PATH

    # ------------------------------------------------------------------ #
    # 2. warehouse -> SQL Server (ecom_airflow)
    # ------------------------------------------------------------------ #
    @staticmethod
    def build_warehouse(raw_path: str) -> dict:
        """Transform raw parquet into a small star schema in SQL Server."""
        import pandas as pd

        from services import sqlserver

        print("=" * 64)
        print("STEP 2/3  BUILD WAREHOUSE  |  raw parquet -> star schema (SQL Server)")
        print("=" * 64)
        df = pd.read_parquet(raw_path)
        print(f"  [1] read raw parquet : {len(df):,} rows from {raw_path}")
        print("  [2] building star schema (pandas transforms) ...")

        dim_product = (
            df[["product_id", "category", "unit_price"]]
            .drop_duplicates("product_id")
            .reset_index(drop=True)
        )

        dim_customer = (
            df.groupby("customer_id")
            .agg(
                country=("country", "first"),
                lifetime_orders=("order_id", "count"),
                lifetime_value=("order_amount", "sum"),
            )
            .reset_index()
        )
        dim_customer["lifetime_value"] = dim_customer["lifetime_value"].round(2)

        fact_orders = df[
            [
                "order_id", "order_date", "customer_id", "product_id",
                "quantity", "discount_pct", "order_amount", "payment_method", "is_returned",
            ]
        ].copy()

        agg = df.copy()
        agg["month"] = agg["order_date"].dt.to_period("M").dt.to_timestamp()
        agg_category_monthly = (
            agg.groupby(["category", "month"])
            .agg(
                orders=("order_id", "count"),
                revenue=("order_amount", "sum"),
                return_rate=("is_returned", "mean"),
            )
            .reset_index()
        )
        agg_category_monthly["revenue"] = agg_category_monthly["revenue"].round(2)
        agg_category_monthly["return_rate"] = agg_category_monthly["return_rate"].round(4)

        print("      dim_product, dim_customer, fact_orders, agg_category_monthly ready")

        db_name = sqlserver.ensure_database()
        print(f"  [3] database ready   : {db_name}")
        engine = sqlserver.get_engine()
        tables = {
            "dim_product": dim_product,
            "dim_customer": dim_customer,
            "fact_orders": fact_orders,
            "agg_category_monthly": agg_category_monthly,
        }
        try:
            print("  [4] loading tables into SQL Server ...")
            for name, frame in tables.items():
                frame.to_sql(name, engine, if_exists="replace", index=False, chunksize=1000)
                print(f"      wrote {len(frame):>6,} rows -> {db_name}.dbo.{name}")
        finally:
            engine.dispose()

        return {"database": db_name, "row_counts": {k: int(len(v)) for k, v in tables.items()}}

    # ------------------------------------------------------------------ #
    # 3. train -> PyTorch classifier
    # ------------------------------------------------------------------ #
    @staticmethod
    def train_model(_build_info: dict | None = None) -> dict:
        """Read features from SQL Server and train a small PyTorch net."""
        import json
        import os

        import pandas as pd
        import torch
        from sklearn.metrics import accuracy_score, roc_auc_score
        from sklearn.model_selection import train_test_split
        from sklearn.preprocessing import StandardScaler
        from torch import nn

        from services import sqlserver

        print("=" * 64)
        print("STEP 3/3  TRAIN MODEL  |  SQL Server features -> PyTorch classifier")
        print("=" * 64)
        engine = sqlserver.get_engine()
        try:
            df = pd.read_sql_query(
                """
                SELECT f.quantity, f.discount_pct, f.order_amount,
                       p.category, f.payment_method, f.is_returned
                FROM fact_orders f
                JOIN dim_product p ON f.product_id = p.product_id
                """,
                engine,
            )
        finally:
            engine.dispose()

        print(f"  [1] loaded {len(df):,} rows from fact_orders JOIN dim_product")

        # features: 3 numeric + one-hot(category, payment_method)
        y = df["is_returned"].astype("float32").to_numpy()
        num = df[["quantity", "discount_pct", "order_amount"]].astype("float32")
        cat = pd.get_dummies(df[["category", "payment_method"]], dtype="float32")
        X = pd.concat([num, cat], axis=1).to_numpy().astype("float32")
        print(f"  [2] features: 3 numeric + one-hot -> {X.shape[1]} columns; target=is_returned")

        X_tr, X_te, y_tr, y_te = train_test_split(
            X, y, test_size=0.2, random_state=42, stratify=y
        )
        print(f"  [3] split: train={len(y_tr):,}  test={len(y_te):,} (80/20, stratified)")
        scaler = StandardScaler().fit(X_tr)
        X_tr = scaler.transform(X_tr).astype("float32")
        X_te = scaler.transform(X_te).astype("float32")
        print("  [4] scaled features (StandardScaler, fit on train only)")

        torch.manual_seed(42)
        Xtr = torch.from_numpy(X_tr)
        ytr = torch.from_numpy(y_tr).unsqueeze(1)
        Xte = torch.from_numpy(X_te)

        model = nn.Sequential(
            nn.Linear(X.shape[1], 16),
            nn.ReLU(),
            nn.Linear(16, 8),
            nn.ReLU(),
            nn.Linear(8, 1),
        )
        # returns are the minority class -> weight the positive class
        pos = float(y_tr.sum())
        pos_weight = torch.tensor([(len(y_tr) - pos) / max(pos, 1.0)])
        loss_fn = nn.BCEWithLogitsLoss(pos_weight=pos_weight)
        opt = torch.optim.Adam(model.parameters(), lr=0.01)
        print(f"  [5] model: MLP {X.shape[1]}->16->8->1 | pos_weight={pos_weight.item():.2f} (imbalance)")
        print("  [6] training 40 epochs (Adam, lr=0.01) ...")

        for epoch in range(40):
            model.train()
            opt.zero_grad()
            loss = loss_fn(model(Xtr), ytr)
            loss.backward()
            opt.step()
            if (epoch + 1) % 10 == 0:
                print(f"epoch {epoch + 1:>3}  loss {loss.item():.4f}")

        print("  [7] evaluating on the test set ...")
        model.eval()
        with torch.no_grad():
            prob_te = torch.sigmoid(model(Xte)).numpy().ravel()
        auc = float(roc_auc_score(y_te, prob_te))
        acc = float(accuracy_score(y_te, (prob_te > 0.5).astype(int)))
        print(f"      test AUC={auc:.4f}  accuracy={acc:.4f}")

        model_dir = EcommercePipeline.MODEL_DIR
        os.makedirs(model_dir, exist_ok=True)
        torch.save(model.state_dict(), f"{model_dir}/return_clf.pt")
        metrics = {
            "test_auc": round(auc, 4),
            "test_accuracy": round(acc, 4),
            "n_features": int(X.shape[1]),
            "n_train": int(len(y_tr)),
            "n_test": int(len(y_te)),
        }
        with open(f"{model_dir}/metrics.json", "w") as fh:
            json.dump(metrics, fh, indent=2)
        print(f"  [8] saved model   -> {model_dir}/return_clf.pt")
        print(f"      saved metrics -> {model_dir}/metrics.json")
        print(f"      metrics: {metrics}")
        print("=" * 64)
        return metrics
