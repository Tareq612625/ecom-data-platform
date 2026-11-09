"""Assets shared across DAGs: producers list them as outlets, consumers schedule on them.

See the asset graph in docs/04-airflow.md §3.
"""

from __future__ import annotations

from airflow.sdk import Asset

OLTP_SEEDED = Asset("oltp.ecom_oltp")
GOLD_CORE = Asset("gold.core")
GOLD_FINANCE = Asset("gold.finance_daily")
EXT_SETTLEMENTS = Asset("ext.gateway_settlements")
EXT_REMITTANCES = Asset("ext.courier_remittances")
DQ_RESULTS = Asset("dq.results")
ML_FORECAST = Asset("ml.forecast_daily")
ML_RTO_MODEL = Asset("ml.rto_model")
LAKE_GOLD = Asset("lake.gold_daily")
