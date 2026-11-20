# 06 · Analytics and ML

## 1. Use cases

| # | Business question | Method | Speed | Output | Owner |
|---|---|---|---|---|---|
| U1 | How are we doing **right now**? | live marts over silver | seconds | Executive Live dashboard | management |
| U2 | Which products are **suddenly in demand**? | stream window vs baseline | 1–5 min | trending list, restock alert | category team |
| U3 | What will we **sell** in the next 30 days? | global LightGBM forecast | daily | forecast by category × division and top SKUs | planning |
| U4 | Where will we **run out of stock**? | stock ÷ forecast = days of cover | hourly | restock list in `ops` (reverse ETL) | supply chain |
| U5 | Which **COD orders will be refused**? | classifier scored per order | seconds | "call to confirm" list in `ops` | operations |
| U6 | Is a **payment method failing**? | 5-min failure rate vs baseline | 1 min | Telegram alert | operations, finance |
| U7 | Which couriers **miss delivery promises**? | promised vs actual, by division | minutes | courier scorecards, stuck-parcel list | logistics |
| U8 | Which products/sellers **cause returns**? | return rate by reason | daily | returns mart, seller warnings | category team |
| U9 | What do **reviews** say? | sentiment + aspects, weekly summaries | seconds / daily | review insights, negative-spike alerts | category team |
| U10 | Who are our **best and at-risk customers**? | RFM, lifetime value, churn risk | daily | segments for campaigns | marketing |

## 2. Trending products (U2)

- Window: hopping 15 min, step 1 min, per SKU, from `events.web.v1` and `order_items`.
- Demand score: `views + 3 × add_to_cart + 10 × orders`.
- Baseline: exponentially weighted mean for the same hour of the week over 4 weeks.
- Trending when `score > 3 × baseline` **and** `score > 50` (volume floor stops noise on tiny SKUs).
- If a trending SKU also has days-of-cover < 2 (`stock-guard`), raise a P1 restock alert.

## 3. Sales forecasting (U3, U4)

| Item | Choice |
|---|---|
| Grain | daily; category × division (planning) and top 500 SKUs × warehouse (replenishment) |
| Horizon | 30 days |
| Model | one global LightGBM model via Nixtla MLForecast (learns across all series) |
| Features | lags 7/14/28, rolling means, day of week, BD weekend (Fri–Sat), price and discount, campaign flags (11.11, Eid sales), holidays incl. Eid dates (lunar, from `bd_holidays.yml`), month-end salary effect |
| Validation | rolling-origin backtest over the last 8 weeks |
| Metrics | WAPE and bias; must beat a seasonal-naive baseline ("same day last week") |
| Promotion | challenger replaces champion only if WAPE improves ≥ 3 % without worse bias; else HITL decision |
| Outputs | `ml.forecast_daily`, `gold.forecast_accuracy`, `gold.stockout_risk` → `ops.restock_recommendations` |

## 4. COD refusal risk (U5)

| Item | Choice |
|---|---|
| Label | COD order ended as `rto` or `delivery_failed` twice |
| Features at order time | customer's past RTO rate and order count, first-order flag, order value, items count, division/district, hour, device, address age, coupon use, phone verified |
| Model | LightGBM classifier, no class weighting (balanced weights pushed every score to ~0.5; unweighted, the mean score matches the real refusal rate) |
| Serving | `rto-scorer` stream app scores every new COD order in < 1 s; reloads when `ml.model_updates.v1` announces a promoted version |
| Action | top-risk orders (threshold set from ops call capacity) go to `ops.order_risk_flags` for a confirmation call |
| Success measure | RTO rate of called vs not-called risky orders (holdout group); precision in the top 5 % |
| Training-serving consistency | one shared module `ecom_ml.features` used by both training and the scorer |
| Simulated truth | `storefront.engine._refusal_risk`: first order, value > 5,000 BDT, phone not verified, outside Dhaka, night order, account < 3 days old, coupon, and a fixed ~7 % of *serial refusers* (+0.40, from the customer id). The model sees all of it except the serial trait, which it can only learn from `past_rto_rate` |
| Measured (offline, `simulate_history` + the same training code, test = last 20 %) | 150 days: AUC 0.613 → **0.645**, precision in the top 5 % 0.19 → **0.23** after the serial-refuser habit was added; 60 days: AUC 0.60 → 0.64, precision 0.12 → 0.25. A first order from a serial refuser looks like any first order, which caps the AUC |

## 5. Review analysis (U9)

| Step | Where | How |
|---|---|---|
| Language | `review-enricher` | detect Bangla script, English, or Banglish (Latin-script Bangla) |
| Sentiment | `review-enricher` | small multilingual transformer on CPU; rating is a fallback signal |
| Aspects | `review-enricher` | keyword + classifier tags: delivery, quality, authenticity, size, packaging, price, seller behaviour |
| Fake signals | warehouse rule DQ-015 | review without delivered purchase; bursts from new accounts |
| Weekly summary | `review_insights_nightly` | optional LLM summarises top complaints per product; off by default because it sends review text to an outside API |
| Alert | `review-enricher` | share of 1–2★ for a product in 24 h > 3 × its normal, with ≥ 10 reviews |

## 6. Customers (U10)

- RFM: recency, frequency and monetary scores (1–5 each) per customer per day.
- Lifetime value: expected 12-month gross margin (BG/NBD + Gamma-Gamma), refreshed weekly.
- Churn risk: no order in 2 × the customer's usual gap → at-risk segment for campaigns.

## 7. MLOps

```mermaid
flowchart LR
  LAKE[("lake gold daily")] --> TRAIN["train in container<br/>@task.docker"]
  TRAIN --> MLF["MLflow tracking<br/>params, metrics, artefacts"]
  MLF --> CMP{"challenger better<br/>than champion?"}
  CMP -- "clearly yes" --> REG["MLflow registry<br/>alias champion"]
  CMP -- "unclear" --> HITL["Airflow HITL<br/>approve or reject"]
  HITL -- "approve" --> REG
  REG --> ANN["ml.model_updates.v1"]
  ANN --> APP["rto-scorer reloads"]
  APP --> MON["monitor: score drift,<br/>live precision"]
  MON -. "drift alert" .-> TRAIN
```

| Practice | How |
|---|---|
| Experiment tracking | every run logs data snapshot date, params, metrics, model, feature list, scaler |
| Registry | MLflow aliases `champion` / `challenger`; the scorer loads `champion` |
| Reproducibility | training reads a dated lake snapshot; code version from Airflow DAG versioning |
| Monitoring | prediction-distribution drift (PSI), live precision once labels arrive, forecast WAPE weekly |
| Isolation | ML libraries live in training images, not in the Airflow image |

## 8. Dashboards (Superset)

| Dashboard | Refresh | Main views |
|---|---|---|
| Executive Live | 10 s | GMV today vs same day last week, orders/min, AOV, conversion, revenue by division, payment mix |
| Operations | 30 s | orders stuck by status age, courier SLA, failed deliveries, COD call list, payment-method health |
| Product & Demand | 1 min | trending SKUs, stock-out risk, top sellers, returns by reason |
| Finance & Reconciliation | daily | settled vs captured, open exceptions, money at risk, COD remittance ageing, refunds |
| Data Quality | 5 min | rule pass rate, open exceptions, completeness, freshness per table |
| Forecast | daily | forecast vs actual, WAPE by category, next 30 days by division |
| Customers & Reviews | daily | RFM segments, churn risk, sentiment trend, top complaint aspects |

All dashboards query ClickHouse; the daily Parquet lake (`lake_export_daily`) is for tools outside the platform.
Seller-facing views use Superset row-level security (each seller sees only their rows).
