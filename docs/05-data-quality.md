# 05 · Data quality, integrity and reconciliation

## 1. The problems we must catch

At marketplace scale, small error rates become real money. At 50,000 orders a day, a 0.1 % error
rate is 50 bad orders every day. The issues that matter most:

| What goes wrong | Real cause | Who loses |
|---|---|---|
| **Duplicate transaction**: customer charged twice, or the same order created twice | double click, client retry, gateway sends the callback twice | customer (trust, chargebacks) |
| **Missing transaction**: gateway took the money but our database has no payment | callback lost, timeout, crash between gateway and DB | customer (paid, no order) and us (unexplained money) |
| **Delivered / completed but never paid** | process bug, payment stuck in pending, status set by mistake | us (goods given away) |
| **COD delivered, cash never reached us** | courier delay or fraud | us |
| **Cancelled but not refunded** | refund job failed | customer |
| **Refunded more than was paid** | double refund | us |
| **Totals don't add up** | coupon or rounding bug | us or customer |
| **Rows lost on the way to the warehouse** | connector down, capture job stopped | everyone reading dashboards |
| **Stock below zero / oversold** | race during campaigns | customer (cancelled order), us |

## 2. Five layers of defence

No single check catches everything, so every issue is caught as early as possible, and later layers
catch what slipped through.

```mermaid
flowchart LR
  L1["1 Prevent at source<br/>PK, FK, CHECK,<br/>unique idempotency keys"]
  L2["2 Validate in stream<br/>integrity-monitor,<br/>seconds"]
  L3["3 Test in warehouse<br/>dbt tests and SQL rules,<br/>minutes"]
  L4["4 Reconcile across systems<br/>store, Kafka, warehouse,<br/>gateways, couriers"]
  L5["5 Act and learn<br/>exceptions, approvals,<br/>quarantine, scorecard"]
  L1 --> L2 --> L3 --> L4 --> L5
  L5 -. "new rule or fix" .-> L1
```

| Layer | Catches | Can't catch |
|---|---|---|
| 1 Source constraints | duplicates with the same key, orphans, negative amounts, invalid statuses | anything across rows or systems |
| 2 Stream checks | illegal status changes, delivered-without-payment, double captures, in seconds | data that never reached Kafka |
| 3 Warehouse rules | totals, ratios, cross-table logic, history | money held by outside systems |
| 4 Reconciliation | lost rows, missing transactions, unsettled or unremitted money | (final layer) |
| 5 Act | turns findings into owned, tracked, approved fixes | — |

## 3. Rule catalog

Severity: **P1** = money or customer harm, act within minutes. **P2** = wrong numbers, fix within a
day. **P3** = hygiene, tracked on the scorecard.

| ID | Issue | Detected in | Rule (short) | Sev | Action |
|---|---|---|---|---|---|
| DQ-001 | Duplicate order submit | source + warehouse | unique `idempotency_key`; plus same customer, same **subtotal** (cart value before discounts), 2 orders within 2 min | P2 | flag, ops review |
| DQ-002 | **Duplicate payment capture** | stream + warehouse | more than one `captured` payment per order, or one `gateway_txn_id` seen twice | P1 | alert, **HITL refund** |
| DQ-003 | **Missing transaction** (gateway has it, we don't) | reconciliation | settlement line with no matching payment | P1 | exception; HITL: attach to order or refund |
| DQ-004 | **Delivered but never paid** (prepaid) | stream + warehouse | order was ever `delivered` (status history, so later return/refund does not hide it) while payment never `captured` | P1 | alert, hold seller payout |
| DQ-005 | **COD delivered, cash not remitted** | reconciliation | delivered COD parcel with no remittance line after 7 days | P1 | finance alert, courier dispute |
| DQ-006 | Cancelled after payment, not refunded | stream + warehouse | order `cancelled`, payment `captured`, no refund after 24 h | P1 | HITL refund |
| DQ-007 | Illegal status change | stream | transition not in the [state machine](02-data-model.md#5-order-state-machine), e.g. `delivered → placed` | P2 | quarantine from gold metrics |
| DQ-008 | Order total mismatch | warehouse | `total ≠ subtotal − discount + shipping` or `subtotal ≠ Σ line_total` | P2 | flag |
| DQ-009 | Payment ≠ order total | warehouse | Σ captured ≠ total ± 0.01 | P1 if over, P2 if under | alert / flag |
| DQ-010 | Refund exceeds payment | stream + warehouse | Σ refunds > Σ captured | P1 | alert, block further refunds via `ops` flag |
| DQ-011 | Impossible timestamps | warehouse | delivered < shipped, order before signup, time in the future | P3 | flag |
| DQ-012 | Orphan rows | warehouse | child with no parent after a 15-min grace period | P2 | quarantine |
| DQ-013 | Negative stock / oversell | source + stream | `on_hand < 0`, `reserved > on_hand`, Σ movements ≠ on_hand | P1 in campaigns | ops alert |
| DQ-014 | **Rows lost on the way** (CDC gap) | reconciliation + freshness | store count/sum ≠ silver for a closed hour; Kafka offsets not continuous; freshness above SLO | P1 | page on-call, replay |
| DQ-015 | Fake review | source + warehouse | review without a delivered purchase; burst of reviews from new accounts | P3 | hide pending moderation |
| DQ-016 | Contract violation | Schema Registry + DLQ | record fails schema or parsing | P2 | DLQ, fix, replay |
| DQ-017 | Late data | stream + warehouse | event time older than watermark + grace | P3 | accept; WAP rebuild of affected day |

### Rules are config

Each rule is YAML in `airflow/include/dq_rules/`. Airflow maps one task per rule, so adding a rule
needs no DAG change.

```yaml
- id: DQ-002
  name: duplicate_payment_capture
  severity: P1
  owner: finance-ops
  layer: warehouse
  sql: |
    SELECT order_id, count() AS captures, sum(amount) AS captured_bdt
    FROM silver.payments FINAL
    WHERE status = 'captured' AND _is_deleted = 0
    GROUP BY order_id
    HAVING captures > 1
  expect: no_rows
  money_at_risk: "sum(captured_bdt) - any(order_total)"
  actions: [alert, open_exception, hitl_refund]
```

**Windowed rules.** A rule that only needs recent rows declares `lookback_days` and filters on
the `{since:DateTime}` query parameter (DQ-001 and DQ-007: 7 days, DQ-017: 1 day):

```yaml
  lookback_days: 7
  sql: |
    ... WHERE b.placed_at >= {since:DateTime}
```

A finding that leaves the window has aged out, not been fixed, so a windowed run never
auto-resolves. Trigger `dq_warehouse_checks` with **`full_history = true`** to check every row:
once after the first seed (60 days of history), and whenever old findings should be re-checked;
that run resolves what has really cleared. Rules without `lookback_days` always see everything
and auto-resolve as before. Grace periods (DQ-006 waits 4 days for a refund, DQ-012 15 minutes)
are part of the rule, not a lookback.

## 4. Reconciliation

Reconciliation proves that what one system says matches another. It's the only layer that finds
missing transactions and money held outside our systems.

### 4.1 Completeness: store → Kafka → warehouse (hourly)

| Check | Pass when |
|---|---|
| Row counts per table per closed hour (by `updated_at`) | SQL Server = silver |
| Money sums per hour (`orders.total_amount`, `payments.amount`, `refunds.amount`) | equal to the paisa |
| Kafka offset continuity per partition in bronze (non-compacted topics) | no gaps between min and max offset |
| Freshness | `now − max(_source_ts)` under SLO for every table |

Runs 15 minutes after each hour closes, so late changes have arrived. Uses the `oltp_read` pool so it
never overloads the store.

### 4.2 Payments: three-way match (daily, banking days)

```mermaid
flowchart LR
  O[("silver.orders")] --- M{{"match on order_id<br/>and gateway_txn_id"}}
  P[("silver.payments")] --- M
  S[("ext.gateway_settlements")] --- M
  M --> R1["M1 matched"]
  M --> R2["E1 in settlement only:<br/>missing transaction"]
  M --> R3["E2 captured, never settled<br/>after T+2 banking days"]
  M --> R4["E3 amount mismatch"]
  M --> R5["E4 settled twice"]
  M --> R6["E5 order cancelled,<br/>settled, no refund"]
```

| Outcome | Meaning | Default action |
|---|---|---|
| M1 matched | order, payment and settlement agree | none |
| E1 settlement only | **missing transaction**: money arrived, no payment row | P1 exception; HITL: link to an order or refund the customer |
| E2 ours only | we recorded a capture the gateway never settled | P1 if older than T+2 banking days; check with gateway |
| E3 amount mismatch | partial capture, fees, currency bug | P2; fees are expected and listed separately |
| E4 settled twice | gateway double-settled or double-charged | P1; refund or claim |
| E5 cancelled but settled | customer paid for a cancelled order | P1; HITL refund |

Tolerance: ± 0.01 BDT. Matching window: settlement arrives T+1 banking day (Sun–Thu, minus holidays).

### 4.3 COD remittance (daily)

Delivered COD parcels ↔ courier remittance lines (by `tracking_no`):
- **remitted**: amounts match
- **overdue**: no line after 7 days (DQ-005)
- **short-paid**: less than the COD amount
- **remitted but not delivered**: courier error

### 4.4 Inventory (daily)

Σ `inventory_movements.qty_delta` per SKU × warehouse = `inventory.on_hand`. Differences are
shrinkage, bugs or missed movements (DQ-013).

## 5. From finding to fix

### Exception lifecycle

Every P1/P2 finding becomes a row in `dq.exceptions` (also written to `ops.dq_exceptions` in SQL
Server so support tools can see it).

```mermaid
stateDiagram-v2
  [*] --> open: rule fires
  open --> auto_resolved: condition clears within grace
  open --> investigating: owner picks it up
  investigating --> awaiting_approval: money action proposed
  awaiting_approval --> resolved: approved in Airflow HITL
  awaiting_approval --> investigating: rejected
  investigating --> false_positive
  investigating --> resolved
  resolved --> [*]
  false_positive --> [*]
  auto_resolved --> [*]
```

| Severity | Routed to | Response target |
|---|---|---|
| P1 | Telegram on-call + `dq_triage_realtime` HITL task | detect < 1 min (stream) or by 11:00 next banking day (recon); decide < 4 h |
| P2 | Slack #data-quality + daily digest | fix within 1 business day |
| P3 | scorecard only | weekly review |

### Quarantine and safe publishing

- Rows that break P2 integrity rules get `dq_status = 'quarantined'` in gold. They stay visible for
  investigation but are excluded from revenue metrics.
- **Finance tables publish only through write–audit–publish**: build in `gold_staging`, run P1/P2
  rules, then `EXCHANGE TABLES` atomically. If the audit fails, yesterday's numbers stay and finance
  is told why.

### Scorecard (Data Quality dashboard)

| Metric | Definition |
|---|---|
| Rule pass rate | passing rule runs ÷ all runs, per rule, per day |
| Open exceptions | by severity, age and owner |
| Money at risk | Σ BDT on open P1 exceptions |
| Time to detect / resolve | from first occurrence to detection; detection to resolution |
| Completeness | % of hours where the store and warehouse matched exactly |

## 6. Proving it works

The simulator's `dq_chaos` scenario injects every issue type at a configured rate, and records
the ground truth in its own log. Acceptance tests compare:

| Test | Pass when |
|---|---|
| Recall | 100 % of injected P1 issues detected; ≥ 95 % of P2 |
| Speed | stream-detected P1 in < 1 min; recon-detected by the next morning |
| Precision | false positives < 2 % of exceptions in a normal run |
| Money | money-at-risk total equals the injected amount ± 0.01 BDT |

Measured against `sim.ground_truth` on the local store (60-day seed plus a week of live trading,
full-history run):

| Rule | Injected | Found | Notes |
|---|---|---|---|
| DQ-001 duplicate submit | 103 | 103 | matching the *total* found 69: the coupon is spent by the first order |
| DQ-004 delivered, never paid | 31 | 31 | 4 had been returned and refunded (money never received, then paid out); the current-status filter missed them |
| DQ-006 cancelled, not refunded | 21 | 19 | the other 2 are inside the 4-day refund grace period |
| DQ-007 illegal status change | (none) | 31 | all `payment_pending → confirmed`: the DQ-004 injections themselves |
