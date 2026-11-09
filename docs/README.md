# E-commerce Data Platform — Design Docs

Status: **design v1, not implemented yet** · 9 Nov 2026 · owner: data engineering

This folder describes the target platform: a large Bangladeshi marketplace (think Daraz scale) whose
orders, payments, shipments, returns and reviews stream from the store database into a real-time
warehouse, with Airflow running quality checks, reconciliation, ML and reporting around the stream.

## Reading order

| # | Document | Answers |
|---|---|---|
| 1 | [01-architecture.md](01-architecture.md) | What are the parts, how does data move, why these tools, how big must it scale? |
| 2 | [02-data-model.md](02-data-model.md) | Which tables, events, topics and warehouse layers exist, and how do they relate? |
| 3 | [03-streaming.md](03-streaming.md) | How CDC, Kafka and the real-time apps work, with guarantees and latency |
| 4 | [04-airflow.md](04-airflow.md) | Which Airflow 3 features we use, every DAG, and the coding standards |
| 5 | [05-data-quality.md](05-data-quality.md) | How we catch duplicate, missing and inconsistent transactions, and reconcile money |
| 6 | [06-analytics-ml.md](06-analytics-ml.md) | Business use cases: trending products, forecasting, COD risk, reviews, customers |
| 7 | [07-operations.md](07-operations.md) | SLOs, monitoring, security, CI/CD, runbooks, local vs production |
| 8 | [08-implementation-plan.md](08-implementation-plan.md) | Phased build plan with acceptance criteria |

## Viewing the diagrams

Diagrams are [Mermaid](https://mermaid.js.org) code blocks, so they live in Git and change with the
design. GitHub renders them automatically. In VS Code, install the **Markdown Preview Mermaid
Support** extension (`bierner.markdown-mermaid`) and open the Markdown preview (`Ctrl+Shift+V`).

## Conventions used everywhere

| Topic | Rule |
|---|---|
| Time | Stored in UTC (`DATETIME2(3)` / `DateTime64(3)`). Business days and schedules use `Asia/Dhaka`. |
| Money | `DECIMAL(14,2)` in BDT. Never floats for money. |
| Banking days | Bangladesh: Sunday–Thursday, minus public holidays (`include/calendars/bd_holidays.yml`). |
| Names | `snake_case`. Kafka topics `<kind>.<domain>.<entity>.v<N>`. DAG ids `<domain>_<what>[_<cadence>]`. |
| Rule IDs | Data-quality rules are `DQ-001` … (see [05](05-data-quality.md)). |

## Glossary

| Term | Meaning |
|---|---|
| CDC | Change data capture: reading every insert/update/delete from the database log. |
| COD | Cash on delivery: the courier collects cash and later pays it to us (remittance). |
| RTO | Return to origin: a COD parcel the customer refused, sent back to the warehouse. |
| Medallion | Warehouse layers: **bronze** (raw history) → **silver** (current rows) → **gold** (business models). |
| SCD2 | Slowly changing dimension type 2: keep every version of a row with validity dates. |
| WAP | Write–audit–publish: build into staging, run checks, then swap into production atomically. |
| DLQ | Dead-letter queue: where records go when they can't be processed, for later replay. |
| HITL | Human in the loop: an Airflow task that waits for a person to approve or choose. |
| LSN | Log sequence number: SQL Server's position in its transaction log; orders all changes. |
