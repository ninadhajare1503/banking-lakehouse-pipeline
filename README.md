# Banking Transactions Lakehouse Pipeline

End-to-end data engineering project: raw banking transactions → medallion architecture (Bronze / Silver / Gold) on Databricks Unity Catalog, with orchestration, data quality assertions, and a Databricks SQL dashboard.

![Architecture](docs/architecture.png)

## Overview

This project ingests 250,000 mobile money transactions from the [PaySim synthetic dataset](https://www.kaggle.com/datasets/ealaxi/paysim1), processes them through a three-layer Lakehouse, and surfaces fraud analytics and customer segmentation through a live Databricks SQL dashboard.

**Stack:** Databricks Free Edition (Serverless), Unity Catalog, PySpark, Delta Lake, Databricks SQL

## Key results

- **250,000 transactions** ingested end-to-end
- **365,595 unique customers** and **83,514 merchants** derived as dimensions
- **219 fraud cases** detected and analyzed by type × hour × amount bucket
- **4,578 accounts** flagged by rule-based risk scoring
- Full pipeline runs end-to-end in **~2 minutes**, fully idempotent via Delta MERGE
- **All data quality assertions pass** on every run

## Architecture

**Medallion architecture** with strict layer responsibilities:

| Layer | Purpose | Write mode | Key techniques |
|---|---|---|---|
| Bronze | Raw ingestion, preserve source | Overwrite (dev) / Append (prod) | Explicit schema, lineage metadata (`_ingested_at`, `_source_file` via `_metadata`) |
| Silver | Clean, model, deduplicate | Delta MERGE (idempotent) | SHA-256 surrogate key, SCD Type 1 dimensions, data quality flags |
| Gold | Business aggregates | Overwrite (derived) | Window functions, RFM segmentation, rule-based risk scoring |

**Data model:**
- Fact: `silver.transactions`
- Dimensions: `silver.customers`, `silver.merchants` (SCD Type 1)
- Gold: `daily_transaction_summary`, `fraud_indicators`, `customer_segments`, `high_risk_accounts`
- Audit: `gold.pipeline_audit` — every stage run logs `run_id`, duration, row counts, status

## Dashboard

![Dashboard overview](docs/dashboard_overview.png)

Key insights surfaced by the dashboard:
- Fraud concentrates in xlarge TRANSFER / CASH_OUT transactions during hours 0–6 (overnight account-drain pattern)
- Customer base splits into six RFM segments — Regular (50%), Dormant (15%), Champions (13%), Loyal Whales (13%), Recent Big Spenders (8%), At Risk (0.5%)
- 4,578 accounts flagged by rule-based scoring using four signals: confirmed fraud, multiple large transfers, single-txn over ₹1M, mule-pattern (many txns → one receiver)

## Repository structure

```

notebooks/
├── 00_setup_audit_table.ipynb      # One-time audit table DDL
├── 01_bronze_ingestion.ipynb       # CSV → banking.bronze.transactions
├── 02_data_profiling.ipynb         # DQ discovery on Bronze
├── 03_silver_transactions.ipynb    # Clean, model, MERGE upsert
├── 04_silver_dimensions.ipynb      # Customer and merchant SCD1 dims
├── 05_gold_aggregates.ipynb        # 4 business tables + RFM + risk scoring
├── 06_data_quality_checks.ipynb    # Fail-fast assertions across layers
└── 99_orchestrator.ipynb           # dbutils.notebook.run end-to-end
docs/
├── architecture.png
└── dashboard_overview.png
queries/
├── banking_customer_segment_distribution
├── banking_daily_volume_by_type
├── banking_fraud_by_type_and_hour
├── banking_kpi_headline
└── banking_top_risk_accounts
dashboard/
└──Banking Transactions Lakehouse Dashboard
```

## Design decisions and tradeoffs

**Explicit schema at Bronze.** Never trust CSV type inference — inference requires a full extra pass over the data and can silently reshape leading-zero columns and IDs.

**Data quality flags rather than filtering.** PaySim balance columns don't obey standard arithmetic for merchant destinations and CASH_IN senders (by design of the source). Silver records this as `dq_sender_balance_valid` and `dq_receiver_balance_valid` columns, letting downstream consumers opt into strict data based on use case — instead of secretly dropping ~60% of the data.

**SHA-256 surrogate keys for MERGE idempotency.** `transaction_id = sha2(concat_ws('||', step, type, amount, sender, receiver), 256)`. Deterministic → reruns produce identical keys → MERGE upserts are stable and idempotent.

**Median and p95 alongside mean in Gold.** Transaction amounts are heavily right-skewed (stddev ≈ 4× mean), so a single outlier distorts the mean. Reporting median and p95 gives analysts a truer picture.

**Small-slice suppression in fraud_indicators.** Slices with fewer than 5 transactions are filtered out — avoids misleading 100% fraud rates from single-transaction buckets. DQ assertions use an 80% tolerance for the resulting difference.

**SCD Type 1 for dimensions (not Type 2).** Current-state-only was appropriate here for scope; a production system would likely need Type 2 for historical customer attribute tracking (e.g., segment migration over time).

**Overwrite in Gold, MERGE in Silver.** Silver is upstream-driven (must preserve history); Gold is fully derivable from Silver, so overwrite is simpler and safer.

## Running the pipeline

1. Create catalog `banking` with schemas `raw`, `bronze`, `silver`, `gold` in Unity Catalog
2. Create volume `banking.raw.landing` and upload the PaySim CSV
3. Run `00_setup_audit_table.ipynb` once
4. Run `99_orchestrator.ipynb` — executes stages 01 → 03 → 04 → 05 → 06 in order, logging each to the audit table
5. Query `banking.gold.pipeline_audit` for run history

## Next steps

- Migrate orchestration from `dbutils.notebook.run` to a native **Databricks Workflow** with task dependencies and scheduled triggers
- Add **streaming ingestion** via Delta Live Tables or Structured Streaming for real-time fraud detection
- Add **SCD Type 2** on the customer dimension to track segment migration over time
- Add `ZORDER BY (transaction_type, is_fraud)` to Silver for query-time data skipping when the table is large enough to matter
- Replace rule-based risk scoring with an **ML classifier** using the same feature set

## Notes on the dataset

Sampled from PaySim (6.3M rows → 250K stratified sample) to fit within Databricks Free Edition compute and storage. Day 13 shows a volume spike due to concentration of xlarge fraud attempts in the sample — visible in the fraud heatmap. Merchant fraud rate is zero because PaySim never labels PAYMENT transactions as fraud by design.