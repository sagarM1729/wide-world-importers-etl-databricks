# 🏭 Wide World Importers — ETL Pipeline

An end-to-end **ETL data pipeline** built on **Databricks** using the **Medallion Architecture** (Bronze → Silver → Gold). It ingests CSV exports from the Wide World Importers (WWI) sample database stored in **AWS S3**, transforms them through progressive quality layers, and produces a fully optimized **star schema** ready for BI tools like Power BI.

---

## 📐 Architecture Overview

```
AWS S3 (CSV Exports)
        │
        ▼
┌──────────────────────────────────────────────────────┐
│  DATABRICKS  (Unity Catalog: wwi)                    │
│                                                      │
│  🥉 Bronze Layer  ─  Raw ingestion (all STRING)      │
│        │                                             │
│        ▼                                             │
│  🥈 Silver Layer  ─  Cleaned, typed, validated       │
│        │                                             │
│        ▼                                             │
│  🥇 Gold Layer    ─  Star schema (dims + facts)      │
│        │                                             │
│        ▼                                             │
│  📊 Views & Rollups  ─  BI-ready analytics           │
└──────────────────────────────────────────────────────┘
        │
        ▼
   Power BI / Dashboards
```

---

## 🗂️ Project Structure

```
Wide World Importers ETL Pipeline/
│
├── 00_Common_Utils.py                  # Shared utilities & DQ logger
├── 01_Setup_and_Bronze_Ingestion.py    # S3 → Bronze (raw CSV ingest)
│
├── 01–14_Silver_*_Staging.py           # Silver layer (14 staging notebooks)
│   ├── City, Customer, Employee
│   ├── Movement, Order, PaymentMethod
│   ├── Purchase, Sale, StockHolding
│   ├── StockItem, Supplier, Transaction
│   ├── TransactionType, Date
│
├── 15–22_Gold_Dim_*.py                 # Gold dimensions (SCD Type 2)
│   ├── Dim_City, Dim_Customer, Dim_Date
│   ├── Dim_Employee, Dim_PaymentMethod
│   ├── Dim_StockItem, Dim_Supplier
│   └── Dim_TransactionType
│
├── 23–28_Gold_Fact_*.py                # Gold fact tables
│   ├── Fact_Movement, Fact_Order
│   ├── Fact_Purchase, Fact_Sale
│   ├── Fact_StockHolding, Fact_Transaction
│
├── 29_Gold_Sales_Summary_Rollup.py     # Pre-aggregated KPI rollups
├── 30_Gold_Views_and_Optimization.py   # BI views + ZORDER optimization
└── 31_Workflow_Orchestration.py        # Master orchestrator (runs everything)

WWI_Exports_3Months/                    # Source data (also on S3)
├── June/       (30 CSV files)
├── July/       (30 CSV files)
└── August/     (30 CSV files)
```

---

## ⚙️ Tech Stack

| Component | Technology |
|---|---|
| **Cloud Storage** | AWS S3 (`s3://wwi-pipeline`) |
| **Compute & Processing** | Databricks (PySpark) |
| **Table Format** | Delta Lake (ACID, time-travel, MERGE) |
| **Catalog** | Unity Catalog (`wwi`) |
| **Data Quality** | Custom DQ logger with audit table |
| **Orchestration** | Databricks `dbutils.notebook.run()` |
| **BI Layer** | Gold views designed for Power BI |

---

## 🚀 How to Run

### Prerequisites

- A **Databricks workspace** with Unity Catalog enabled.
- **AWS credentials** configured to access the S3 bucket `wwi-pipeline` (region: `eu-north-1`).
- A cluster with PySpark and the `boto3` library installed.

### Quick Start

1. **Import all notebooks** from `Wide World Importers ETL Pipeline/` into a Databricks workspace folder.
2. Open **`31_Workflow_Orchestration.py`** — this is the master runner.
3. Set the `BUSINESS_MONTH` variable (e.g., `"June 2016"`, `"July 2016"`, `"August 2016"`).
4. **Run all cells.** The orchestrator executes every notebook in dependency order:

   | Stage | Description | Notebooks |
   |-------|-------------|-----------|
   | 1 | Bronze Ingestion | `01` |
   | 2 | Silver Staging | `01–14` |
   | 3 | Gold Dimensions | `15–22` |
   | 4 | Gold Fact Tables | `23–28` |
   | 5 | Aggregates & Rollups | `29` |
   | 6 | Views & Optimization | `30` |

5. Run each month sequentially: **June → July → August** to build up historical data.

---

## 🏗️ Layer Details

### 🥉 Bronze — Raw Ingestion

- Downloads CSVs from S3 via `boto3`.
- Stores every column as `STRING` (schema-on-read).
- Adds `business_month` and `ingestion_timestamp` metadata columns.
- Data is written to Delta tables under `wwi.bronze.*`.

### 🥈 Silver — Cleansing & Staging

- Applies data type casting, null handling, trimming, and deduplication.
- Joins related tables (e.g., customers ↔ cities ↔ buying groups).
- Validates business rules via the **DQ logger** (`wwi.logger.dq_results`).
- Outputs cleaned staging tables under `wwi.silver.*`.

### 🥇 Gold — Star Schema

**Dimension Tables** (SCD Type 2):
- Track historical changes with `valid_from`, `valid_to`, and `is_current` flags.
- Use **surrogate keys** (`city_key`, `customer_key`, …) to insulate the warehouse from source system changes.
- Incremental loads use watermark-based change detection.

**Fact Tables**:
- Grain: one row per business transaction line.
- Foreign keys point to dimension surrogate keys (unknown → `-1`).
- Includes: `fact_sale`, `fact_order`, `fact_purchase`, `fact_movement`, `fact_stock_holding`, `fact_transaction`.

**Views & Rollups**:
- `vw_sales_analysis` — Denormalized sales view for Power BI.
- `vw_order_analysis` — Order tracking with pick latency.
- `vw_purchase_analysis` — Supplier procurement view.
- `sales_summary_rollup` — Pre-aggregated KPIs by date/customer/city.
- Delta `OPTIMIZE` + `ZORDER` applied to all Gold tables.

---

## 📊 Data Quality

Every Silver notebook logs checks to `wwi.logger.dq_results`:

| Field | Description |
|---|---|
| `table_name` | Table being validated |
| `check_name` | Name of the DQ rule |
| `severity` | `critical` / `warning` / `info` |
| `failed_records` | Count of rows that failed |
| `dq_pass_rate` | Percentage of rows passing |
| `check_timestamp` | When the check ran |

---

## 🗄️ Final Gold Schema (Star Schema)

```
              ┌─────────────┐
              │  dim_date    │
              └──────┬──────┘
                     │
┌──────────┐  ┌──────┴──────┐  ┌───────────────┐
│ dim_city │──│  fact_sale   │──│ dim_customer  │
└──────────┘  └──────┬──────┘  └───────────────┘
                     │
┌──────────────┐     │     ┌────────────────────┐
│ dim_employee │─────┘     │  dim_stock_item    │
└──────────────┘           └────────────────────┘

  (Similar joins for fact_order, fact_purchase,
   fact_movement, fact_transaction, fact_stock_holding)
```

---

## 📝 Key Concepts

| Concept | Summary |
|---|---|
| **Medallion Architecture** | Bronze (raw) → Silver (clean) → Gold (analytics) |
| **SCD Type 2** | Tracks dimension history with versioned rows |
| **Surrogate Keys** | Auto-generated integer keys decoupled from source IDs |
| **Delta Lake** | ACID table format with MERGE, time-travel, and OPTIMIZE |
| **Watermark Loads** | Incremental processing using `last_updated_timestamp` |
| **Star Schema** | Fact tables + dimension tables for fast BI queries |

> For a deep-dive on every concept, see [Concepts.md](Concepts.md).

---

## 📄 License

Internal project — not for redistribution.
