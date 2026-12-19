# ABC Motors — Automobile Manufacturing Cloud Data Engineering & AI Platform

An end-to-end **Medallion Architecture** (`Bronze → Silver → Gold`) batch and CDC data engineering project with **Snowflake, AWS S3, dbt, Apache Airflow 3, OpenAI (LLM Enrichment, RAG Chat, Text-to-SQL), and Streamlit** — modeled on the architecture and engineering patterns of [`darshilparmar/zomato-ai-data-engineering-end-to-end-project`](https://github.com/darshilparmar/zomato-ai-data-engineering-end-to-end-project).

> **Case Study Goal (ABC Motors):** Build a centralized cloud data warehouse with **exactly 5 conformed dimensions and 2 fact tables**, supporting Day 1 baseline loads, Day 2 & Day 3 incremental CDC `MERGE` / `UPDATE` / `DELETE` loads, quarantine handling, late-arriving dimension keys, reconciliation, manufacturing & sales KPIs, and AI-powered analytics.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["Source Systems"]
        CSV["CSV Master & Sales<br/>(Vehicles, Plants, Dealers, Calendar)"]
        CDC["Production & Sales CDC<br/>(Day 1 + Day 2 + Day 3)"]
        JSON["Quality Inspections<br/>(Synthetic JSON Events)"]
    end

    subgraph Lake["AWS S3 Data Lake"]
        S3["s3://bucket/raw/<br/>day1/ | day2/ | day3/"]
    end

    subgraph Snowflake["Snowflake Cloud Warehouse (ABC_MOTORS_DB)"]
        RAW["Bronze: RAW<br/>(COPY INTO + VARIANT)"]
        STG["Silver: STAGING<br/>(dbt Views + Dedup + FX)"]
        QNT["QUARANTINE<br/>(Invalid VIN / Formula / Op)"]
        GOLD["Gold: MARTS<br/>(5 Conformed Dims + 2 Facts)"]
        KPI["ANALYTICS & AUDIT<br/>(KPIs + Recon Logs)"]
        AI_DB["AI Schema<br/>(Enriched Notes + Embeddings)"]
    end

    subgraph Serving["Orchestration, AI & BI"]
        AF["Apache Airflow 3<br/>(Daily Docker DAG)"]
        LLM["OpenAI gpt-4o-mini +<br/>text-embedding-3-small"]
        UI["Streamlit Dashboard<br/>(KPIs + Recon + RAG + Text-to-SQL)"]
    end

    CSV --> S3
    CDC --> S3
    JSON --> S3
    S3 -->|"Keyless IAM Storage Integration"| RAW
    RAW --> STG
    RAW --> QNT
    STG -->|"Incremental MERGE + Delete Handling"| GOLD
    GOLD --> KPI
    JSON --> LLM
    LLM --> AI_DB
    AF -.->|"Orchestrates"| S3
    AF -.->|"Orchestrates"| STG
    AF -.->|"Orchestrates"| GOLD
    AF -.->|"Orchestrates"| LLM
    GOLD --> UI
    KPI --> UI
    AI_DB --> UI
```

> **Zero-Cloud Option Included:** Don't have AWS/Snowflake credentials yet? Run the self-contained pure-Python local runner (`scripts/local_pipeline_runner.py`) using `sqlite3` to reproduce the full Day 1 → Day 2 → Day 3 medallion load, star schema, KPIs, and reconciliation — and inspect everything in the Streamlit dashboard immediately!

---

## Dimensional Data Model (Gold Layer — `MARTS` Schema)

The `MARTS` schema contains **strictly 5 conformed dimensions and 2 fact tables** (analytics KPI views and reconciliation views live separately in `ANALYTICS` and `AUDIT`).

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_PRODUCTION : "date_key (completion)"
    DIM_VEHICLE ||--o{ FACT_PRODUCTION : "vehicle_key"
    DIM_PLANT ||--o{ FACT_PRODUCTION : "plant_key"
    DIM_DEFECT ||--o{ FACT_PRODUCTION : "defect_key (primary)"

    DIM_DATE ||--o{ FACT_SALES : "date_key (invoice)"
    DIM_VEHICLE ||--o{ FACT_SALES : "vehicle_key"
    DIM_DEALER ||--o{ FACT_SALES : "dealer_key"

    DIM_DATE {
        int date_key PK
        date full_date
        int day
        int month
        int quarter
        int year
        int week
        string day_name
    }
    DIM_VEHICLE {
        int vehicle_key PK
        string vin UK
        string model_code
        string model_name
        string body_type
        string variant
        string engine_type
        string fuel_type
        int model_year
    }
    DIM_PLANT {
        int plant_key PK
        string plant_code UK
        string plant_name
        string city
        string state
        string country
        int capacity
    }
    DIM_DEALER {
        int dealer_key PK
        string dealer_code UK
        string dealer_name
        string region
        string city
        string state
    }
    DIM_DEFECT {
        int defect_key PK
        string defect_code UK
        string defect_category
        string severity
        string defect_description
    }
    FACT_PRODUCTION {
        string production_order_id PK
        string vin PK
        int date_key FK
        int vehicle_key FK
        int plant_key FK
        int defect_key FK
        int units_produced
        float actual_hours
        float rework_hours
        int defect_count
        int first_pass_flag
        bool is_deleted
    }
    FACT_SALES {
        string invoice_id PK
        int invoice_line_no PK
        string vin
        int date_key FK
        int vehicle_key FK
        int dealer_key FK
        int units_sold
        decimal gross_amount
        decimal discount_amount
        decimal net_sales_amount
        string currency
        bool is_deleted
    }
```

### Modeling Highlights
- **Conformed `-1` Unknown Members:** Every dimension includes a `-1` unknown row so late-arriving facts never fail referential integrity and can be backfilled seamlessly.
- **Dedicated `NONE` ("No Defect") Member:** `dim_defect` maps defect-free orders (`defect_code = 'NONE'`) cleanly without nulls.
- **Anti-Fan-Out Quality Aggregation:** `stg_quality_inspections.sql` aggregates JSON inspection records to `(production_order_id, vin)` grain before joining to `fact_production`, preventing duplicated production measures.
- **SCD Type 2 Snapshots:** `snapshots/snap_dim_plant.sql` and `snapshots/snap_dim_dealer.sql` track historical master data changes in the `SNAPSHOTS` schema.
- **Configurable CDC Delete Semantics:** Set `--vars '{"cdc_delete_mode": "physical"}'` (default, physically deletes cancelled rows) or `"soft"` (retains rows with `is_deleted = TRUE`).

---

## Repository Structure

```text
.
├── aws/
│   └── iam/
│       ├── s3_access_policy.json          # S3 read/list policy for Snowflake role
│       └── snowflake_trust_policy.json    # STS AssumeRole trust policy (ExternalId)
├── snowflake/
│   ├── 01_setup.sql                       # Warehouse, DB, medallion schemas, read-only role
│   ├── 02_storage_integration.sql         # Keyless S3 storage integration
│   ├── 03_stage_and_formats.sql           # CSV/JSON file formats & external stage
│   ├── 04_raw_tables.sql                  # Bronze RAW, AUDIT & AI table DDLs
│   ├── 05_copy_into.sql                   # Idempotent COPY INTO for Day 1, Day 2, Day 3
│   └── 06_reconciliation_queries.sql      # Star schema, recon & KPI verification queries
├── abc_motors/                            # dbt project (dbt-snowflake)
│   ├── dbt_project.yml
│   ├── packages.yml
│   ├── profiles.yml.example
│   ├── seeds/
│   │   ├── defect_catalog.csv             # NONE, PAINT, BODY, ELEC, POWERTRAIN, INTERIOR
│   │   └── fx_rates.csv                   # Explicit FX conversion policy -> INR
│   ├── macros/
│   │   ├── generate_schema_name.sql
│   │   ├── normalize_vin.sql              # Uppercase, trim, 17-char alphanumeric check
│   │   ├── surrogate_keys.sql             # Deterministic hash keys + active_batch filter
│   │   └── apply_cdc_deletes.sql          # Physical vs soft DELETE post-hook
│   ├── models/
│   │   ├── staging/                       # Silver views + sources.yml + schema.yml
│   │   ├── quarantine/                    # qnt_vehicle_master, qnt_production_orders, qnt_dealer_sales
│   │   ├── marts/                         # EXACTLY 5 dims + 2 incremental facts + schema.yml
│   │   └── kpis/                          # ANALYTICS KPI & reconciliation views
│   ├── snapshots/                         # SCD Type 2 snapshots (plant & dealer)
│   └── tests/                             # Singular SQL tests (VIN, net sales, recon)
├── airflow/
│   ├── Dockerfile                         # Airflow 3 + dbt-snowflake + OpenAI + boto3
│   ├── docker-compose.yaml                # Postgres, API server, scheduler, DAG processor
│   ├── example.env
│   └── dags/
│       └── abc_motors_batch.py            # End-to-end daily orchestration DAG
├── ai/
│   ├── enrich_quality_notes.py            # gpt-4o-mini enrichment + embeddings -> AI.QUALITY_INSIGHTS
│   ├── rag_chat.py                        # RAG chat over quality inspection notes
│   └── text_to_sql.py                     # SELECT-only guarded Text-to-SQL engine
├── streamlit/
│   ├── app.py                             # Multi-tab BI, Recon, Text-to-SQL & RAG dashboard
│   └── requirements.txt
├── scripts/
│   ├── upload_to_s3.py                    # Upload Day 1/2/3 extracts to AWS S3
│   ├── generate_quality_inspections_json.py
│   └── local_pipeline_runner.py           # Zero-dependency SQLite runner (Day 1 -> 2 -> 3)
├── data/
│   └── raw/
│       ├── day1/                          # Reference CSVs, production CDC, sales, synthetic JSON
│       ├── day2/                          # Day 2 incremental CDC CSVs + README_Day2.txt
│       └── day3/                          # Day 3 incremental CDC CSVs + README_Day3.txt
├── .env.example
├── .gitignore
└── README.md
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Data Lake | Amazon S3 (`raw/day1/`, `raw/day2/`, `raw/day3/`) |
| Cloud Data Warehouse | Snowflake (`RAW`, `STAGING`, `QUARANTINE`, `MARTS`, `ANALYTICS`, `AUDIT`, `SNAPSHOTS`, `AI`) |
| Transformation & Testing | dbt (`dbt-snowflake`, `dbt_utils`, incremental `MERGE`, SCD Type 2 snapshots) |
| Orchestration | Apache Airflow 3 (Docker Compose, `LocalExecutor`) |
| AI / LLM Layer | OpenAI (`gpt-4o-mini`, `text-embedding-3-small`) — Enrichment, RAG & Text-to-SQL |
| BI & Serving Layer | Streamlit + Plotly |
| Local Demo Mode | Python stdlib (`sqlite3`, `csv`, `json`) — zero cloud credentials required |

---

## Dataset Summary & Expected CDC Reconciliation

### Data Quality & Business Rules Enforced
- **VIN:** Normalized uppercase with whitespace removed; validated as 17-character alphanumeric (`^[A-Z0-9]{17}$`). Invalid/missing/duplicate VINs go to `QUARANTINE`.
- **Production Grain:** Unique `(production_order_id, vin)`; only `Completed` orders enter `fact_production` (`PO00019` and `PO00020` start `In Progress` on Day 1 and enter on Day 2).
- **Sales Grain & Formula:** Unique `(invoice_id, invoice_line_no)`; validates `Net_Sales_Amount = Gross_Amount - Discount_Amount` (standardized to `INR` via `seeds/fx_rates.csv`).
- **CDC Semantics:** Deduplicated by business key + latest `change_timestamp`. `INSERT`/`UPDATE` carry full after-images; `DELETE` removes (or soft-deletes) the matching Gold record.
- **Note on Quality Inspection JSON:** The supplied hackathon zip does not include a standalone JSON inspection file. [`scripts/generate_quality_inspections_json.py`](scripts/generate_quality_inspections_json.py) generates [`data/raw/day1/quality_inspections_synthetic.json`](data/raw/day1/quality_inspections_synthetic.json) aligned directly to the Day 1/2/3 orders so Bronze `VARIANT` ingestion and RAG chat work end-to-end.

### Verified Batch-by-Batch Reconciliation (Physical Delete Mode)

| Batch | Entity | Inserted | Updated | Deleted | Quarantined | Active Gold Rows |
|---|---|---:|---:|---:|---:|---:|
| **DAY1** (baseline) | `Fact_Production` | 18 | 0 | 0 | 0 | **18** |
| **DAY1** (baseline) | `Fact_Sales` | 13 | 0 | 0 | 0 | **13** |
| **DAY2** (2026-12-16) | `Fact_Production` | 2 (`PO00019`, `PO00020`) | 1 (`PO00006`) | 0 | 0 | **20** |
| **DAY2** (2026-12-16) | `Fact_Sales` | 2 (`INV00014`, `INV00015`) | 1 (`INV00005`) | 1 (`INV00008`) | 0 | **14** |
| **DAY3** (2026-12-17) | `Fact_Production` | 0 | 2 (`PO00020`, `PO00012`) | 1 (`PO00018`) | 0 | **19** |
| **DAY3** (2026-12-17) | `Fact_Sales` | 2 (`INV00016`, `INV00017`) | 1 (`INV00014`) | 1 (`INV00010`) | 0 | **15**\* |

> \* **Arithmetic Note on `README_Day3.txt`:** The source readme states "14 sales" after Day 3, whereas applying the actual CSV rows (`14` from Day 2 + `2` INSERTs `INV00016`, `INV00017` − `1` DELETE `INV00010`) produces **15 active rows**.

### Verified Core KPIs Across Batches

| KPI | Formula | Day 1 | Day 2 | Day 3 (Final) |
|---|---|---:|---:|---:|
| **Production Volume** | `SUM(Units_Produced)` | 18 | 20 | **19** |
| **Avg Manufacturing Hours** | `SUM(Actual_Hours) / SUM(Units_Produced)` | 16.60 | 16.91 | **17.13** |
| **First-Pass Yield (%)** | `100 × SUM(First_Pass_Flag) / COUNT(*)` | 100.00% | 90.00% | **84.21%** |
| **Defects per 100 Vehicles** | `100 × SUM(Defect_Count) / SUM(Units_Produced)` | 0.00 | 10.00 | **26.32** |
| **Rework Hours per Vehicle** | `SUM(Rework_Hours) / SUM(Units_Produced)` | 0.00 | 0.15 | **0.39** |
| **Total Vehicles Sold** | `SUM(Units_Sold)` | 13 | 14 | **15** |
| **Gross Revenue (INR)** | `SUM(Gross_Amount)` | 19,050,000 | 21,000,000 | **22,750,000** |
| **Total Discount (INR)** | `SUM(Discount_Amount)` | 571,500 | 624,000 | **691,000** |
| **Net Revenue (INR)** | `SUM(Net_Sales_Amount)` | 18,478,500 | 20,376,000 | **22,059,000** |
| **Average Selling Price (INR)** | `SUM(Net_Sales_Amount) / SUM(Units_Sold)` | 1,421,423.08 | 1,455,428.57 | **1,470,600.00** |
| **Discount Rate (%)** | `100 × SUM(Discount_Amount) / SUM(Gross_Amount)` | 3.00% | 2.97% | **3.04%** |
| **Avg Prod-to-Sale Lead Time** | `AVG(invoice_date − completion_date)` per VIN | 7.38 days | 8.57 days | **9.67 days** |

---

## Quick Start — Option A: Zero-Cost Local Runner (No Cloud Required)

Requires **Python 3.10+**.

```bash
# 1. Build the Gold Star Schema (Day 1 -> Day 2 -> Day 3 CDC) in SQLite
python scripts/local_pipeline_runner.py

#    Optional: use soft-delete mode instead of physical deletes
python scripts/local_pipeline_runner.py --delete-mode soft

# 2. (Optional) Launch the interactive Streamlit Dashboard
pip install -r streamlit/requirements.txt
streamlit run streamlit/app.py
```

If you set `OPENAI_API_KEY` in `.env`, you can also enable live LLM enrichment, RAG chat, and Text-to-SQL locally:

```bash
cp .env.example .env
python ai/enrich_quality_notes.py
python ai/text_to_sql.py "Show net revenue and units sold by dealer region"
python ai/rag_chat.py "Which production orders had paint defects?"
```

---

## Quick Start — Option B: Full Cloud Stack (AWS S3 + Snowflake + dbt + Airflow + OpenAI)

### 1. Upload Raw Files to AWS S3
```bash
cp .env.example .env   # fill in AWS_*, S3_BUCKET_NAME, SNOWFLAKE_*, OPENAI_API_KEY
pip install -r streamlit/requirements.txt
python scripts/generate_quality_inspections_json.py
python scripts/upload_to_s3.py --batch ALL
```

### 2. Provision Snowflake Warehouse & Keyless S3 Integration
Run the SQL scripts in order inside a Snowflake Worksheet:
1. [`snowflake/01_setup.sql`](snowflake/01_setup.sql) — Creates `ABC_MOTORS_WH`, `ABC_MOTORS_DB`, medallion schemas, and `ABC_MOTORS_READONLY`.
2. [`snowflake/02_storage_integration.sql`](snowflake/02_storage_integration.sql) — Creates `ABC_MOTORS_S3_INT`. Copy `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` into [`aws/iam/snowflake_trust_policy.json`](aws/iam/snowflake_trust_policy.json), and attach [`aws/iam/s3_access_policy.json`](aws/iam/s3_access_policy.json) to your IAM role.
3. [`snowflake/03_stage_and_formats.sql`](snowflake/03_stage_and_formats.sql) — Creates CSV/JSON formats and external stage `ABC_MOTORS_S3_STAGE`.
4. [`snowflake/04_raw_tables.sql`](snowflake/04_raw_tables.sql) — Creates Bronze `RAW`, `AUDIT`, and `AI` tables.
5. [`snowflake/05_copy_into.sql`](snowflake/05_copy_into.sql) — Loads Day 1, Day 2, and Day 3 files idempotently.

### 3. Run the dbt Medallion Pipeline (Step-by-Step Incremental Demo)
```bash
cd abc_motors
cp profiles.yml.example profiles.yml
dbt deps --profiles-dir .
dbt seed --profiles-dir .

# Step through Day 1 -> Day 2 -> Day 3 incrementally:
dbt run  --profiles-dir . --vars '{"active_batch": "DAY1"}'
dbt run  --profiles-dir . --vars '{"active_batch": "DAY2"}'
dbt run  --profiles-dir . --vars '{"active_batch": "DAY3"}'

# Capture SCD Type 2 history & run all quality/reconciliation tests:
dbt snapshot --profiles-dir .
dbt test     --profiles-dir . --vars '{"active_batch": "DAY3"}'
```

Verify everything in Snowflake with [`snowflake/06_reconciliation_queries.sql`](snowflake/06_reconciliation_queries.sql).

### 4. Run Apache Airflow 3 Orchestration (Docker)
```bash
cd airflow
cp example.env .env    # fill in Snowflake, AWS S3, and OpenAI credentials
docker compose up --build -d
```
- Open the Airflow UI at `http://localhost:8080` (default login: `admin` / `admin`).
- Unpause and trigger **`abc_motors_batch_pipeline`**.

### 5. Run the AI Layer & Streamlit Dashboard
```bash
python ai/enrich_quality_notes.py
streamlit run streamlit/app.py
```
Select **Snowflake Warehouse** in the sidebar to query live `MARTS`, `ANALYTICS`, `AUDIT`, and `AI` tables.

---

## Operational Design & Best Practices
- **Idempotency:** Snowflake `COPY INTO` tracks loaded files; dbt uses deterministic `HASH()` surrogate keys, `_change_timestamp` watermarks, and `incremental_strategy='merge'`.
- **Schema Evolution:** Raw JSON quality inspections land in a Snowflake `VARIANT` column; CSV ingestion uses `ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE`.
- **Late-Arriving Dimensions:** Unknown surrogate keys (`-1`) preserve every valid fact row until dimension backfills arrive.
- **Security & Guardrails:** Keyless IAM role assumption for S3-to-Snowflake; Text-to-SQL uses a `SELECT`/`WITH`-only regex validator paired with the least-privilege `ABC_MOTORS_READONLY` Snowflake role.
#   H c l t e c h _ h a c k a t h o n _ w e b C o d e r s  
 