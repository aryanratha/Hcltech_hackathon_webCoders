-- =============================================================================
-- ABC Motors | Cloud Data Engineering Platform
-- Script 04: Bronze Layer (RAW) + Audit & AI Tables DDL
-- =============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE ABC_MOTORS_WH;
USE DATABASE ABC_MOTORS_DB;

-- -----------------------------------------------------------------------------
-- Reference / Master Data (Day 1 Batch)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TABLE RAW.CALENDAR (
    date_key            NUMBER(8,0),
    full_date           VARCHAR,
    day                 NUMBER(2,0),
    month               NUMBER(2,0),
    quarter             NUMBER(1,0),
    year                NUMBER(4,0),
    week                NUMBER(2,0),
    day_name            VARCHAR,
    _batch_id           VARCHAR DEFAULT 'DAY1',
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE RAW.MODEL_CATALOG (
    model_code          VARCHAR,
    model_name          VARCHAR,
    body_type           VARCHAR,
    engine_type         VARCHAR,
    fuel_type           VARCHAR,
    _batch_id           VARCHAR DEFAULT 'DAY1',
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE RAW.PLANT_MASTER (
    plant_code          VARCHAR,
    plant_name          VARCHAR,
    city                VARCHAR,
    state               VARCHAR,
    country             VARCHAR,
    daily_capacity_units VARCHAR,
    _batch_id           VARCHAR DEFAULT 'DAY1',
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE RAW.DEALER_MASTER (
    dealer_code         VARCHAR,
    dealer_name         VARCHAR,
    region              VARCHAR,
    city                VARCHAR,
    state               VARCHAR,
    _batch_id           VARCHAR DEFAULT 'DAY1',
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE RAW.VEHICLE_MASTER (
    vin                 VARCHAR,
    model_code          VARCHAR,
    variant             VARCHAR,
    engine_type         VARCHAR,
    fuel_type           VARCHAR,
    model_year          VARCHAR,
    _batch_id           VARCHAR DEFAULT 'DAY1',
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- -----------------------------------------------------------------------------
-- Transactional Sources (Day 1 Full / CDC Snapshot)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TABLE RAW.PRODUCTION_ORDERS_CDC (
    production_order_id VARCHAR,
    vin                 VARCHAR,
    plant_code          VARCHAR,
    planned_start       VARCHAR,
    planned_completion  VARCHAR,
    actual_start        VARCHAR,
    actual_completion   VARCHAR,
    status              VARCHAR,
    units_produced      VARCHAR,
    standard_hours      VARCHAR,
    actual_hours        VARCHAR,
    _batch_id           VARCHAR DEFAULT 'DAY1',
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE RAW.DEALER_SALES (
    invoice_id          VARCHAR,
    invoice_line_no     VARCHAR,
    vin                 VARCHAR,
    dealer_code         VARCHAR,
    invoice_date        VARCHAR,
    quantity            VARCHAR,
    gross_sales_amount  VARCHAR,
    discount_amount     VARCHAR,
    net_sales_amount    VARCHAR,
    currency            VARCHAR,
    _batch_id           VARCHAR DEFAULT 'DAY1',
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Quality Inspection JSON (raw VARIANT preserves full schema evolution)
CREATE OR REPLACE TABLE RAW.QUALITY_INSPECTIONS (
    raw_payload         VARIANT,
    _batch_id           VARCHAR DEFAULT 'DAY1',
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- -----------------------------------------------------------------------------
-- Incremental CDC Fact Extracts (Day 2, Day 3, and future daily batches)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TABLE RAW.PRODUCTION_INCREMENTAL_CDC (
    batch_id            VARCHAR,
    change_timestamp    VARCHAR,
    operation           VARCHAR,
    production_order_id VARCHAR,
    vin                 VARCHAR,
    plant_code          VARCHAR,
    completion_date     VARCHAR,
    units_produced      VARCHAR,
    actual_hours        VARCHAR,
    rework_hours        VARCHAR,
    defect_count        VARCHAR,
    primary_defect_code VARCHAR,
    first_pass_flag     VARCHAR,
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE RAW.SALES_INCREMENTAL_CDC (
    batch_id            VARCHAR,
    change_timestamp    VARCHAR,
    operation           VARCHAR,
    invoice_id          VARCHAR,
    invoice_line_no     VARCHAR,
    vin                 VARCHAR,
    dealer_code         VARCHAR,
    invoice_date        VARCHAR,
    units_sold          VARCHAR,
    gross_amount        VARCHAR,
    discount_amount     VARCHAR,
    net_sales_amount    VARCHAR,
    currency            VARCHAR,
    _source_file        VARCHAR,
    _ingested_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- -----------------------------------------------------------------------------
-- Operational Audit & Watermark Tables
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TABLE AUDIT.BATCH_LOAD_LOG (
    run_id              VARCHAR,
    batch_id            VARCHAR,
    source_table        VARCHAR,
    rows_inserted       NUMBER(12,0),
    rows_updated        NUMBER(12,0),
    rows_deleted        NUMBER(12,0),
    rows_quarantined    NUMBER(12,0),
    status              VARCHAR,
    watermark_ts        TIMESTAMP_NTZ,
    logged_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE AUDIT.RECONCILIATION_LOG (
    recon_id            VARCHAR DEFAULT UUID_STRING(),
    batch_id            VARCHAR,
    entity_name         VARCHAR,
    source_count        NUMBER(12,0),
    silver_valid_count  NUMBER(12,0),
    gold_count          NUMBER(12,0),
    quarantine_count    NUMBER(12,0),
    source_net_amount   NUMBER(18,2),
    gold_net_amount     NUMBER(18,2),
    variance_count      NUMBER(12,0),
    variance_amount     NUMBER(18,2),
    recon_status        VARCHAR,
    checked_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- -----------------------------------------------------------------------------
-- AI Layer Tables (LLM Enrichment & RAG Vector Embeddings)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TABLE AI.QUALITY_INSIGHTS (
    inspection_id       VARCHAR PRIMARY KEY,
    production_order_id VARCHAR,
    vin                 VARCHAR,
    defect_code         VARCHAR,
    defect_category     VARCHAR,
    severity            VARCHAR,
    root_cause_summary  VARCHAR,
    recommended_action  VARCHAR,
    raw_notes           VARCHAR,
    embedding           ARRAY,
    model_used          VARCHAR,
    enriched_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
