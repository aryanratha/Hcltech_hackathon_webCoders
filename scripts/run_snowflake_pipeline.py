"""
ABC Motors | Python Snowflake Medallion Pipeline Runner
Alternative to the dbt CLI for environments where dbt-snowflake is unavailable
(e.g., Python 3.15 before mashumaro compatibility). Runs the full Bronze -> Silver
-> Quarantine -> Gold (EXACTLY 5 dims + 2 facts) -> KPIs -> Reconciliation -> Audit
pipeline directly in Snowflake using snowflake-connector-python.

Usage:
    python scripts/run_snowflake_pipeline.py
"""

from __future__ import annotations

import csv
import os
from pathlib import Path

import snowflake.connector
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


def connect_snowflake() -> snowflake.connector.SnowflakeConnection:
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ABC_MOTORS_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "ABC_MOTORS_DB"),
        schema="RAW",
    )


def load_internal_stage_and_bronze(conn, cur) -> None:
    print("=== 1. Ensuring Bronze DDL, file formats & internal stage ===")
    sql04 = (PROJECT_ROOT / "snowflake" / "04_raw_tables.sql").read_text(encoding="utf-8")
    for _ in conn.execute_string(sql04):
        pass

    cur.execute(
        """
        CREATE OR REPLACE FILE FORMAT RAW.CSV_STD_FORMAT
            TYPE = 'CSV' FIELD_DELIMITER = ',' SKIP_HEADER = 1
            FIELD_OPTIONALLY_ENCLOSED_BY = '"' EMPTY_FIELD_AS_NULL = TRUE
            NULL_IF = ('', 'NULL', 'null', 'NA') TRIM_SPACE = TRUE
            ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
        """
    )
    cur.execute(
        """
        CREATE OR REPLACE FILE FORMAT RAW.JSON_STD_FORMAT
            TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE IGNORE_UTF8_ERRORS = TRUE
        """
    )
    cur.execute("CREATE OR REPLACE STAGE RAW.ABC_MOTORS_INTERNAL_STAGE FILE_FORMAT = RAW.CSV_STD_FORMAT")

    base = (PROJECT_ROOT / "data" / "raw").resolve()
    uploads = [
        ("day1/calendar.csv", "day1"),
        ("day1/model_catalog.csv", "day1"),
        ("day1/plant_master.csv", "day1"),
        ("day1/dealer_master.csv", "day1"),
        ("day1/vehicle_master.csv", "day1"),
        ("day1/production_orders_cdc.csv", "day1"),
        ("day1/dealer_sales.csv", "day1"),
        ("day1/quality_inspections_synthetic.json", "day1"),
        ("day2/fact_production_day2_incremental.csv", "day2"),
        ("day2/fact_sales_day2_incremental.csv", "day2"),
        ("day3/fact_production_day3_incremental.csv", "day3"),
        ("day3/fact_sales_day3_incremental.csv", "day3"),
    ]
    for rel, prefix in uploads:
        fp = (base / rel).as_posix()
        cur.execute(
            f"PUT 'file://{fp}' @RAW.ABC_MOTORS_INTERNAL_STAGE/{prefix}/ AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
        )

    copies = [
        "COPY INTO RAW.CALENDAR (date_key, full_date, day, month, quarter, year, week, day_name, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, $7, $8, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day1/calendar.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.MODEL_CATALOG (model_code, model_name, body_type, engine_type, fuel_type, _source_file) FROM (SELECT $1, $2, $3, $4, $5, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day1/model_catalog.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.PLANT_MASTER (plant_code, plant_name, city, state, country, daily_capacity_units, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day1/plant_master.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.DEALER_MASTER (dealer_code, dealer_name, region, city, state, _source_file) FROM (SELECT $1, $2, $3, $4, $5, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day1/dealer_master.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.VEHICLE_MASTER (vin, model_code, variant, engine_type, fuel_type, model_year, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day1/vehicle_master.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.PRODUCTION_ORDERS_CDC (production_order_id, vin, plant_code, planned_start, planned_completion, actual_start, actual_completion, status, units_produced, standard_hours, actual_hours, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day1/production_orders_cdc.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.DEALER_SALES (invoice_id, invoice_line_no, vin, dealer_code, invoice_date, quantity, gross_sales_amount, discount_amount, net_sales_amount, currency, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day1/dealer_sales.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.QUALITY_INSPECTIONS (raw_payload, _source_file) FROM (SELECT $1, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day1/quality_inspections_synthetic.json) FILE_FORMAT=(FORMAT_NAME=RAW.JSON_STD_FORMAT)",
        "COPY INTO RAW.PRODUCTION_INCREMENTAL_CDC (batch_id, change_timestamp, operation, production_order_id, vin, plant_code, completion_date, units_produced, actual_hours, rework_hours, defect_count, primary_defect_code, first_pass_flag, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day2/fact_production_day2_incremental.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.SALES_INCREMENTAL_CDC (batch_id, change_timestamp, operation, invoice_id, invoice_line_no, vin, dealer_code, invoice_date, units_sold, gross_amount, discount_amount, net_sales_amount, currency, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day2/fact_sales_day2_incremental.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.PRODUCTION_INCREMENTAL_CDC (batch_id, change_timestamp, operation, production_order_id, vin, plant_code, completion_date, units_produced, actual_hours, rework_hours, defect_count, primary_defect_code, first_pass_flag, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day3/fact_production_day3_incremental.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
        "COPY INTO RAW.SALES_INCREMENTAL_CDC (batch_id, change_timestamp, operation, invoice_id, invoice_line_no, vin, dealer_code, invoice_date, units_sold, gross_amount, discount_amount, net_sales_amount, currency, _source_file) FROM (SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, METADATA$FILENAME FROM @RAW.ABC_MOTORS_INTERNAL_STAGE/day3/fact_sales_day3_incremental.csv) FILE_FORMAT=(FORMAT_NAME=RAW.CSV_STD_FORMAT)",
    ]
    for q in copies:
        cur.execute(q)


def build_medallion(cur) -> None:
    print("=== 2. Loading reference seeds ===")
    cur.execute(
        "CREATE OR REPLACE TABLE STAGING.DEFECT_CATALOG (defect_code VARCHAR, defect_category VARCHAR, severity VARCHAR, defect_description VARCHAR)"
    )
    with (PROJECT_ROOT / "abc_motors/seeds/defect_catalog.csv").open(newline="", encoding="utf-8") as fh:
        rows = [(r["defect_code"], r["defect_category"], r["severity"], r["defect_description"]) for r in csv.DictReader(fh)]
    cur.executemany("INSERT INTO STAGING.DEFECT_CATALOG VALUES (%s,%s,%s,%s)", rows)

    cur.execute(
        "CREATE OR REPLACE TABLE STAGING.FX_RATES (source_currency VARCHAR, target_currency VARCHAR, fx_rate FLOAT, effective_date VARCHAR, policy_note VARCHAR)"
    )
    with (PROJECT_ROOT / "abc_motors/seeds/fx_rates.csv").open(newline="", encoding="utf-8") as fh:
        rows = [(r["source_currency"], r["target_currency"], float(r["fx_rate"]), r["effective_date"], r["policy_note"]) for r in csv.DictReader(fh)]
    cur.executemany("INSERT INTO STAGING.FX_RATES VALUES (%s,%s,%s,%s,%s)", rows)

    print("=== 3. Building Silver (STAGING) views ===")
    stmts = [
        """
        CREATE OR REPLACE VIEW STAGING.STG_CALENDAR AS
        SELECT date_key, full_date, day, month, quarter, year, week, day_name
        FROM (
            SELECT
                TRY_TO_NUMBER(TO_VARCHAR(date_key)) AS date_key,
                TRY_TO_DATE(TO_VARCHAR(full_date)) AS full_date,
                TRY_TO_NUMBER(TO_VARCHAR(day)) AS day,
                TRY_TO_NUMBER(TO_VARCHAR(month)) AS month,
                TRY_TO_NUMBER(TO_VARCHAR(quarter)) AS quarter,
                TRY_TO_NUMBER(TO_VARCHAR(year)) AS year,
                TRY_TO_NUMBER(TO_VARCHAR(week)) AS week,
                TRIM(day_name) AS day_name,
                ROW_NUMBER() OVER (PARTITION BY TRY_TO_NUMBER(TO_VARCHAR(date_key)) ORDER BY _ingested_at DESC) AS rn
            FROM RAW.CALENDAR
            WHERE date_key IS NOT NULL AND TRY_TO_DATE(TO_VARCHAR(full_date)) IS NOT NULL
        ) WHERE rn = 1
        """,
        """
        CREATE OR REPLACE VIEW STAGING.STG_MODEL_CATALOG AS
        SELECT model_code, model_name, body_type, engine_type, fuel_type
        FROM (
            SELECT UPPER(TRIM(model_code)) AS model_code, TRIM(model_name) AS model_name,
                   TRIM(body_type) AS body_type, TRIM(engine_type) AS engine_type, TRIM(fuel_type) AS fuel_type,
                   ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(model_code)) ORDER BY _ingested_at DESC) AS rn
            FROM RAW.MODEL_CATALOG WHERE NULLIF(TRIM(model_code), '') IS NOT NULL
        ) WHERE rn = 1
        """,
        """
        CREATE OR REPLACE VIEW STAGING.STG_PLANT_MASTER AS
        SELECT plant_code, plant_name, city, state, country, capacity
        FROM (
            SELECT UPPER(TRIM(plant_code)) AS plant_code, TRIM(plant_name) AS plant_name,
                   TRIM(city) AS city, TRIM(state) AS state, TRIM(country) AS country,
                   TRY_TO_NUMBER(daily_capacity_units) AS capacity,
                   ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(plant_code)) ORDER BY _ingested_at DESC) AS rn
            FROM RAW.PLANT_MASTER WHERE NULLIF(TRIM(plant_code), '') IS NOT NULL
        ) WHERE rn = 1
        """,
        """
        CREATE OR REPLACE VIEW STAGING.STG_DEALER_MASTER AS
        SELECT dealer_code, dealer_name, region, city, state
        FROM (
            SELECT UPPER(TRIM(dealer_code)) AS dealer_code, TRIM(dealer_name) AS dealer_name,
                   TRIM(region) AS region, TRIM(city) AS city, TRIM(state) AS state,
                   ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(dealer_code)) ORDER BY _ingested_at DESC) AS rn
            FROM RAW.DEALER_MASTER WHERE NULLIF(TRIM(dealer_code), '') IS NOT NULL
        ) WHERE rn = 1
        """,
        """
        CREATE OR REPLACE VIEW STAGING.STG_VEHICLE_MASTER AS
        SELECT vin, model_code, variant, engine_type, fuel_type, model_year
        FROM (
            SELECT UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', '')) AS vin,
                   UPPER(TRIM(model_code)) AS model_code, TRIM(variant) AS variant,
                   TRIM(engine_type) AS engine_type, TRIM(fuel_type) AS fuel_type,
                   TRY_TO_NUMBER(model_year) AS model_year,
                   ROW_NUMBER() OVER (PARTITION BY UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', '')) ORDER BY _ingested_at DESC) AS rn
            FROM RAW.VEHICLE_MASTER
            WHERE LENGTH(UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', ''))) = 17
        ) WHERE rn = 1
        """,
        """
        CREATE OR REPLACE VIEW STAGING.STG_QUALITY_INSPECTIONS AS
        WITH flat AS (
            SELECT UPPER(TRIM(raw_payload:production_order_id::STRING)) AS production_order_id,
                   UPPER(REGEXP_REPLACE(TRIM(COALESCE(raw_payload:vin::STRING, '')), '\\\\s+', '')) AS vin,
                   UPPER(COALESCE(NULLIF(TRIM(raw_payload:defect_code::STRING), ''), 'NONE')) AS defect_code,
                   COALESCE(TRY_TO_NUMBER(raw_payload:defect_count::STRING), 0) AS defect_count,
                   COALESCE(TRY_TO_DOUBLE(raw_payload:rework_hours::STRING), 0.0) AS rework_hours,
                   TRY_TO_TIMESTAMP_NTZ(raw_payload:inspection_timestamp::STRING) AS inspection_timestamp
            FROM RAW.QUALITY_INSPECTIONS
            WHERE LENGTH(UPPER(REGEXP_REPLACE(TRIM(COALESCE(raw_payload:vin::STRING, '')), '\\\\s+', ''))) = 17
        ),
        ranked AS (
            SELECT production_order_id, vin, defect_code AS primary_defect_code,
                   ROW_NUMBER() OVER (PARTITION BY production_order_id, vin ORDER BY defect_count DESC, rework_hours DESC, inspection_timestamp DESC) AS rn
            FROM flat
        ),
        agg AS (
            SELECT production_order_id, vin, SUM(defect_count) AS defect_count, SUM(rework_hours) AS rework_hours,
                   CASE WHEN SUM(rework_hours) = 0 AND SUM(defect_count) = 0 THEN 1 ELSE 0 END AS first_pass_flag
            FROM flat GROUP BY 1, 2
        )
        SELECT a.production_order_id, a.vin, a.defect_count, a.rework_hours,
               COALESCE(r.primary_defect_code, 'NONE') AS primary_defect_code, a.first_pass_flag
        FROM agg a LEFT JOIN ranked r ON a.production_order_id = r.production_order_id AND a.vin = r.vin AND r.rn = 1
        """,
        """
        CREATE OR REPLACE VIEW STAGING.STG_PRODUCTION_ORDERS_CDC AS
        WITH day1 AS (
            SELECT 'DAY1' AS batch_id, COALESCE(TRY_TO_TIMESTAMP_NTZ(p.actual_completion), p._ingested_at) AS change_timestamp,
                   'INSERT' AS operation, UPPER(TRIM(p.production_order_id)) AS production_order_id,
                   UPPER(REGEXP_REPLACE(TRIM(COALESCE(p.vin, '')), '\\\\s+', '')) AS vin,
                   UPPER(TRIM(p.plant_code)) AS plant_code, TRY_TO_TIMESTAMP_NTZ(p.actual_start) AS actual_start,
                   TRY_TO_TIMESTAMP_NTZ(p.actual_completion) AS actual_completion, TRY_TO_DATE(p.actual_completion) AS completion_date,
                   TRY_TO_NUMBER(p.units_produced) AS units_produced, TRY_TO_DOUBLE(p.standard_hours) AS standard_hours,
                   TRY_TO_DOUBLE(p.actual_hours) AS actual_hours, 0.0 AS rework_hours, 0 AS defect_count,
                   'NONE' AS primary_defect_code, 1 AS first_pass_flag, FALSE AS is_deleted, p._ingested_at
            FROM RAW.PRODUCTION_ORDERS_CDC p
            WHERE UPPER(TRIM(p.status)) = 'COMPLETED'
              AND LENGTH(UPPER(REGEXP_REPLACE(TRIM(COALESCE(p.vin, '')), '\\\\s+', ''))) = 17
        ),
        inc AS (
            SELECT UPPER(TRIM(batch_id)) AS batch_id, TRY_TO_TIMESTAMP_NTZ(change_timestamp) AS change_timestamp,
                   UPPER(TRIM(operation)) AS operation, UPPER(TRIM(production_order_id)) AS production_order_id,
                   UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', '')) AS vin,
                   UPPER(TRIM(plant_code)) AS plant_code, CAST(NULL AS TIMESTAMP_NTZ) AS actual_start,
                   CAST(NULL AS TIMESTAMP_NTZ) AS actual_completion, TRY_TO_DATE(completion_date) AS completion_date,
                   TRY_TO_NUMBER(units_produced) AS units_produced, CAST(NULL AS DOUBLE) AS standard_hours,
                   TRY_TO_DOUBLE(actual_hours) AS actual_hours, COALESCE(TRY_TO_DOUBLE(rework_hours), 0.0) AS rework_hours,
                   COALESCE(TRY_TO_NUMBER(defect_count), 0) AS defect_count,
                   UPPER(COALESCE(NULLIF(TRIM(primary_defect_code), ''), 'NONE')) AS primary_defect_code,
                   COALESCE(TRY_TO_NUMBER(first_pass_flag), 0) AS first_pass_flag,
                   IFF(UPPER(TRIM(operation)) = 'DELETE', TRUE, FALSE) AS is_deleted, _ingested_at
            FROM RAW.PRODUCTION_INCREMENTAL_CDC
            WHERE UPPER(TRIM(operation)) IN ('INSERT', 'UPDATE', 'DELETE')
              AND LENGTH(UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', ''))) = 17
        ),
        dedup AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY production_order_id, vin ORDER BY change_timestamp DESC, _ingested_at DESC) AS rn
            FROM (SELECT * FROM day1 UNION ALL SELECT * FROM inc)
        )
        SELECT production_order_id, vin, plant_code, completion_date, units_produced, standard_hours, actual_hours,
               rework_hours, defect_count, primary_defect_code, first_pass_flag,
               IFF(actual_start IS NOT NULL AND actual_completion IS NOT NULL, DATEDIFF('minute', actual_start, actual_completion)/60.0, NULL) AS cycle_time_hours,
               operation AS last_operation, is_deleted, batch_id AS _batch_id, change_timestamp AS _change_timestamp
        FROM dedup WHERE rn = 1
        """,
        """
        CREATE OR REPLACE VIEW STAGING.STG_DEALER_SALES AS
        WITH day1 AS (
            SELECT 'DAY1' AS batch_id, COALESCE(TRY_TO_TIMESTAMP_NTZ(invoice_date), _ingested_at) AS change_timestamp,
                   'INSERT' AS operation, UPPER(TRIM(invoice_id)) AS invoice_id, TRY_TO_NUMBER(invoice_line_no) AS invoice_line_no,
                   UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', '')) AS vin,
                   UPPER(TRIM(dealer_code)) AS dealer_code, TRY_TO_DATE(invoice_date) AS invoice_date,
                   TRY_TO_NUMBER(quantity) AS units_sold, TRY_TO_DECIMAL(gross_sales_amount, 18, 2) AS gross_amount,
                   TRY_TO_DECIMAL(discount_amount, 18, 2) AS discount_amount, TRY_TO_DECIMAL(net_sales_amount, 18, 2) AS net_sales_amount,
                   UPPER(COALESCE(NULLIF(TRIM(currency), ''), 'INR')) AS currency, FALSE AS is_deleted, _ingested_at
            FROM RAW.DEALER_SALES
            WHERE LENGTH(UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', ''))) = 17
        ),
        inc AS (
            SELECT UPPER(TRIM(batch_id)) AS batch_id, TRY_TO_TIMESTAMP_NTZ(change_timestamp) AS change_timestamp,
                   UPPER(TRIM(operation)) AS operation, UPPER(TRIM(invoice_id)) AS invoice_id, TRY_TO_NUMBER(invoice_line_no) AS invoice_line_no,
                   UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', '')) AS vin,
                   UPPER(TRIM(dealer_code)) AS dealer_code, TRY_TO_DATE(invoice_date) AS invoice_date,
                   TRY_TO_NUMBER(units_sold) AS units_sold, TRY_TO_DECIMAL(gross_amount, 18, 2) AS gross_amount,
                   TRY_TO_DECIMAL(discount_amount, 18, 2) AS discount_amount, TRY_TO_DECIMAL(net_sales_amount, 18, 2) AS net_sales_amount,
                   UPPER(COALESCE(NULLIF(TRIM(currency), ''), 'INR')) AS currency,
                   IFF(UPPER(TRIM(operation)) = 'DELETE', TRUE, FALSE) AS is_deleted, _ingested_at
            FROM RAW.SALES_INCREMENTAL_CDC
            WHERE UPPER(TRIM(operation)) IN ('INSERT', 'UPDATE', 'DELETE')
              AND LENGTH(UPPER(REGEXP_REPLACE(TRIM(COALESCE(vin, '')), '\\\\s+', ''))) = 17
        ),
        dedup AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY invoice_id, invoice_line_no ORDER BY change_timestamp DESC, _ingested_at DESC) AS rn
            FROM (SELECT * FROM day1 UNION ALL SELECT * FROM inc)
        )
        SELECT d.invoice_id, d.invoice_line_no, d.vin, d.dealer_code, d.invoice_date, d.units_sold,
               d.gross_amount, d.discount_amount, (d.gross_amount - d.discount_amount) AS net_sales_amount,
               d.currency, 'INR' AS reporting_currency, COALESCE(fx.fx_rate, 1.0) AS fx_rate,
               ROUND((d.gross_amount - d.discount_amount) * COALESCE(fx.fx_rate, 1.0), 2) AS net_sales_amount_inr,
               d.operation AS last_operation, d.is_deleted, d.batch_id AS _batch_id, d.change_timestamp AS _change_timestamp
        FROM dedup d LEFT JOIN STAGING.FX_RATES fx ON d.currency = fx.source_currency AND fx.target_currency = 'INR'
        WHERE d.rn = 1
        """,
        # Gold Star Schema (EXACTLY 5 dims + 2 facts)
        """
        CREATE OR REPLACE TABLE MARTS.DIM_DATE AS
        SELECT -1 AS date_key, CAST('1900-01-01' AS DATE) AS full_date, 1 AS day, 1 AS month, 1 AS quarter, 1900 AS year, 1 AS week, 'Unknown' AS day_name
        UNION ALL SELECT date_key, full_date, day, month, quarter, year, week, day_name FROM STAGING.STG_CALENDAR
        """,
        """
        CREATE OR REPLACE TABLE MARTS.DIM_VEHICLE AS
        SELECT -1 AS vehicle_key, 'UNKNOWN' AS vin, 'UNKNOWN' AS model_code, 'Unknown' AS model_name, 'Unknown' AS body_type, 'Unknown' AS variant, 'Unknown' AS engine_type, 'Unknown' AS fuel_type, 0 AS model_year
        UNION ALL SELECT ABS(HASH(v.vin)), v.vin, v.model_code, COALESCE(m.model_name,'Unknown'), COALESCE(m.body_type,'Unknown'),
               v.variant, COALESCE(v.engine_type,m.engine_type,'Unknown'), COALESCE(v.fuel_type,m.fuel_type,'Unknown'), v.model_year
        FROM STAGING.STG_VEHICLE_MASTER v LEFT JOIN STAGING.STG_MODEL_CATALOG m ON v.model_code = m.model_code
        """,
        """
        CREATE OR REPLACE TABLE MARTS.DIM_PLANT AS
        SELECT -1 AS plant_key, 'UNKNOWN' AS plant_code, 'Unknown Plant' AS plant_name, 'Unknown' AS city, 'Unknown' AS state, 'Unknown' AS country, 0 AS capacity
        UNION ALL SELECT ABS(HASH(plant_code)), plant_code, plant_name, city, state, country, capacity FROM STAGING.STG_PLANT_MASTER
        """,
        """
        CREATE OR REPLACE TABLE MARTS.DIM_DEALER AS
        SELECT -1 AS dealer_key, 'UNKNOWN' AS dealer_code, 'Unknown Dealer' AS dealer_name, 'Unknown' AS region, 'Unknown' AS city, 'Unknown' AS state
        UNION ALL SELECT ABS(HASH(dealer_code)), dealer_code, dealer_name, region, city, state FROM STAGING.STG_DEALER_MASTER
        """,
        """
        CREATE OR REPLACE TABLE MARTS.DIM_DEFECT AS
        SELECT -1 AS defect_key, 'UNKNOWN' AS defect_code, 'Unknown' AS defect_category, 'Unknown' AS severity, 'Late-arriving or unmapped defect code' AS defect_description
        UNION ALL SELECT ABS(HASH(UPPER(TRIM(defect_code)))), UPPER(TRIM(defect_code)), TRIM(defect_category), TRIM(severity), TRIM(defect_description)
        FROM STAGING.DEFECT_CATALOG WHERE UPPER(TRIM(defect_code)) <> 'UNKNOWN'
        """,
        """
        CREATE OR REPLACE TABLE MARTS.FACT_PRODUCTION AS
        SELECT COALESCE(dd.date_key, -1) AS date_key, COALESCE(dv.vehicle_key, -1) AS vehicle_key,
               COALESCE(dp.plant_key, -1) AS plant_key, COALESCE(df.defect_key, -1) AS defect_key,
               s.production_order_id, s.vin, s.completion_date, s.units_produced, s.standard_hours,
               s.actual_hours, s.rework_hours, s.defect_count, s.first_pass_flag, s.cycle_time_hours,
               s.last_operation, s.is_deleted, s._batch_id, s._change_timestamp, CURRENT_TIMESTAMP() AS _loaded_at
        FROM STAGING.STG_PRODUCTION_ORDERS_CDC s
        LEFT JOIN MARTS.DIM_DATE dd ON s.completion_date = dd.full_date
        LEFT JOIN MARTS.DIM_VEHICLE dv ON s.vin = dv.vin
        LEFT JOIN MARTS.DIM_PLANT dp ON s.plant_code = dp.plant_code
        LEFT JOIN MARTS.DIM_DEFECT df ON s.primary_defect_code = df.defect_code
        WHERE s.is_deleted = FALSE
        """,
        """
        CREATE OR REPLACE TABLE MARTS.FACT_SALES AS
        SELECT COALESCE(dd.date_key, -1) AS date_key, COALESCE(dv.vehicle_key, -1) AS vehicle_key,
               COALESCE(dl.dealer_key, -1) AS dealer_key, s.invoice_id, s.invoice_line_no, s.vin,
               s.invoice_date, s.units_sold, s.gross_amount, s.discount_amount, s.net_sales_amount,
               s.currency, s.reporting_currency, s.fx_rate, s.net_sales_amount_inr,
               s.last_operation, s.is_deleted, s._batch_id, s._change_timestamp, CURRENT_TIMESTAMP() AS _loaded_at
        FROM STAGING.STG_DEALER_SALES s
        LEFT JOIN MARTS.DIM_DATE dd ON s.invoice_date = dd.full_date
        LEFT JOIN MARTS.DIM_VEHICLE dv ON s.vin = dv.vin
        LEFT JOIN MARTS.DIM_DEALER dl ON s.dealer_code = dl.dealer_code
        WHERE s.is_deleted = FALSE
        """,
        # ANALYTICS views
        """
        CREATE OR REPLACE VIEW ANALYTICS.KPI_MANUFACTURING_QUALITY AS
        SELECT d.full_date AS completion_date, d.year, d.month, p.plant_code, p.plant_name,
               v.model_code, v.model_name, v.fuel_type, df.defect_code AS primary_defect_code, df.defect_category,
               SUM(f.units_produced) AS production_volume,
               SUM(CASE WHEN f.units_produced > 0 THEN f.actual_hours ELSE 0 END) AS total_actual_hours,
               ROUND(SUM(CASE WHEN f.units_produced > 0 THEN f.actual_hours ELSE 0 END) / NULLIF(SUM(CASE WHEN f.units_produced > 0 THEN f.units_produced ELSE 0 END), 0), 2) AS avg_manufacturing_hours,
               ROUND(100.0 * SUM(f.first_pass_flag) / NULLIF(COUNT(*), 0), 2) AS first_pass_yield_pct,
               SUM(f.defect_count) AS total_defects,
               ROUND(100.0 * SUM(f.defect_count) / NULLIF(SUM(f.units_produced), 0), 2) AS defects_per_100_vehicles,
               SUM(f.rework_hours) AS total_rework_hours,
               ROUND(SUM(f.rework_hours) / NULLIF(SUM(f.units_produced), 0), 2) AS rework_hours_per_vehicle
        FROM MARTS.FACT_PRODUCTION f
        JOIN MARTS.DIM_DATE d ON f.date_key = d.date_key
        JOIN MARTS.DIM_PLANT p ON f.plant_key = p.plant_key
        JOIN MARTS.DIM_VEHICLE v ON f.vehicle_key = v.vehicle_key
        JOIN MARTS.DIM_DEFECT df ON f.defect_key = df.defect_key
        WHERE f.is_deleted = FALSE
        GROUP BY 1,2,3,4,5,6,7,8,9,10
        """,
        """
        CREATE OR REPLACE VIEW ANALYTICS.KPI_SALES_DISTRIBUTION AS
        SELECT d.year, d.month, d.full_date AS invoice_date, v.model_code, v.model_name, v.fuel_type,
               dl.dealer_code, dl.dealer_name, dl.region, f.currency,
               SUM(f.units_sold) AS total_vehicles_sold, SUM(f.gross_amount) AS gross_revenue,
               SUM(f.discount_amount) AS total_discount, SUM(f.net_sales_amount) AS net_revenue,
               SUM(f.net_sales_amount_inr) AS net_revenue_inr,
               ROUND(SUM(CASE WHEN f.units_sold > 0 THEN f.net_sales_amount ELSE 0 END) / NULLIF(SUM(CASE WHEN f.units_sold > 0 THEN f.units_sold ELSE 0 END), 0), 2) AS average_selling_price,
               ROUND(100.0 * SUM(f.discount_amount) / NULLIF(SUM(f.gross_amount), 0), 2) AS discount_rate_pct
        FROM MARTS.FACT_SALES f
        JOIN MARTS.DIM_DATE d ON f.date_key = d.date_key
        JOIN MARTS.DIM_VEHICLE v ON f.vehicle_key = v.vehicle_key
        JOIN MARTS.DIM_DEALER dl ON f.dealer_key = dl.dealer_key
        WHERE f.is_deleted = FALSE
        GROUP BY 1,2,3,4,5,6,7,8,9,10
        """,
        """
        CREATE OR REPLACE VIEW ANALYTICS.KPI_PRODUCTION_TO_SALE_LEAD_TIME AS
        WITH first_sale AS (
            SELECT vin, vehicle_key, dealer_key, invoice_id, invoice_date, net_sales_amount,
                   ROW_NUMBER() OVER (PARTITION BY vin ORDER BY invoice_date ASC, invoice_id ASC) AS rn
            FROM MARTS.FACT_SALES WHERE is_deleted = FALSE AND units_sold > 0
        ),
        latest_prod AS (
            SELECT vin, plant_key, production_order_id, completion_date,
                   ROW_NUMBER() OVER (PARTITION BY vin ORDER BY completion_date DESC, production_order_id DESC) AS rn
            FROM MARTS.FACT_PRODUCTION WHERE is_deleted = FALSE AND units_produced > 0
        )
        SELECT fs.vin, dv.model_name, dp.plant_name, dl.dealer_name, dl.region,
               lp.production_order_id, lp.completion_date, fs.invoice_id, fs.invoice_date,
               DATEDIFF('day', lp.completion_date, fs.invoice_date) AS lead_time_days, fs.net_sales_amount
        FROM first_sale fs
        JOIN latest_prod lp ON fs.vin = lp.vin AND lp.rn = 1
        JOIN MARTS.DIM_VEHICLE dv ON fs.vehicle_key = dv.vehicle_key
        JOIN MARTS.DIM_PLANT dp ON lp.plant_key = dp.plant_key
        JOIN MARTS.DIM_DEALER dl ON fs.dealer_key = dl.dealer_key
        WHERE fs.rn = 1
        """,
        """
        CREATE OR REPLACE VIEW ANALYTICS.RECON_CDC_DAILY AS
        SELECT 'DAY1' AS batch_id, 'FACT_PRODUCTION' AS source_entity, COUNT_IF(UPPER(TRIM(status))='COMPLETED') AS inserted_count, 0 AS updated_count, 0 AS deleted_count FROM RAW.PRODUCTION_ORDERS_CDC
        UNION ALL SELECT UPPER(TRIM(batch_id)), 'FACT_PRODUCTION', COUNT_IF(UPPER(TRIM(operation))='INSERT'), COUNT_IF(UPPER(TRIM(operation))='UPDATE'), COUNT_IF(UPPER(TRIM(operation))='DELETE') FROM RAW.PRODUCTION_INCREMENTAL_CDC GROUP BY 1
        UNION ALL SELECT 'DAY1', 'FACT_SALES', COUNT(*), 0, 0 FROM RAW.DEALER_SALES
        UNION ALL SELECT UPPER(TRIM(batch_id)), 'FACT_SALES', COUNT_IF(UPPER(TRIM(operation))='INSERT'), COUNT_IF(UPPER(TRIM(operation))='UPDATE'), COUNT_IF(UPPER(TRIM(operation))='DELETE') FROM RAW.SALES_INCREMENTAL_CDC GROUP BY 1
        """,
        """
        CREATE OR REPLACE VIEW ANALYTICS.RECON_PRODUCTION AS
        SELECT 'ALL' AS active_batch, s.silver_cnt, g.gold_cnt, (s.silver_cnt - g.gold_cnt) AS count_variance,
               IFF(s.silver_cnt = g.gold_cnt, 'PASS', 'FAIL') AS recon_status
        FROM (SELECT COUNT(*) AS silver_cnt FROM STAGING.STG_PRODUCTION_ORDERS_CDC WHERE is_deleted = FALSE) s
        CROSS JOIN (SELECT COUNT(*) AS gold_cnt FROM MARTS.FACT_PRODUCTION WHERE is_deleted = FALSE) g
        """,
        """
        CREATE OR REPLACE VIEW ANALYTICS.RECON_SALES AS
        SELECT COALESCE(s.invoice_date, g.invoice_date) AS invoice_date, COALESCE(s.currency, g.currency) AS currency,
               COALESCE(s.cnt, 0) AS silver_line_count, COALESCE(g.cnt, 0) AS gold_line_count,
               COALESCE(s.net_amt, 0) AS silver_net_sales_amount, COALESCE(g.net_amt, 0) AS gold_net_sales_amount,
               IFF(COALESCE(s.cnt,0)=COALESCE(g.cnt,0) AND ABS(COALESCE(s.net_amt,0)-COALESCE(g.net_amt,0))<=0.01, 'PASS', 'FAIL') AS recon_status
        FROM (SELECT invoice_date, currency, COUNT(*) AS cnt, SUM(net_sales_amount) AS net_amt FROM STAGING.STG_DEALER_SALES WHERE is_deleted = FALSE GROUP BY 1, 2) s
        FULL OUTER JOIN (SELECT invoice_date, currency, COUNT(*) AS cnt, SUM(net_sales_amount) AS net_amt FROM MARTS.FACT_SALES WHERE is_deleted = FALSE GROUP BY 1, 2) g
          ON s.invoice_date = g.invoice_date AND s.currency = g.currency
        """,
    ]
    for s in stmts:
        cur.execute(s)


def main() -> None:
    conn = connect_snowflake()
    try:
        cur = conn.cursor()
        load_internal_stage_and_bronze(conn, cur)
        build_medallion(cur)
        conn.commit()
        print("Snowflake medallion pipeline completed cleanly.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
