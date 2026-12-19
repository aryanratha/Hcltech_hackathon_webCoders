"""
ABC Motors | End-to-End Batch & CDC Data Engineering DAG
Mirrors the orchestration pattern of darshilparmar/zomato-ai-data-engineering-end-to-end-project.

Flow:
  1. validate_source_files      -> Verify Day 1/2/3 raw files exist & generate synthetic JSON if missing
  2. load_bronze_snowflake      -> Execute idempotent COPY INTO from S3 stage into RAW schema
  3. dbt_deps_and_seed          -> Install dbt packages & load defect_catalog + fx_rates seeds
  4. dbt_run_silver_quarantine  -> Build STAGING views and QUARANTINE tables
  5. dbt_run_gold_marts         -> Build 5 conformed dimensions + 2 incremental MERGE fact tables
  6. dbt_snapshot_scd2          -> Capture SCD Type 2 history for Dim_Plant & Dim_Dealer
  7. dbt_run_kpis_and_recon     -> Refresh ANALYTICS KPI & reconciliation views
  8. dbt_test_data_quality      -> Run schema & singular reconciliation tests
  9. log_reconciliation_audit   -> Persist reconciliation snapshot to AUDIT.RECONCILIATION_LOG
 10. ai_enrich_quality_notes    -> Enrich quality inspection notes with OpenAI & store RAG embeddings
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_ROOT = "/opt/airflow/project"
DBT_DIR = f"{PROJECT_ROOT}/abc_motors"
ACTIVE_BATCH = os.getenv("PIPELINE_BATCH", "ALL")
CDC_DELETE_MODE = os.getenv("CDC_DELETE_MODE", "physical")

default_args = {
    "owner": "abc-motors-data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def validate_and_prepare_sources() -> None:
    """Confirm source CSV files are present and generate synthetic JSON inspections if absent."""
    required = [
        f"{PROJECT_ROOT}/data/raw/day1/calendar.csv",
        f"{PROJECT_ROOT}/data/raw/day1/model_catalog.csv",
        f"{PROJECT_ROOT}/data/raw/day1/plant_master.csv",
        f"{PROJECT_ROOT}/data/raw/day1/dealer_master.csv",
        f"{PROJECT_ROOT}/data/raw/day1/vehicle_master.csv",
        f"{PROJECT_ROOT}/data/raw/day1/production_orders_cdc.csv",
        f"{PROJECT_ROOT}/data/raw/day1/dealer_sales.csv",
    ]
    missing = [p for p in required if not os.path.exists(p)]
    if missing:
        raise FileNotFoundError(f"Missing required Day 1 source files: {missing}")

    json_path = f"{PROJECT_ROOT}/data/raw/day1/quality_inspections_synthetic.json"
    if not os.path.exists(json_path):
        import subprocess
        subprocess.run(
            ["python", f"{PROJECT_ROOT}/scripts/generate_quality_inspections_json.py"],
            check=True,
        )


def load_bronze_to_snowflake() -> None:
    """Execute idempotent Snowflake COPY INTO statements from snowflake/05_copy_into.sql."""
    import snowflake.connector

    sql_path = f"{PROJECT_ROOT}/snowflake/05_copy_into.sql"
    sql_text = open(sql_path, encoding="utf-8").read()

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ABC_MOTORS_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "ABC_MOTORS_DB"),
    )
    try:
        conn.execute_string(sql_text)
    finally:
        conn.close()


def log_reconciliation_audit() -> None:
    """Write current reconciliation metrics into AUDIT.RECONCILIATION_LOG in Snowflake."""
    import snowflake.connector

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ABC_MOTORS_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "ABC_MOTORS_DB"),
    )
    try:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO AUDIT.RECONCILIATION_LOG (
                batch_id, entity_name, source_count, silver_valid_count,
                gold_count, quarantine_count, variance_count, recon_status
            )
            SELECT
                active_batch,
                'FACT_PRODUCTION',
                silver_valid_count,
                silver_valid_count,
                gold_count,
                quarantine_count,
                count_variance,
                recon_status
            FROM ANALYTICS.RECON_PRODUCTION;
            """
        )
        cur.execute(
            """
            INSERT INTO AUDIT.RECONCILIATION_LOG (
                batch_id, entity_name, source_count, silver_valid_count,
                gold_count, source_net_amount, gold_net_amount,
                variance_count, variance_amount, recon_status
            )
            SELECT
                %(batch)s,
                'FACT_SALES',
                SUM(silver_line_count),
                SUM(silver_line_count),
                SUM(gold_line_count),
                SUM(silver_net_sales_amount),
                SUM(gold_net_sales_amount),
                SUM(count_variance),
                SUM(amount_variance),
                CASE WHEN SUM(ABS(count_variance)) = 0
                      AND SUM(ABS(amount_variance)) <= 0.01
                     THEN 'PASS' ELSE 'FAIL' END
            FROM ANALYTICS.RECON_SALES;
            """,
            {"batch": ACTIVE_BATCH},
        )
        conn.commit()
    finally:
        conn.close()


with DAG(
    dag_id="abc_motors_batch_pipeline",
    description="ABC Motors Bronze -> Silver -> Gold -> KPIs -> AI daily batch & CDC pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 15),
    schedule="@daily",
    catchup=False,
    tags=["abc-motors", "medallion", "snowflake", "dbt", "ai"],
) as dag:

    validate_sources = PythonOperator(
        task_id="validate_source_files",
        python_callable=validate_and_prepare_sources,
    )

    upload_to_s3 = BashOperator(
        task_id="upload_to_s3",
        bash_command=(
            f"python {PROJECT_ROOT}/scripts/upload_to_s3.py --batch {ACTIVE_BATCH}"
        ),
    )

    load_bronze = PythonOperator(
        task_id="load_bronze_snowflake",
        python_callable=load_bronze_to_snowflake,
    )

    dbt_deps_and_seed = BashOperator(
        task_id="dbt_deps_and_seed",
        bash_command=(
            f"cd {DBT_DIR} && dbt deps --profiles-dir . && dbt seed --profiles-dir ."
        ),
    )

    dbt_vars = f'{{"active_batch": "{ACTIVE_BATCH}", "cdc_delete_mode": "{CDC_DELETE_MODE}"}}'

    dbt_silver_quarantine = BashOperator(
        task_id="dbt_run_silver_and_quarantine",
        bash_command=(
            f"cd {DBT_DIR} && dbt run --profiles-dir . "
            f"--select staging quarantine --vars '{dbt_vars}'"
        ),
    )

    dbt_gold_marts = BashOperator(
        task_id="dbt_run_gold_marts",
        bash_command=(
            f"cd {DBT_DIR} && dbt run --profiles-dir . "
            f"--select marts --vars '{dbt_vars}'"
        ),
    )

    dbt_snapshots = BashOperator(
        task_id="dbt_snapshot_scd2",
        bash_command=f"cd {DBT_DIR} && dbt snapshot --profiles-dir .",
    )

    dbt_kpis_recon = BashOperator(
        task_id="dbt_run_kpis_and_recon",
        bash_command=(
            f"cd {DBT_DIR} && dbt run --profiles-dir . "
            f"--select kpis --vars '{dbt_vars}'"
        ),
    )

    dbt_tests = BashOperator(
        task_id="dbt_test_data_quality",
        bash_command=(
            f"cd {DBT_DIR} && dbt test --profiles-dir . --vars '{dbt_vars}'"
        ),
    )

    recon_audit = PythonOperator(
        task_id="log_reconciliation_audit",
        python_callable=log_reconciliation_audit,
    )

    ai_enrich = BashOperator(
        task_id="ai_enrich_quality_notes",
        bash_command=f"python {PROJECT_ROOT}/ai/enrich_quality_notes.py",
    )

    (
        validate_sources
        >> upload_to_s3
        >> load_bronze
        >> dbt_deps_and_seed
        >> dbt_silver_quarantine
        >> dbt_gold_marts
        >> dbt_snapshots
        >> dbt_kpis_recon
        >> dbt_tests
        >> recon_audit
        >> ai_enrich
    )
