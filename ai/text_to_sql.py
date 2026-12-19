"""
ABC Motors | Natural Language Text-to-SQL Engine
Mirrors ai/text_to_sql.py from darshilparmar/zomato-ai-data-engineering-end-to-end-project.

Enforces a strict SELECT-only SQL guardrail before executing queries against either
Snowflake (using least-privilege ABC_MOTORS_READONLY role) or the local SQLite warehouse.
"""

from __future__ import annotations

import os
import re
import sqlite3
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOCAL_DB = PROJECT_ROOT / "local_warehouse" / "abc_motors.db"
CHAT_MODEL = os.getenv("OPENAI_CHAT_MODEL", "gpt-4o-mini")

FORBIDDEN_KEYWORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|MERGE|GRANT|REVOKE|COPY|PUT|REMOVE|EXEC|CALL)\b",
    re.IGNORECASE,
)

SCHEMA_CONTEXT = """
ABC Motors Gold Star Schema (EXACTLY 5 dimensions + 2 fact tables):

1. dim_date (date_key PK, full_date, day, month, quarter, year, week, day_name)
2. dim_vehicle (vehicle_key PK, vin, model_code, model_name, body_type, variant, engine_type, fuel_type, model_year)
3. dim_plant (plant_key PK, plant_code, plant_name, city, state, country, capacity)
4. dim_dealer (dealer_key PK, dealer_code, dealer_name, region, city, state)
5. dim_defect (defect_key PK, defect_code, defect_category, severity, defect_description)
   - defect_code = 'NONE' means No Defect; defect_key = -1 is Unknown fallback

6. fact_production (date_key FK, vehicle_key FK, plant_key FK, defect_key FK,
                    production_order_id, vin, completion_date, units_produced,
                    actual_hours, rework_hours, defect_count, first_pass_flag, is_deleted)
7. fact_sales (date_key FK, vehicle_key FK, dealer_key FK,
               invoice_id, invoice_line_no, vin, invoice_date, units_sold,
               gross_amount, discount_amount, net_sales_amount, currency, is_deleted)

KPI Definitions:
- Production Volume = SUM(units_produced)
- Avg Mfg Hours = SUM(actual_hours) / SUM(units_produced) excluding zero-unit rows
- First-Pass Yield (%) = 100.0 * SUM(first_pass_flag) / COUNT(*)
- Defects per 100 Vehicles = 100.0 * SUM(defect_count) / SUM(units_produced)
- Rework Hours per Vehicle = SUM(rework_hours) / SUM(units_produced)
- Net Revenue = SUM(net_sales_amount)
- Average Selling Price = SUM(net_sales_amount) / SUM(units_sold) for positive sales
- Discount Rate (%) = 100.0 * SUM(discount_amount) / SUM(gross_amount)
"""


def validate_select_only(sql: str) -> str:
    """Reject any non-SELECT or multi-statement SQL to prevent mutations."""
    cleaned = sql.strip().strip("`").strip()
    if cleaned.lower().startswith("sql\n"):
        cleaned = cleaned[4:].strip()
    cleaned_no_semi = cleaned.rstrip(";").strip()
    if ";" in cleaned_no_semi:
        raise ValueError("Multi-statement SQL is blocked by the SELECT-only guardrail.")
    if not re.match(r"^(SELECT|WITH)\b", cleaned_no_semi, re.IGNORECASE):
        raise ValueError("Only SELECT / WITH read-only queries are permitted.")
    if FORBIDDEN_KEYWORDS.search(cleaned_no_semi):
        raise ValueError("Mutating or DDL SQL keyword detected and blocked.")
    return cleaned_no_semi


def generate_sql(question: str, dialect: str = "snowflake") -> str:
    """Translate a natural-language question into a safe SELECT query."""
    from openai import OpenAI

    client = OpenAI(api_key=os.environ["OPENAI_API_KEY"])
    prefix = "Use MARTS.<table> table names for Snowflake SQL." if dialect == "snowflake" else "Use bare table names (e.g. fact_sales, dim_dealer) for SQLite SQL."

    resp = client.chat.completions.create(
        model=CHAT_MODEL,
        temperature=0,
        messages=[
            {
                "role": "system",
                "content": (
                    f"You are an expert SQL analyst. Return ONLY a single valid {dialect.upper()} "
                    f"SELECT query with no markdown fences and no explanation.\n{prefix}\n"
                    f"Always exclude unknown rows (key <> -1) when grouping by dimensions.\n"
                    f"{SCHEMA_CONTEXT}"
                ),
            },
            {"role": "user", "content": question},
        ],
    )
    raw_sql = resp.choices[0].message.content.strip()
    return validate_select_only(raw_sql)


def run_text_to_sql(question: str, use_snowflake: bool = False) -> tuple[str, list[str], list[tuple[Any, ...]]]:
    """Generate and safely execute a Text-to-SQL query."""
    dialect = "snowflake" if use_snowflake else "sqlite"
    sql = generate_sql(question, dialect=dialect)

    if use_snowflake:
        import snowflake.connector

        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            role=os.getenv("SNOWFLAKE_ROLE", "ABC_MOTORS_READONLY"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ABC_MOTORS_WH"),
            database=os.getenv("SNOWFLAKE_DATABASE", "ABC_MOTORS_DB"),
            schema="MARTS",
        )
        try:
            cur = conn.cursor()
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return sql, cols, cur.fetchall()
        finally:
            conn.close()

    if not LOCAL_DB.exists():
        raise FileNotFoundError(
            f"{LOCAL_DB} not found. Run `python scripts/local_pipeline_runner.py` first."
        )
    conn = sqlite3.connect(LOCAL_DB)
    try:
        cur = conn.execute(sql)
        cols = [d[0] for d in cur.description]
        return sql, cols, cur.fetchall()
    finally:
        conn.close()


if __name__ == "__main__":
    import sys

    q = " ".join(sys.argv[1:]) or "Show net revenue and total vehicles sold by dealer region"
    sql_out, columns, data = run_text_to_sql(q, use_snowflake=False)
    print("SQL:\n", sql_out)
    print("\nColumns:", columns)
    for row in data:
        print(row)
