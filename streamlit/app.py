"""
ABC Motors | Cloud Data Engineering & AI Analytics Dashboard
Mirrors the Streamlit serving layer of darshilparmar/zomato-ai-data-engineering-end-to-end-project.

Supports BOTH:
  - Local SQLite Warehouse (`local_warehouse/abc_motors.db`) built by scripts/local_pipeline_runner.py
  - Live Snowflake Warehouse (`ABC_MOTORS_DB.MARTS` / `ANALYTICS` / `AUDIT` / `AI`)
"""

from __future__ import annotations

import os
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))
LOCAL_DB = PROJECT_ROOT / "local_warehouse" / "abc_motors.db"

st.set_page_config(
    page_title="ABC Motors | Data Engineering & AI Hub",
    page_icon="🚗",
    layout="wide",
)

st.sidebar.title("ABC Motors")
st.sidebar.caption("Medallion Warehouse + CDC + AI")

source_mode = st.sidebar.radio(
    "Data Source",
    options=["Local SQLite Demo", "Snowflake Warehouse"],
    index=0 if LOCAL_DB.exists() else 1,
)
use_snowflake = source_mode == "Snowflake Warehouse"


@st.cache_data(ttl=60)
def query_df(sql: str, sf_mode: bool) -> pd.DataFrame:
    if sf_mode:
        import snowflake.connector

        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            role=os.getenv("SNOWFLAKE_ROLE", "ABC_MOTORS_READONLY"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ABC_MOTORS_WH"),
            database=os.getenv("SNOWFLAKE_DATABASE", "ABC_MOTORS_DB"),
        )
        try:
            cur = conn.cursor()
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
        finally:
            conn.close()

    if not LOCAL_DB.exists():
        raise FileNotFoundError(
            "Local warehouse not built yet. Run: `python scripts/local_pipeline_runner.py`"
        )
    conn = sqlite3.connect(LOCAL_DB)
    try:
        return pd.read_sql_query(sql, conn)
    finally:
        conn.close()


prefix_marts = "MARTS." if use_snowflake else ""
not_deleted = "FALSE" if use_snowflake else "0"

st.title("ABC Motors — Manufacturing & Sales Data Platform")
st.markdown(
    "End-to-end **Bronze → Silver → Gold** Star Schema (**5 Conformed Dimensions + 2 Fact Tables**) "
    "with Day 1 / Day 2 / Day 3 **incremental CDC reconciliation** and **OpenAI analytics**."
)

tab_exec, tab_quality, tab_sales, tab_recon, tab_sql, tab_rag = st.tabs(
    [
        "Executive KPIs",
        "Manufacturing & Quality",
        "Sales & Lead Time",
        "CDC & Reconciliation",
        "AI Text-to-SQL",
        "AI Quality RAG Chat",
    ]
)

try:
    df_prod = query_df(
        f"""
        SELECT
            f.production_order_id, f.vin, f.completion_date,
            f.units_produced, f.actual_hours, f.rework_hours,
            f.defect_count, f.first_pass_flag,
            p.plant_code, p.plant_name,
            v.model_code, v.model_name, v.fuel_type, v.variant,
            d.defect_code, d.defect_category, d.severity
        FROM {prefix_marts}fact_production f
        JOIN {prefix_marts}dim_plant p ON f.plant_key = p.plant_key
        JOIN {prefix_marts}dim_vehicle v ON f.vehicle_key = v.vehicle_key
        JOIN {prefix_marts}dim_defect d ON f.defect_key = d.defect_key
        WHERE f.is_deleted = {not_deleted}
        """,
        use_snowflake,
    )
    df_sales = query_df(
        f"""
        SELECT
            f.invoice_id, f.invoice_line_no, f.vin, f.invoice_date,
            f.units_sold, f.gross_amount, f.discount_amount, f.net_sales_amount, f.currency,
            dl.dealer_code, dl.dealer_name, dl.region,
            v.model_code, v.model_name, v.fuel_type
        FROM {prefix_marts}fact_sales f
        JOIN {prefix_marts}dim_dealer dl ON f.dealer_key = dl.dealer_key
        JOIN {prefix_marts}dim_vehicle v ON f.vehicle_key = v.vehicle_key
        WHERE f.is_deleted = {not_deleted}
        """,
        use_snowflake,
    )
    df_prod.columns = [c.lower() for c in df_prod.columns]
    df_sales.columns = [c.lower() for c in df_sales.columns]
    for col in ("units_produced", "actual_hours", "rework_hours", "defect_count", "first_pass_flag"):
        df_prod[col] = pd.to_numeric(df_prod[col], errors="coerce").fillna(0)
    for col in ("units_sold", "gross_amount", "discount_amount", "net_sales_amount"):
        df_sales[col] = pd.to_numeric(df_sales[col], errors="coerce").fillna(0)
except Exception as exc:
    st.error(f"Could not load warehouse data: {exc}")
    st.stop()

# ---------------------------------------------------------------------------
# Tab 1: Executive KPIs
# ---------------------------------------------------------------------------
with tab_exec:
    prod_vol = int(df_prod["units_produced"].sum())
    pos_prod = df_prod[df_prod["units_produced"] > 0]
    avg_hrs = float(pos_prod["actual_hours"].sum()) / max(float(pos_prod["units_produced"].sum()), 1.0)
    fpy = 100.0 * float(df_prod["first_pass_flag"].sum()) / max(len(df_prod), 1)
    def_per_100 = 100.0 * float(df_prod["defect_count"].sum()) / max(prod_vol, 1)
    rework_per_veh = float(df_prod["rework_hours"].sum()) / max(prod_vol, 1)

    units_sold = int(df_sales["units_sold"].sum())
    net_rev = float(df_sales["net_sales_amount"].sum())
    gross_rev = float(df_sales["gross_amount"].sum())
    disc_amt = float(df_sales["discount_amount"].sum())
    pos_sales = df_sales[df_sales["units_sold"] > 0]
    asp = float(pos_sales["net_sales_amount"].sum()) / max(float(pos_sales["units_sold"].sum()), 1.0)
    disc_rate = 100.0 * disc_amt / max(gross_rev, 1.0)

    st.subheader("Manufacturing Efficiency & Quality")
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Production Volume", f"{prod_vol}")
    c2.metric("Avg Mfg Hours", f"{avg_hrs:.2f}")
    c3.metric("First-Pass Yield", f"{fpy:.2f}%")
    c4.metric("Defects / 100 Veh", f"{def_per_100:.2f}")
    c5.metric("Rework Hrs / Veh", f"{rework_per_veh:.2f}")

    st.subheader("Sales & Distribution")
    s1, s2, s3, s4 = st.columns(4)
    s1.metric("Vehicles Sold", f"{units_sold}")
    s2.metric("Net Revenue (INR)", f"₹{net_rev:,.0f}")
    s3.metric("Avg Selling Price", f"₹{asp:,.0f}")
    s4.metric("Discount Rate", f"{disc_rate:.2f}%")

# ---------------------------------------------------------------------------
# Tab 2: Manufacturing & Quality
# ---------------------------------------------------------------------------
with tab_quality:
    c_left, c_right = st.columns(2)
    with c_left:
        by_plant = (
            df_prod.groupby("plant_name", as_index=False)
            .agg(units=("units_produced", "sum"), avg_hours=("actual_hours", "mean"), defects=("defect_count", "sum"))
        )
        fig = px.bar(by_plant, x="plant_name", y="units", color="defects", title="Production Volume & Defects by Plant")
        st.plotly_chart(fig, use_container_width=True)
    with c_right:
        by_defect = df_prod.groupby("defect_code", as_index=False).agg(orders=("production_order_id", "count"), defects=("defect_count", "sum"))
        fig2 = px.pie(by_defect, names="defect_code", values="orders", title="Orders by Primary Defect Code")
        st.plotly_chart(fig2, use_container_width=True)
    st.dataframe(df_prod, use_container_width=True)

# ---------------------------------------------------------------------------
# Tab 3: Sales & Lead Time
# ---------------------------------------------------------------------------
with tab_sales:
    c_left, c_right = st.columns(2)
    with c_left:
        by_region = df_sales.groupby("region", as_index=False).agg(net_revenue=("net_sales_amount", "sum"), units=("units_sold", "sum"))
        st.plotly_chart(px.bar(by_region, x="region", y="net_revenue", title="Net Revenue by Dealer Region"), use_container_width=True)
    with c_right:
        by_model = df_sales.groupby("model_name", as_index=False).agg(net_revenue=("net_sales_amount", "sum"), units=("units_sold", "sum"))
        st.plotly_chart(px.bar(by_model, x="model_name", y="units", title="Vehicles Sold by Model"), use_container_width=True)

    # Lead time avoiding double-counting returned/resold VINs
    first_sale = df_sales[df_sales["units_sold"] > 0].sort_values(["vin", "invoice_date"]).drop_duplicates("vin", keep="first")
    merged = first_sale.merge(df_prod[["vin", "completion_date", "plant_name"]], on="vin", how="inner")
    merged["lead_time_days"] = (pd.to_datetime(merged["invoice_date"]) - pd.to_datetime(merged["completion_date"])).dt.days
    st.metric("Avg Production-to-Sale Lead Time", f"{merged['lead_time_days'].mean():.2f} days")
    st.dataframe(merged[["vin", "model_name", "plant_name", "dealer_name", "completion_date", "invoice_date", "lead_time_days"]], use_container_width=True)

# ---------------------------------------------------------------------------
# Tab 4: CDC & Reconciliation
# ---------------------------------------------------------------------------
with tab_recon:
    st.subheader("Batch-by-Batch Reconciliation Log")
    if use_snowflake:
        df_cdc = query_df("SELECT * FROM ANALYTICS.RECON_CDC_DAILY ORDER BY batch_id, source_entity", True)
        st.subheader("Day-over-Day CDC Summary")
        st.dataframe(df_cdc, use_container_width=True)
        st.subheader("Audit Reconciliation Log")
        df_recon = query_df("SELECT * FROM AUDIT.RECONCILIATION_LOG ORDER BY checked_at DESC", True)
    else:
        df_recon = query_df("SELECT * FROM recon_log ORDER BY batch_id, entity_name", False)
    st.dataframe(df_recon, use_container_width=True)

    if not use_snowflake:
        st.subheader("Quarantined Records")
        st.dataframe(query_df("SELECT * FROM quarantine_log", False), use_container_width=True)

# ---------------------------------------------------------------------------
# Tab 5: AI Text-to-SQL
# ---------------------------------------------------------------------------
with tab_sql:
    st.subheader("Ask the Gold Star Schema in Plain English")
    question = st.text_input("Question", value="Show total vehicles sold and net revenue by dealer region")
    if st.button("Generate & Run SQL"):
        try:
            from ai.text_to_sql import run_text_to_sql

            sql_out, cols, rows = run_text_to_sql(question, use_snowflake=use_snowflake)
            st.code(sql_out, language="sql")
            st.dataframe(pd.DataFrame(rows, columns=cols), use_container_width=True)
        except Exception as exc:
            st.warning(f"Text-to-SQL unavailable: {exc}")

# ---------------------------------------------------------------------------
# Tab 6: AI Quality RAG Chat
# ---------------------------------------------------------------------------
with tab_rag:
    st.subheader("Chat with Manufacturing Quality Inspection Notes")
    rag_q = st.text_input("Quality Question", value="Which orders had paint defects and what root causes were found?")
    if st.button("Ask Quality AI"):
        try:
            from ai.rag_chat import answer_quality_question

            ans, sources = answer_quality_question(rag_q, use_snowflake=use_snowflake)
            st.markdown(ans)
            with st.expander("Retrieved Inspection Sources"):
                st.json([{"order": s["production_order_id"], "vin": s["vin"], "defect": s["defect_code"], "notes": s["raw_notes"]} for s in sources])
        except Exception as exc:
            st.warning(f"RAG Chat unavailable: {exc}")
