"""
ABC Motors | Zero-Dependency Local Medallion Pipeline Runner (SQLite)
Executes Bronze -> Silver -> Quarantine -> Gold (EXACTLY 5 dims + 2 facts) -> KPIs -> Reconciliation
sequentially across Day 1, Day 2, and Day 3 CDC batches using only Python standard library.

Run:
    python scripts/local_pipeline_runner.py
    python scripts/local_pipeline_runner.py --delete-mode soft
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import re
import sqlite3
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data" / "raw"
DB_PATH = PROJECT_ROOT / "local_warehouse" / "abc_motors.db"
SEED_DEFECTS = PROJECT_ROOT / "abc_motors" / "seeds" / "defect_catalog.csv"

VIN_RE = re.compile(r"^[A-Z0-9]{17}$")


def norm_vin(raw: str | None) -> str:
    return re.sub(r"\s+", "", (raw or "").strip().upper())


def valid_vin(vin: str) -> bool:
    return bool(VIN_RE.match(vin))


def det_key(value: str) -> int:
    return int(hashlib.md5(value.encode("utf-8")).hexdigest()[:8], 16)


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8-sig") as fh:
        return list(csv.DictReader(fh))


def init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        DROP TABLE IF EXISTS dim_date;
        DROP TABLE IF EXISTS dim_vehicle;
        DROP TABLE IF EXISTS dim_plant;
        DROP TABLE IF EXISTS dim_dealer;
        DROP TABLE IF EXISTS dim_defect;
        DROP TABLE IF EXISTS fact_production;
        DROP TABLE IF EXISTS fact_sales;
        DROP TABLE IF EXISTS recon_log;
        DROP TABLE IF EXISTS quarantine_log;

        CREATE TABLE dim_date (
            date_key INTEGER PRIMARY KEY,
            full_date TEXT NOT NULL,
            day INTEGER,
            month INTEGER,
            quarter INTEGER,
            year INTEGER,
            week INTEGER,
            day_name TEXT
        );

        CREATE TABLE dim_vehicle (
            vehicle_key INTEGER PRIMARY KEY,
            vin TEXT UNIQUE NOT NULL,
            model_code TEXT,
            model_name TEXT,
            body_type TEXT,
            variant TEXT,
            engine_type TEXT,
            fuel_type TEXT,
            model_year INTEGER
        );

        CREATE TABLE dim_plant (
            plant_key INTEGER PRIMARY KEY,
            plant_code TEXT UNIQUE NOT NULL,
            plant_name TEXT,
            city TEXT,
            state TEXT,
            country TEXT,
            capacity INTEGER
        );

        CREATE TABLE dim_dealer (
            dealer_key INTEGER PRIMARY KEY,
            dealer_code TEXT UNIQUE NOT NULL,
            dealer_name TEXT,
            region TEXT,
            city TEXT,
            state TEXT
        );

        CREATE TABLE dim_defect (
            defect_key INTEGER PRIMARY KEY,
            defect_code TEXT UNIQUE NOT NULL,
            defect_category TEXT,
            severity TEXT,
            defect_description TEXT
        );

        CREATE TABLE fact_production (
            date_key INTEGER NOT NULL,
            vehicle_key INTEGER NOT NULL,
            plant_key INTEGER NOT NULL,
            defect_key INTEGER NOT NULL,
            production_order_id TEXT NOT NULL,
            vin TEXT NOT NULL,
            completion_date TEXT,
            units_produced INTEGER,
            actual_hours REAL,
            rework_hours REAL,
            defect_count INTEGER,
            first_pass_flag INTEGER,
            last_operation TEXT,
            is_deleted INTEGER DEFAULT 0,
            _batch_id TEXT,
            _change_timestamp TEXT,
            PRIMARY KEY (production_order_id, vin)
        );

        CREATE TABLE fact_sales (
            date_key INTEGER NOT NULL,
            vehicle_key INTEGER NOT NULL,
            dealer_key INTEGER NOT NULL,
            invoice_id TEXT NOT NULL,
            invoice_line_no INTEGER NOT NULL,
            vin TEXT NOT NULL,
            invoice_date TEXT,
            units_sold INTEGER,
            gross_amount REAL,
            discount_amount REAL,
            net_sales_amount REAL,
            currency TEXT,
            last_operation TEXT,
            is_deleted INTEGER DEFAULT 0,
            _batch_id TEXT,
            _change_timestamp TEXT,
            PRIMARY KEY (invoice_id, invoice_line_no)
        );

        CREATE TABLE recon_log (
            batch_id TEXT,
            entity_name TEXT,
            inserted_count INTEGER,
            updated_count INTEGER,
            deleted_count INTEGER,
            quarantined_count INTEGER,
            active_gold_rows INTEGER,
            net_revenue REAL
        );

        CREATE TABLE quarantine_log (
            batch_id TEXT,
            source_entity TEXT,
            business_key TEXT,
            reason TEXT
        );
        """
    )


def load_dimensions(conn: sqlite3.Connection) -> tuple[dict, dict, dict, dict, dict]:
    # Unknown (-1) members for late-arriving dimension handling
    conn.execute("INSERT INTO dim_date VALUES (-1,'1900-01-01',1,1,1,1900,1,'Unknown')")
    conn.execute("INSERT INTO dim_vehicle VALUES (-1,'UNKNOWN','UNKNOWN','Unknown','Unknown','Unknown','Unknown','Unknown',0)")
    conn.execute("INSERT INTO dim_plant VALUES (-1,'UNKNOWN','Unknown Plant','Unknown','Unknown','Unknown',0)")
    conn.execute("INSERT INTO dim_dealer VALUES (-1,'UNKNOWN','Unknown Dealer','Unknown','Unknown','Unknown')")
    conn.execute("INSERT INTO dim_defect VALUES (-1,'UNKNOWN','Unknown','Unknown','Late-arriving or unmapped defect code')")

    date_map = {"1900-01-01": -1}
    for r in read_csv(DATA_DIR / "day1" / "calendar.csv"):
        dk = int(r["date_key"])
        fd = r["full_date"].strip()
        date_map[fd] = dk
        conn.execute(
            "INSERT OR REPLACE INTO dim_date VALUES (?,?,?,?,?,?,?,?)",
            (dk, fd, int(r["day"]), int(r["month"]), int(r["quarter"]), int(r["year"]), int(r["week"]), r["day_name"].strip()),
        )

    models = {r["model_code"].strip().upper(): r for r in read_csv(DATA_DIR / "day1" / "model_catalog.csv")}

    veh_map = {"UNKNOWN": -1}
    for r in read_csv(DATA_DIR / "day1" / "vehicle_master.csv"):
        vin = norm_vin(r["vin"])
        if not valid_vin(vin):
            conn.execute("INSERT INTO quarantine_log VALUES ('DAY1','VEHICLE_MASTER',?,?)", (vin, "INVALID_VIN_FORMAT"))
            continue
        mc = r["model_code"].strip().upper()
        m = models.get(mc, {})
        vk = det_key(vin)
        veh_map[vin] = vk
        conn.execute(
            "INSERT OR REPLACE INTO dim_vehicle VALUES (?,?,?,?,?,?,?,?,?)",
            (vk, vin, mc, m.get("model_name", "Unknown"), m.get("body_type", "Unknown"),
             r["variant"].strip(), r["engine_type"].strip(), r["fuel_type"].strip(), int(r["model_year"])),
        )

    plant_map = {"UNKNOWN": -1}
    for r in read_csv(DATA_DIR / "day1" / "plant_master.csv"):
        pc = r["plant_code"].strip().upper()
        pk = det_key(pc)
        plant_map[pc] = pk
        conn.execute(
            "INSERT OR REPLACE INTO dim_plant VALUES (?,?,?,?,?,?,?)",
            (pk, pc, r["plant_name"].strip(), r["city"].strip(), r["state"].strip(), r["country"].strip(), int(r["daily_capacity_units"])),
        )

    dealer_map = {"UNKNOWN": -1}
    for r in read_csv(DATA_DIR / "day1" / "dealer_master.csv"):
        dc = r["dealer_code"].strip().upper()
        dk = det_key(dc)
        dealer_map[dc] = dk
        conn.execute(
            "INSERT OR REPLACE INTO dim_dealer VALUES (?,?,?,?,?,?)",
            (dk, dc, r["dealer_name"].strip(), r["region"].strip(), r["city"].strip(), r["state"].strip()),
        )

    defect_map = {"UNKNOWN": -1}
    for r in read_csv(SEED_DEFECTS):
        code = r["defect_code"].strip().upper()
        if code == "UNKNOWN":
            continue
        fk = det_key(code)
        defect_map[code] = fk
        conn.execute(
            "INSERT OR REPLACE INTO dim_defect VALUES (?,?,?,?,?)",
            (fk, code, r["defect_category"].strip(), r["severity"].strip(), r["defect_description"].strip()),
        )

    conn.commit()
    return date_map, veh_map, plant_map, dealer_map, defect_map


def apply_day1(conn, date_map, veh_map, plant_map, dealer_map, defect_map) -> None:
    p_ins = p_qnt = 0
    for r in read_csv(DATA_DIR / "day1" / "production_orders_cdc.csv"):
        vin = norm_vin(r["vin"])
        if not valid_vin(vin):
            conn.execute("INSERT INTO quarantine_log VALUES ('DAY1','FACT_PRODUCTION',?,?)", (r["production_order_id"], "INVALID_VIN_FORMAT"))
            p_qnt += 1
            continue
        if r["status"].strip().lower() != "completed":
            continue
        comp_date = r["actual_completion"].strip()[:10]
        conn.execute(
            "INSERT OR REPLACE INTO fact_production VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                date_map.get(comp_date, -1),
                veh_map.get(vin, -1),
                plant_map.get(r["plant_code"].strip().upper(), -1),
                defect_map.get("NONE", -1),
                r["production_order_id"].strip().upper(),
                vin,
                comp_date,
                int(r["units_produced"]),
                float(r["actual_hours"]),
                0.0,
                0,
                1,
                "INSERT",
                0,
                "DAY1",
                r["actual_completion"].strip(),
            ),
        )
        p_ins += 1

    s_ins = s_qnt = 0
    for r in read_csv(DATA_DIR / "day1" / "dealer_sales.csv"):
        vin = norm_vin(r["vin"])
        if not valid_vin(vin):
            conn.execute("INSERT INTO quarantine_log VALUES ('DAY1','FACT_SALES',?,?)", (r["invoice_id"], "INVALID_VIN_FORMAT"))
            s_qnt += 1
            continue
        gross = float(r["gross_sales_amount"])
        disc = float(r["discount_amount"])
        net = float(r["net_sales_amount"])
        if abs((gross - disc) - net) > 0.01:
            conn.execute("INSERT INTO quarantine_log VALUES ('DAY1','FACT_SALES',?,?)", (r["invoice_id"], "NET_SALES_FORMULA_MISMATCH"))
            s_qnt += 1
            continue
        inv_date = r["invoice_date"].strip()
        conn.execute(
            "INSERT OR REPLACE INTO fact_sales VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                date_map.get(inv_date, -1),
                veh_map.get(vin, -1),
                dealer_map.get(r["dealer_code"].strip().upper(), -1),
                r["invoice_id"].strip().upper(),
                int(r["invoice_line_no"]),
                vin,
                inv_date,
                int(r["quantity"]),
                gross,
                disc,
                net,
                r["currency"].strip().upper(),
                "INSERT",
                0,
                "DAY1",
                inv_date,
            ),
        )
        s_ins += 1

    p_cnt = conn.execute("SELECT COUNT(*) FROM fact_production WHERE is_deleted=0").fetchone()[0]
    s_cnt, s_rev = conn.execute("SELECT COUNT(*), COALESCE(SUM(net_sales_amount),0) FROM fact_sales WHERE is_deleted=0").fetchone()
    conn.execute("INSERT INTO recon_log VALUES ('DAY1','FACT_PRODUCTION',?,?,?,?,?,NULL)", (p_ins, 0, 0, p_qnt, p_cnt))
    conn.execute("INSERT INTO recon_log VALUES ('DAY1','FACT_SALES',?,?,?,?,?,?)", (s_ins, 0, 0, s_qnt, s_cnt, s_rev))
    conn.commit()


def apply_cdc_batch(conn, batch_label, prod_file, sales_file, date_map, veh_map, plant_map, dealer_map, defect_map, delete_mode) -> None:
    p_ins = p_upd = p_del = p_qnt = 0
    for r in read_csv(prod_file):
        op = r["operation"].strip().upper()
        vin = norm_vin(r["vin"])
        oid = r["production_order_id"].strip().upper()
        if not valid_vin(vin) or op not in {"INSERT", "UPDATE", "DELETE"}:
            conn.execute("INSERT INTO quarantine_log VALUES (?,?,?,?)", (batch_label, "FACT_PRODUCTION", oid, "INVALID_ROW"))
            p_qnt += 1
            continue
        if op == "DELETE":
            if delete_mode == "physical":
                conn.execute("DELETE FROM fact_production WHERE production_order_id=? AND vin=?", (oid, vin))
            else:
                conn.execute("UPDATE fact_production SET is_deleted=1, last_operation='DELETE', _batch_id=?, _change_timestamp=? WHERE production_order_id=? AND vin=?",
                             (batch_label, r["change_timestamp"], oid, vin))
            p_del += 1
        else:
            d_code = (r["primary_defect_code"] or "NONE").strip().upper()
            comp_date = r["completion_date"].strip()
            conn.execute(
                "INSERT OR REPLACE INTO fact_production VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    date_map.get(comp_date, -1),
                    veh_map.get(vin, -1),
                    plant_map.get(r["plant_code"].strip().upper(), -1),
                    defect_map.get(d_code, -1),
                    oid,
                    vin,
                    comp_date,
                    int(r["units_produced"]),
                    float(r["actual_hours"]),
                    float(r["rework_hours"]),
                    int(r["defect_count"]),
                    int(r["first_pass_flag"]),
                    op,
                    0,
                    batch_label,
                    r["change_timestamp"].strip(),
                ),
            )
            if op == "INSERT":
                p_ins += 1
            else:
                p_upd += 1

    s_ins = s_upd = s_del = s_qnt = 0
    for r in read_csv(sales_file):
        op = r["operation"].strip().upper()
        vin = norm_vin(r["vin"])
        inv = r["invoice_id"].strip().upper()
        line_no = int(r["invoice_line_no"])
        if not valid_vin(vin) or op not in {"INSERT", "UPDATE", "DELETE"}:
            conn.execute("INSERT INTO quarantine_log VALUES (?,?,?,?)", (batch_label, "FACT_SALES", inv, "INVALID_ROW"))
            s_qnt += 1
            continue
        if op == "DELETE":
            if delete_mode == "physical":
                conn.execute("DELETE FROM fact_sales WHERE invoice_id=? AND invoice_line_no=?", (inv, line_no))
            else:
                conn.execute("UPDATE fact_sales SET is_deleted=1, last_operation='DELETE', _batch_id=?, _change_timestamp=? WHERE invoice_id=? AND invoice_line_no=?",
                             (batch_label, r["change_timestamp"], inv, line_no))
            s_del += 1
        else:
            gross = float(r["gross_amount"])
            disc = float(r["discount_amount"])
            net = float(r["net_sales_amount"])
            if abs((gross - disc) - net) > 0.01:
                conn.execute("INSERT INTO quarantine_log VALUES (?,?,?,?)", (batch_label, "FACT_SALES", inv, "NET_SALES_FORMULA_MISMATCH"))
                s_qnt += 1
                continue
            inv_date = r["invoice_date"].strip()
            conn.execute(
                "INSERT OR REPLACE INTO fact_sales VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    date_map.get(inv_date, -1),
                    veh_map.get(vin, -1),
                    dealer_map.get(r["dealer_code"].strip().upper(), -1),
                    inv,
                    line_no,
                    vin,
                    inv_date,
                    int(r["units_sold"]),
                    gross,
                    disc,
                    net,
                    r["currency"].strip().upper(),
                    op,
                    0,
                    batch_label,
                    r["change_timestamp"].strip(),
                ),
            )
            if op == "INSERT":
                s_ins += 1
            else:
                s_upd += 1

    p_cnt = conn.execute("SELECT COUNT(*) FROM fact_production WHERE is_deleted=0").fetchone()[0]
    s_cnt, s_rev = conn.execute("SELECT COUNT(*), COALESCE(SUM(net_sales_amount),0) FROM fact_sales WHERE is_deleted=0").fetchone()
    conn.execute("INSERT INTO recon_log VALUES (?,?,?,?,?,?,?,NULL)", (batch_label, "FACT_PRODUCTION", p_ins, p_upd, p_del, p_qnt, p_cnt))
    conn.execute("INSERT INTO recon_log VALUES (?,?,?,?,?,?,?,?)", (batch_label, "FACT_SALES", s_ins, s_upd, s_del, s_qnt, s_cnt, s_rev))
    conn.commit()


def print_summary(conn: sqlite3.Connection) -> None:
    print("\n=== CDC RECONCILIATION SUMMARY ===")
    for row in conn.execute("SELECT * FROM recon_log ORDER BY batch_id, entity_name"):
        print(
            f"  {row[0]:4s} | {row[1]:15s} | +{row[2]} ~{row[3]} -{row[4]} Q{row[5]} | Active Gold={row[6]}"
            + (f" | NetRev={row[7]:,.2f} INR" if row[7] is not None else "")
        )

    p_vol, a_hrs, rw_hrs, d_cnt, fpy_sum, p_n = conn.execute(
        """
        SELECT SUM(units_produced),
               SUM(CASE WHEN units_produced > 0 THEN actual_hours ELSE 0 END),
               SUM(rework_hours), SUM(defect_count), SUM(first_pass_flag), COUNT(*)
        FROM fact_production WHERE is_deleted=0
        """
    ).fetchone()
    s_vol, s_gross, s_disc, s_net = conn.execute(
        "SELECT SUM(units_sold), SUM(gross_amount), SUM(discount_amount), SUM(net_sales_amount) FROM fact_sales WHERE is_deleted=0"
    ).fetchone()

    print("\n=== FINAL CORE KPIs (AFTER DAY 3) ===")
    print(f"  Production Volume       : {p_vol}")
    print(f"  Avg Mfg Hours / Vehicle : {a_hrs / p_vol:.2f}")
    print(f"  First-Pass Yield (%)    : {100.0 * fpy_sum / p_n:.2f}%")
    print(f"  Defects / 100 Vehicles  : {100.0 * d_cnt / p_vol:.2f}")
    print(f"  Rework Hours / Vehicle  : {rw_hrs / p_vol:.2f}")
    print(f"  Total Vehicles Sold     : {s_vol}")
    print(f"  Net Revenue (INR)       : {s_net:,.2f}")
    print(f"  Average Selling Price   : {s_net / s_vol:,.2f}")
    print(f"  Discount Rate (%)       : {100.0 * s_disc / s_gross:.2f}%")

    # Lead time (first sale per VIN)
    rows = conn.execute(
        """
        SELECT s.vin, s.invoice_date, p.completion_date
        FROM (
            SELECT vin, MIN(invoice_date) AS invoice_date
            FROM fact_sales WHERE is_deleted=0 AND units_sold > 0
            GROUP BY vin
        ) s
        JOIN (
            SELECT vin, MAX(completion_date) AS completion_date
            FROM fact_production WHERE is_deleted=0 AND units_produced > 0
            GROUP BY vin
        ) p ON s.vin = p.vin
        """
    ).fetchall()
    leads = [
        (datetime.strptime(r[1], "%Y-%m-%d") - datetime.strptime(r[2], "%Y-%m-%d")).days
        for r in rows
    ]
    print(f"  Avg Prod-to-Sale Lead   : {sum(leads)/len(leads):.2f} days ({len(leads)} matched VINs)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run ABC Motors local SQLite medallion pipeline.")
    parser.add_argument("--delete-mode", default="physical", choices=["physical", "soft"])
    args = parser.parse_args()

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    try:
        init_schema(conn)
        maps = load_dimensions(conn)
        apply_day1(conn, *maps)
        apply_cdc_batch(
            conn, "DAY2",
            DATA_DIR / "day2" / "fact_production_day2_incremental.csv",
            DATA_DIR / "day2" / "fact_sales_day2_incremental.csv",
            *maps, args.delete_mode,
        )
        apply_cdc_batch(
            conn, "DAY3",
            DATA_DIR / "day3" / "fact_production_day3_incremental.csv",
            DATA_DIR / "day3" / "fact_sales_day3_incremental.csv",
            *maps, args.delete_mode,
        )
        print_summary(conn)
        print(f"\nSQLite Gold Warehouse ready at: {DB_PATH}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
