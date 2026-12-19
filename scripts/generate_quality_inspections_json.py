"""
ABC Motors | Generate Synthetic Quality Inspection JSON Events
Note: The supplied hackathon zip omits a standalone JSON quality inspection file,
while the problem statement PDF lists Quality Inspection (JSON) as a source system.
This script derives a faithful JSON event feed aligned with the Day 1/2/3 orders
for end-to-end Bronze VARIANT ingestion, dbt flattening, and OpenAI RAG demos.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DAY1_DIR = PROJECT_ROOT / "data" / "raw" / "day1"
DAY2_FILE = PROJECT_ROOT / "data" / "raw" / "day2" / "fact_production_day2_incremental.csv"
DAY3_FILE = PROJECT_ROOT / "data" / "raw" / "day3" / "fact_production_day3_incremental.csv"
OUT_JSON = DAY1_DIR / "quality_inspections_synthetic.json"


def build_notes(defect_code: str, defect_count: int, rework_hours: float) -> str:
    if defect_code == "NONE" or defect_count == 0:
        return "Passed end-of-line inspection on first pass; panel fitment, paint gloss, and electrical diagnostics within tolerance."
    if defect_code == "PAINT":
        return (
            f"Detected {defect_count} exterior paint surface defect(s) (minor orange peel / clear-coat blemish). "
            f"Routed to paint booth rework for {rework_hours:.1f} hours; re-inspection passed."
        )
    return f"Logged {defect_count} {defect_code} defect(s) requiring {rework_hours:.1f} hours of rework."


def main() -> None:
    events: list[dict] = []
    idx = 1

    # Day 1 baseline completed orders (zero defects until Day 2/3 corrections arrive)
    with (DAY1_DIR / "production_orders_cdc.csv").open(newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if row["status"].strip().lower() != "completed":
                continue
            events.append(
                {
                    "inspection_id": f"INS{idx:05d}",
                    "production_order_id": row["production_order_id"],
                    "vin": row["vin"],
                    "defect_code": "NONE",
                    "defect_count": 0,
                    "rework_hours": 0.0,
                    "inspection_outcome": "PASS",
                    "inspection_timestamp": row["actual_completion"],
                    "inspector_notes": build_notes("NONE", 0, 0.0),
                    "batch_id": "DAY1",
                }
            )
            idx += 1

    # Day 2 & Day 3 inspection updates (including PAINT rework events on PO00006, PO00012, PO00020)
    for batch_file in (DAY2_FILE, DAY3_FILE):
        if not batch_file.exists():
            continue
        with batch_file.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if row["operation"].strip().upper() == "DELETE":
                    continue
                d_code = (row["primary_defect_code"] or "NONE").strip().upper()
                d_cnt = int(float(row["defect_count"] or 0))
                rw = float(row["rework_hours"] or 0.0)
                outcome = "PASS" if int(row["first_pass_flag"]) == 1 else "REWORK_PASS"
                events.append(
                    {
                        "inspection_id": f"INS{idx:05d}",
                        "production_order_id": row["production_order_id"],
                        "vin": row["vin"],
                        "defect_code": d_code,
                        "defect_count": d_cnt,
                        "rework_hours": rw,
                        "inspection_outcome": outcome,
                        "inspection_timestamp": row["change_timestamp"],
                        "inspector_notes": build_notes(d_code, d_cnt, rw),
                        "batch_id": row["batch_id"],
                    }
                )
                idx += 1

    OUT_JSON.write_text(json.dumps(events, indent=2), encoding="utf-8")
    print(f"Generated {len(events)} synthetic quality inspection JSON events -> {OUT_JSON}")


if __name__ == "__main__":
    main()
