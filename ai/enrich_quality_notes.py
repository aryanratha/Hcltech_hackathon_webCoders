"""
ABC Motors | AI Quality Inspection Enrichment & Embedding Pipeline
Mirrors ai/enrich_reviews.py from darshilparmar/zomato-ai-data-engineering-end-to-end-project.

Reads quality inspection JSON notes, calls OpenAI (gpt-4o-mini) to extract structured
defect category, severity, root-cause summary, and corrective action, generates vector
embeddings (text-embedding-3-small) for RAG search, and loads into Snowflake AI.QUALITY_INSIGHTS.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_JSON = PROJECT_ROOT / "data" / "raw" / "day1" / "quality_inspections_synthetic.json"
LOCAL_OUT = PROJECT_ROOT / "local_warehouse" / "quality_insights_enriched.json"

CHAT_MODEL = os.getenv("OPENAI_CHAT_MODEL", "gpt-4o-mini")
EMBED_MODEL = os.getenv("OPENAI_EMBEDDING_MODEL", "text-embedding-3-small")

SYSTEM_PROMPT = """You are an automotive manufacturing quality engineer at ABC Motors.
Given a quality inspection note, return strict JSON with exactly these keys:
{
  "defect_category": "No Defect | Exterior Finish | Body & Fitment | Electrical | Powertrain | Interior Trim",
  "severity": "None | Low | Medium | High | Critical",
  "root_cause_summary": "1 concise sentence describing the likely root cause",
  "recommended_action": "1 concise sentence describing the corrective action"
}"""


def enrich_record_with_openai(client: Any, record: dict[str, Any]) -> dict[str, Any]:
    """Call OpenAI Chat + Embeddings APIs for a single inspection record."""
    notes = record.get("inspector_notes") or f"Defect code: {record.get('defect_code', 'NONE')}"
    user_msg = (
        f"Order: {record.get('production_order_id')}\n"
        f"VIN: {record.get('vin')}\n"
        f"Defect Code: {record.get('defect_code', 'NONE')}\n"
        f"Defect Count: {record.get('defect_count', 0)}\n"
        f"Rework Hours: {record.get('rework_hours', 0)}\n"
        f"Outcome: {record.get('inspection_outcome', 'PASS')}\n"
        f"Notes: {notes}"
    )

    resp = client.chat.completions.create(
        model=CHAT_MODEL,
        temperature=0,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": user_msg},
        ],
    )
    parsed = json.loads(resp.choices[0].message.content)

    embed_text = f"{user_msg}\nRoot Cause: {parsed.get('root_cause_summary', '')}\nAction: {parsed.get('recommended_action', '')}"
    emb_resp = client.embeddings.create(model=EMBED_MODEL, input=embed_text)

    return {
        "inspection_id": record["inspection_id"],
        "production_order_id": record["production_order_id"],
        "vin": record["vin"],
        "defect_code": record.get("defect_code", "NONE"),
        "defect_category": parsed.get("defect_category", "Unknown"),
        "severity": parsed.get("severity", "Unknown"),
        "root_cause_summary": parsed.get("root_cause_summary", ""),
        "recommended_action": parsed.get("recommended_action", ""),
        "raw_notes": notes,
        "embedding": emb_resp.data[0].embedding,
        "model_used": CHAT_MODEL,
        "enriched_at": datetime.now(timezone.utc).isoformat(),
    }


def write_to_snowflake(rows: list[dict[str, Any]]) -> None:
    """Idempotently MERGE enriched insights into Snowflake AI.QUALITY_INSIGHTS."""
    import snowflake.connector

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ABC_MOTORS_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "ABC_MOTORS_DB"),
        schema="AI",
    )
    try:
        cur = conn.cursor()
        for r in rows:
            cur.execute(
                """
                MERGE INTO AI.QUALITY_INSIGHTS AS tgt
                USING (
                    SELECT
                        %(inspection_id)s AS inspection_id,
                        %(production_order_id)s AS production_order_id,
                        %(vin)s AS vin,
                        %(defect_code)s AS defect_code,
                        %(defect_category)s AS defect_category,
                        %(severity)s AS severity,
                        %(root_cause_summary)s AS root_cause_summary,
                        %(recommended_action)s AS recommended_action,
                        %(raw_notes)s AS raw_notes,
                        PARSE_JSON(%(embedding)s) AS embedding,
                        %(model_used)s AS model_used
                ) AS src
                ON tgt.inspection_id = src.inspection_id
                WHEN MATCHED THEN UPDATE SET
                    defect_category = src.defect_category,
                    severity = src.severity,
                    root_cause_summary = src.root_cause_summary,
                    recommended_action = src.recommended_action,
                    raw_notes = src.raw_notes,
                    embedding = src.embedding,
                    model_used = src.model_used,
                    enriched_at = CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT (
                    inspection_id, production_order_id, vin, defect_code,
                    defect_category, severity, root_cause_summary,
                    recommended_action, raw_notes, embedding, model_used
                ) VALUES (
                    src.inspection_id, src.production_order_id, src.vin, src.defect_code,
                    src.defect_category, src.severity, src.root_cause_summary,
                    src.recommended_action, src.raw_notes, src.embedding, src.model_used
                );
                """,
                {**r, "embedding": json.dumps(r["embedding"])},
            )
        conn.commit()
    finally:
        conn.close()


def main() -> None:
    if not DEFAULT_JSON.exists():
        raise FileNotFoundError(
            f"{DEFAULT_JSON} not found. Run scripts/generate_quality_inspections_json.py first."
        )

    api_key = os.getenv("OPENAI_API_KEY")
    if not api_key or api_key.startswith("sk-your-"):
        print("OPENAI_API_KEY not configured; skipping live LLM enrichment.")
        return

    from openai import OpenAI

    client = OpenAI(api_key=api_key)
    records = json.loads(DEFAULT_JSON.read_text(encoding="utf-8"))
    enriched = [enrich_record_with_openai(client, rec) for rec in records]

    LOCAL_OUT.parent.mkdir(parents=True, exist_ok=True)
    LOCAL_OUT.write_text(json.dumps(enriched, indent=2), encoding="utf-8")
    print(f"Saved {len(enriched)} enriched quality records to {LOCAL_OUT}")

    if os.getenv("SNOWFLAKE_ACCOUNT") and not os.getenv("SNOWFLAKE_ACCOUNT", "").startswith("your_"):
        write_to_snowflake(enriched)
        print("Merged enriched insights into Snowflake AI.QUALITY_INSIGHTS")


if __name__ == "__main__":
    main()
