"""
ABC Motors | RAG Chat over Quality Inspection Notes & Defect Root Causes
Mirrors ai/rag_chat.py from darshilparmar/zomato-ai-data-engineering-end-to-end-project.
"""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOCAL_ENRICHED = PROJECT_ROOT / "local_warehouse" / "quality_insights_enriched.json"
CHAT_MODEL = os.getenv("OPENAI_CHAT_MODEL", "gpt-4o-mini")
EMBED_MODEL = os.getenv("OPENAI_EMBEDDING_MODEL", "text-embedding-3-small")


def cosine_similarity(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(y * y for y in b))
    if norm_a == 0 or norm_b == 0:
        return 0.0
    return dot / (norm_a * norm_b)


def load_insights(use_snowflake: bool = False) -> list[dict[str, Any]]:
    if use_snowflake:
        import snowflake.connector

        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            role=os.getenv("SNOWFLAKE_ROLE", "ABC_MOTORS_READONLY"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ABC_MOTORS_WH"),
            database=os.getenv("SNOWFLAKE_DATABASE", "ABC_MOTORS_DB"),
            schema="AI",
        )
        try:
            cur = conn.cursor()
            cur.execute(
                """
                SELECT inspection_id, production_order_id, vin, defect_code,
                       defect_category, severity, root_cause_summary,
                       recommended_action, raw_notes, embedding
                FROM AI.QUALITY_INSIGHTS
                """
            )
            cols = [d[0].lower() for d in cur.description]
            rows = []
            for r in cur.fetchall():
                item = dict(zip(cols, r))
                if isinstance(item["embedding"], str):
                    item["embedding"] = json.loads(item["embedding"])
                rows.append(item)
            return rows
        finally:
            conn.close()

    if not LOCAL_ENRICHED.exists():
        raise FileNotFoundError(
            f"{LOCAL_ENRICHED} not found. Run ai/enrich_quality_notes.py first."
        )
    return json.loads(LOCAL_ENRICHED.read_text(encoding="utf-8"))


def answer_quality_question(
    question: str,
    top_k: int = 5,
    use_snowflake: bool = False,
) -> tuple[str, list[dict[str, Any]]]:
    """Retrieve top-k similar quality inspection records and synthesize an answer."""
    from openai import OpenAI

    client = OpenAI(api_key=os.environ["OPENAI_API_KEY"])
    records = load_insights(use_snowflake=use_snowflake)

    q_emb = client.embeddings.create(model=EMBED_MODEL, input=question).data[0].embedding
    scored = sorted(
        records,
        key=lambda r: cosine_similarity(q_emb, r.get("embedding", [])),
        reverse=True,
    )[:top_k]

    context_blocks = [
        (
            f"- Inspection {r['inspection_id']} | Order {r['production_order_id']} | VIN {r['vin']} | "
            f"Defect: {r['defect_code']} ({r['defect_category']}, {r['severity']})\n"
            f"  Notes: {r['raw_notes']}\n"
            f"  Root Cause: {r['root_cause_summary']}\n"
            f"  Action: {r['recommended_action']}"
        )
        for r in scored
    ]
    context = "\n".join(context_blocks)

    resp = client.chat.completions.create(
        model=CHAT_MODEL,
        temperature=0.1,
        messages=[
            {
                "role": "system",
                "content": (
                    "You are a manufacturing quality analyst at ABC Motors. Answer strictly "
                    "from the provided inspection context. Cite production_order_id and VINs."
                ),
            },
            {
                "role": "user",
                "content": f"Context:\n{context}\n\nQuestion: {question}",
            },
        ],
    )
    return resp.choices[0].message.content, scored


if __name__ == "__main__":
    import sys

    q = " ".join(sys.argv[1:]) or "Which vehicles had paint defects and what corrective actions were recommended?"
    ans, docs = answer_quality_question(q, use_snowflake=bool(os.getenv("SNOWFLAKE_ACCOUNT")))
    print(ans)
    print("\nSources:", [d["production_order_id"] for d in docs])
