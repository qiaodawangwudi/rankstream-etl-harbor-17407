"""Legacy unweighted feature computation module (intentionally unrefactored baseline).

Known production defects:
1. Computes raw clicks / impressions instead of position-bias weighted smoothed CTR.
2. Uses naive term-overlap count instead of Okapi BM25 (k1=1.5, b=0.75).
"""
from __future__ import annotations

from collections import defaultdict

from pipeline.schema import normalize_query, tokenize


def compute_features_legacy(joined_rows: list[dict], catalog: dict[str, str]) -> list[dict]:
    """Compute naive unweighted CTR and simple overlap score."""
    grouped: dict[tuple[str, str], dict] = defaultdict(
        lambda: {"impressions": 0, "clicks": 0, "query_text": ""}
    )
    for row in joined_rows:
        key = (row["item_id"], row["query_hash"])
        g = grouped[key]
        g["impressions"] += 1
        g["clicks"] += int(row["click_count"])
        g["query_text"] = normalize_query(row["query_text"])

    results: list[dict] = []
    for (item_id, q_hash), g in grouped.items():
        imps = g["impressions"]
        clicks = g["clicks"]
        naive_ctr = round(clicks / max(imps, 1), 6)
        doc_tokens = set(tokenize(catalog.get(item_id, item_id)))
        q_tokens = set(tokenize(g["query_text"]))
        naive_bm25 = float(len(doc_tokens & q_tokens))
        final_score = round(0.5 * naive_bm25 + 0.5 * naive_ctr, 6)
        results.append(
            {
                "item_id": item_id,
                "query_hash": q_hash,
                "query_text": g["query_text"],
                "impressions": imps,
                "clicks": clicks,
                "pos_weighted_ctr": naive_ctr,
                "bm25_score": naive_bm25,
                "final_score": final_score,
            }
        )
    return results
