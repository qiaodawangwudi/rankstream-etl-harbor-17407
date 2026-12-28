"""Position-bias smoothed CTR and Okapi BM25 feature computation."""
from __future__ import annotations

from collections import Counter, defaultdict
import math
import sqlite3

from pipeline.schema import tokenize

BM25_K1 = 1.5
BM25_B = 0.75
CTR_ALPHA = 0.05
CTR_BETA = 1.0
WEIGHT_BM25 = 0.65
WEIGHT_CTR = 0.35


def position_weight(rank_pos: int) -> float:
    return 1.0 / math.log2(rank_pos + 1)


def compute_pos_weighted_ctr(sum_clicked_w: float, sum_imp_w: float) -> float:
    return round((CTR_ALPHA + sum_clicked_w) / (CTR_BETA + sum_imp_w), 6)


def compute_final_score(bm25_score: float, pos_weighted_ctr: float) -> float:
    return round(WEIGHT_BM25 * bm25_score + WEIGHT_CTR * (pos_weighted_ctr * 10.0), 6)


def build_bm25_structures(
    catalog_rows: list[tuple[str, str]]
) -> tuple[dict[str, tuple[str, int]], dict[str, dict[str, int]], dict[str, int], float]:
    """Build deterministic item document lengths, term frequencies, doc frequencies, and avgdl."""
    item_docs: dict[str, tuple[str, int]] = {}
    term_freqs: dict[str, dict[str, int]] = {}
    doc_freqs: dict[str, int] = defaultdict(int)
    total_len = 0

    for item_id, doc_text in catalog_rows:
        tokens = tokenize(doc_text) or tokenize(item_id)
        tf_map = dict(Counter(tokens))
        doc_len = len(tokens)
        item_docs[item_id] = (doc_text, doc_len)
        term_freqs[item_id] = tf_map
        total_len += doc_len
        for tok in tf_map:
            doc_freqs[tok] += 1

    num_docs = len(item_docs)
    avgdl = (total_len / num_docs) if num_docs > 0 else 1.0
    return item_docs, term_freqs, dict(doc_freqs), avgdl


def score_bm25(
    query_tokens: list[str],
    tf_map: dict[str, int],
    doc_len: int,
    num_docs: int,
    avgdl: float,
    doc_freqs: dict[str, int],
) -> float:
    if num_docs <= 0 or avgdl <= 0.0:
        return 0.0
    unique_tokens = sorted(set(query_tokens))
    total = 0.0
    denom_norm = BM25_K1 * (1.0 - BM25_B + BM25_B * (doc_len / avgdl))
    for tok in unique_tokens:
        tf = tf_map.get(tok, 0)
        if tf <= 0:
            continue
        df = doc_freqs.get(tok, 0)
        idf = math.log(1.0 + (num_docs - df + 0.5) / (df + 0.5))
        total += idf * (tf * (BM25_K1 + 1.0)) / (tf + denom_norm)
    return round(total, 6)


def recompute_item_features(conn: sqlite3.Connection) -> tuple[list[dict], dict[str, tuple[str, int]], dict[str, dict[str, int]], float]:
    """Recompute all item_features from SQLite session_state + item_catalog with minimal RAM."""
    catalog_rows = conn.execute(
        "SELECT item_id, doc_text FROM item_catalog ORDER BY item_id ASC"
    ).fetchall()
    query_map = dict(conn.execute("SELECT query_hash, query_text FROM query_catalog").fetchall())
    item_docs, term_freqs, doc_freqs, avgdl = build_bm25_structures(catalog_rows)
    num_docs = len(item_docs)

    # Pre-aggregate compactly in SQL to avoid loading 60k raw session rows into Python memory
    agg_rows = conn.execute(
        """
        SELECT item_id, query_hash, rank_pos, click_count, COUNT(*) AS cnt
        FROM session_state
        GROUP BY item_id, query_hash, rank_pos, click_count
        """
    ).fetchall()

    acc: dict[tuple[str, str], list] = {}
    for item_id, q_hash, rank_pos, click_count, cnt in agg_rows:
        key = (item_id, q_hash)
        entry = acc.get(key)
        if entry is None:
            entry = [0, 0, 0.0, 0.0]  # imps, clicks, sum_imp_w, sum_clicked_w
            acc[key] = entry
        w = position_weight(int(rank_pos))
        c_cnt = int(cnt)
        entry[0] += c_cnt
        entry[2] += w * c_cnt
        if int(click_count) > 0:
            entry[1] += c_cnt
            entry[3] += w * c_cnt

    feature_rows: list[dict] = []
    for (item_id, q_hash) in sorted(acc.keys()):
        imps, clicks, sum_imp_w, sum_clicked_w = acc[(item_id, q_hash)]
        q_text = query_map.get(q_hash, "")
        q_tokens = tokenize(q_text)
        _, doc_len = item_docs.get(item_id, (item_id, 1))
        tf_map = term_freqs.get(item_id, {})
        ctr = compute_pos_weighted_ctr(sum_clicked_w, sum_imp_w)
        bm25 = score_bm25(q_tokens, tf_map, doc_len, num_docs, avgdl, doc_freqs)
        final = compute_final_score(bm25, ctr)
        feature_rows.append(
            {
                "item_id": item_id,
                "query_hash": q_hash,
                "query_text": q_text,
                "impressions": imps,
                "clicks": clicks,
                "pos_weighted_ctr": ctr,
                "bm25_score": bm25,
                "final_score": final,
            }
        )

    conn.execute("BEGIN IMMEDIATE;")
    try:
        conn.execute("DELETE FROM item_features;")
        conn.executemany(
            """
            INSERT INTO item_features
            (item_id, query_hash, query_text, impressions, clicks, pos_weighted_ctr, bm25_score, final_score)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    r["item_id"],
                    r["query_hash"],
                    r["query_text"],
                    r["impressions"],
                    r["clicks"],
                    r["pos_weighted_ctr"],
                    r["bm25_score"],
                    r["final_score"],
                )
                for r in feature_rows
            ],
        )
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise

    return feature_rows, item_docs, term_freqs, avgdl
