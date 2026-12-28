"""Legacy in-place serving index builder (intentionally unrefactored baseline).

Known production defects:
1. Truncates and overwrites serving_index.sqlite directly in place.
2. Any fault mid-build (fail_during_index=True) leaves the live serving index empty/corrupted.
3. Produces no versioned staging directories, no SHA-256 manifest, and no atomic CURRENT pointer.
"""
from __future__ import annotations

from pathlib import Path
import sqlite3

from pipeline.schema import compute_query_hash


def publish_index_legacy(
    work_dir: Path,
    feature_rows: list[dict],
    catalog: dict[str, str],
    fail_during_index: bool = False,
) -> str:
    """Destructively overwrite serving_index.sqlite in place."""
    serving_dir = work_dir / "serving"
    serving_dir.mkdir(parents=True, exist_ok=True)
    db_path = serving_dir / "serving_index.sqlite"

    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        DROP TABLE IF EXISTS item_features;
        CREATE TABLE item_features (
            item_id TEXT,
            query_hash TEXT,
            query_text TEXT,
            impressions INTEGER,
            clicks INTEGER,
            pos_weighted_ctr REAL,
            bm25_score REAL,
            final_score REAL
        );
        """
    )
    conn.commit()  # Live table is now wiped before new rows are inserted!

    if fail_during_index:
        conn.close()
        raise RuntimeError("Simulated index build failure")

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
    conn.commit()
    conn.close()
    return "legacy_inplace"


def query_top_k(work_dir: str | Path, query_text: str, k: int = 10) -> list[dict]:
    """Legacy query helper reading directly from the in-place SQLite index."""
    db_path = Path(work_dir) / "serving" / "serving_index.sqlite"
    if not db_path.exists():
        raise FileNotFoundError(f"Serving index not found: {db_path}")
    q_hash = compute_query_hash(query_text)
    conn = sqlite3.connect(str(db_path))
    rows = conn.execute(
        """
        SELECT item_id, bm25_score, pos_weighted_ctr, final_score, impressions, clicks
        FROM item_features
        WHERE query_hash = ?
        ORDER BY final_score DESC, impressions DESC, item_id ASC
        LIMIT ?
        """,
        (q_hash, k),
    ).fetchall()
    conn.close()
    return [
        {
            "item_id": r[0],
            "bm25_score": float(r[1]),
            "pos_weighted_ctr": float(r[2]),
            "final_score": float(r[3]),
            "impressions": int(r[4]),
            "clicks": int(r[5]),
        }
        for r in rows
    ]
