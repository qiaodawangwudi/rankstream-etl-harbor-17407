"""Two-phase staged serving index publisher with SHA-256 manifest and atomic CURRENT swap."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3

from pipeline.features import (
    CTR_ALPHA,
    CTR_BETA,
    compute_final_score,
    score_bm25,
)
from pipeline.schema import compute_query_hash, tokenize


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def publish_serving_index(
    conn: sqlite3.Connection,
    work_dir: Path,
    feature_rows: list[dict],
    item_docs: dict[str, tuple[str, int]],
    term_freqs: dict[str, dict[str, int]],
    avgdl: float,
    fail_during_index: bool = False,
) -> str:
    """Build a versioned serving_index.sqlite in staging, verify SHA-256, and atomically swap CURRENT."""
    serving_dir = work_dir / "serving"
    versions_dir = serving_dir / "versions"
    versions_dir.mkdir(parents=True, exist_ok=True)

    next_seq = int(conn.execute("SELECT COUNT(*) FROM index_versions").fetchone()[0]) + 1
    content_sig = hashlib.sha256(
        json.dumps(feature_rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:12]
    version_id = f"v_{next_seq:04d}_{content_sig}"
    stage_dir = versions_dir / f".staging_{version_id}"
    final_dir = versions_dir / version_id

    if stage_dir.exists():
        shutil.rmtree(stage_dir)
    stage_dir.mkdir(parents=True, exist_ok=True)
    stage_db = stage_dir / "serving_index.sqlite"

    idx_conn = sqlite3.connect(str(stage_db))
    try:
        idx_conn.executescript(
            """
            CREATE TABLE item_docs (
                item_id TEXT PRIMARY KEY,
                doc_text TEXT NOT NULL,
                doc_len INTEGER NOT NULL
            );
            CREATE TABLE inverted_index (
                token TEXT NOT NULL,
                item_id TEXT NOT NULL,
                tf INTEGER NOT NULL,
                PRIMARY KEY (token, item_id)
            );
            CREATE TABLE corpus_stats (
                key TEXT PRIMARY KEY,
                value REAL NOT NULL
            );
            CREATE TABLE item_features (
                item_id TEXT NOT NULL,
                query_hash TEXT NOT NULL,
                query_text TEXT NOT NULL,
                impressions INTEGER NOT NULL,
                clicks INTEGER NOT NULL,
                pos_weighted_ctr REAL NOT NULL,
                bm25_score REAL NOT NULL,
                final_score REAL NOT NULL,
                PRIMARY KEY (item_id, query_hash)
            );
            CREATE INDEX idx_inv_token ON inverted_index (token);
            CREATE INDEX idx_feat_query ON item_features (query_hash);
            """
        )

        idx_conn.executemany(
            "INSERT INTO item_docs (item_id, doc_text, doc_len) VALUES (?, ?, ?)",
            [(item_id, text, doc_len) for item_id, (text, doc_len) in sorted(item_docs.items())],
        )

        inv_rows: list[tuple[str, str, int]] = []
        for item_id, tf_map in sorted(term_freqs.items()):
            for tok, tf in sorted(tf_map.items()):
                inv_rows.append((tok, item_id, int(tf)))
        idx_conn.executemany(
            "INSERT INTO inverted_index (token, item_id, tf) VALUES (?, ?, ?)",
            inv_rows,
        )

        idx_conn.executemany(
            "INSERT INTO corpus_stats (key, value) VALUES (?, ?)",
            [("num_docs", float(len(item_docs))), ("avgdl", float(avgdl))],
        )

        if fail_during_index:
            idx_conn.close()
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise RuntimeError("Simulated index build failure")

        idx_conn.executemany(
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
        idx_conn.commit()
    finally:
        try:
            idx_conn.close()
        except Exception:
            pass

    digest = _sha256_file(stage_db)
    published_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    manifest = {
        "version_id": version_id,
        "index_file": "serving_index.sqlite",
        "sha256": digest,
        "row_count": len(feature_rows),
        "published_at_utc": published_at,
    }
    (stage_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
        newline="\n",
    )

    if final_dir.exists():
        shutil.rmtree(final_dir)
    os.replace(str(stage_dir), str(final_dir))

    # Verify promoted artifact hash before flipping live pointers
    promoted_db = final_dir / "serving_index.sqlite"
    if _sha256_file(promoted_db) != digest:
        raise RuntimeError("Promoted serving index failed SHA-256 verification")

    # Atomically update index_versions in state.sqlite
    conn.execute("BEGIN IMMEDIATE;")
    try:
        conn.execute("UPDATE index_versions SET is_current = 0 WHERE is_current = 1;")
        conn.execute(
            """
            INSERT OR REPLACE INTO index_versions
            (version_id, sha256_manifest, row_count, is_current, published_at_utc)
            VALUES (?, ?, ?, 1, ?)
            """,
            (version_id, digest, len(feature_rows), published_at),
        )
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise

    # Atomic CURRENT pointer swap
    tmp_current = serving_dir / ".CURRENT.tmp"
    tmp_current.write_text(version_id + "\n", encoding="utf-8", newline="\n")
    os.replace(str(tmp_current), str(serving_dir / "CURRENT"))
    return version_id


def query_top_k(work_dir: str | Path, query_text: str, k: int = 10) -> list[dict]:
    """Query strictly from the active serving version pointed to by serving/CURRENT."""
    serving_dir = Path(work_dir) / "serving"
    current_ptr = serving_dir / "CURRENT"
    if not current_ptr.exists():
        raise FileNotFoundError(f"Active serving CURRENT pointer missing: {current_ptr}")

    version_id = current_ptr.read_text(encoding="utf-8").strip()
    version_dir = serving_dir / "versions" / version_id
    manifest_path = version_dir / "manifest.json"
    db_path = version_dir / "serving_index.sqlite"
    if not manifest_path.exists() or not db_path.exists():
        raise FileNotFoundError(f"Active version artifacts missing for {version_id}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if _sha256_file(db_path) != manifest["sha256"]:
        raise RuntimeError(f"Serving index SHA-256 mismatch for version {version_id}")

    q_hash = compute_query_hash(query_text)
    q_tokens = sorted(set(tokenize(query_text)))

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        stats = dict(conn.execute("SELECT key, value FROM corpus_stats").fetchall())
        num_docs = int(stats.get("num_docs", 0.0))
        avgdl = float(stats.get("avgdl", 1.0))

        # Candidate items from matching tokens in inverted_index plus direct feature rows
        candidates: set[str] = set()
        doc_freqs: dict[str, int] = {}
        item_tfs: dict[str, dict[str, int]] = {}

        if q_tokens:
            placeholders = ",".join("?" for _ in q_tokens)
            for tok, df in conn.execute(
                f"SELECT token, COUNT(*) FROM inverted_index WHERE token IN ({placeholders}) GROUP BY token",
                q_tokens,
            ).fetchall():
                doc_freqs[tok] = int(df)

            for tok, item_id, tf in conn.execute(
                f"SELECT token, item_id, tf FROM inverted_index WHERE token IN ({placeholders})",
                q_tokens,
            ).fetchall():
                candidates.add(item_id)
                item_tfs.setdefault(item_id, {})[tok] = int(tf)

        feat_map: dict[str, tuple[int, int, float]] = {}
        for item_id, imps, clicks, ctr in conn.execute(
            "SELECT item_id, impressions, clicks, pos_weighted_ctr FROM item_features WHERE query_hash = ?",
            (q_hash,),
        ).fetchall():
            candidates.add(item_id)
            feat_map[item_id] = (int(imps), int(clicks), float(ctr))

        if not candidates:
            return []

        cand_list = sorted(candidates)
        ph_c = ",".join("?" for _ in cand_list)
        doc_lens = dict(
            conn.execute(
                f"SELECT item_id, doc_len FROM item_docs WHERE item_id IN ({ph_c})",
                cand_list,
            ).fetchall()
        )
    finally:
        conn.close()

    prior_ctr = round(CTR_ALPHA / CTR_BETA, 6)
    scored: list[dict] = []
    for item_id in cand_list:
        doc_len = int(doc_lens.get(item_id, 1))
        bm25 = score_bm25(q_tokens, item_tfs.get(item_id, {}), doc_len, num_docs, avgdl, doc_freqs)
        if item_id in feat_map:
            imps, clicks, ctr = feat_map[item_id]
        else:
            imps, clicks, ctr = 0, 0, prior_ctr
        final = compute_final_score(bm25, ctr)
        scored.append(
            {
                "item_id": item_id,
                "bm25_score": bm25,
                "pos_weighted_ctr": ctr,
                "final_score": final,
                "impressions": imps,
                "clicks": clicks,
            }
        )

    scored.sort(key=lambda r: (-r["final_score"], -r["impressions"], r["item_id"]))
    return scored[:k]
