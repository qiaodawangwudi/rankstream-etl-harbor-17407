"""Refactored RankStream-ETL schema, WAL bootstrap, and deterministic text utilities."""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
from pathlib import Path
import re
import sqlite3

TOKEN_RE = re.compile(r"[a-z0-9]+")


def normalize_query(query_text: str) -> str:
    return " ".join(query_text.lower().split())


def compute_query_hash(query_text: str) -> str:
    norm = normalize_query(query_text)
    return hashlib.sha1(norm.encode("utf-8")).hexdigest()[:16]


def tokenize(text: str) -> list[str]:
    return TOKEN_RE.findall((text or "").lower())


@dataclass
class PipelineResult:
    valid_events: int = 0
    deduped_events: int = 0
    dlq_events: int = 0
    batches_committed: int = 0
    feature_rows: int = 0
    version_id: str = ""
    extra: dict = field(default_factory=dict)


def init_state_db(db_path: Path) -> sqlite3.Connection:
    """Initialize SQLite WAL state database with all 5 core tables and bounded-join indexes."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), isolation_level=None, timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA temp_store=MEMORY;")

    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS raw_events (
            event_id TEXT NOT NULL,
            partition_id INTEGER NOT NULL,
            offset_seq INTEGER NOT NULL,
            event_type TEXT NOT NULL,
            session_id TEXT NOT NULL,
            query_text TEXT NOT NULL,
            query_hash TEXT NOT NULL,
            item_id TEXT NOT NULL,
            rank_pos INTEGER NOT NULL,
            event_ts_utc INTEGER NOT NULL,
            dwell_ms INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (event_id, partition_id, offset_seq)
        );

        CREATE TABLE IF NOT EXISTS session_state (
            imp_event_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            item_id TEXT NOT NULL,
            query_hash TEXT NOT NULL,
            rank_pos INTEGER NOT NULL,
            imp_ts_utc INTEGER NOT NULL,
            click_count INTEGER NOT NULL DEFAULT 0,
            dwell_ms INTEGER NOT NULL DEFAULT 0,
            evicted INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS item_features (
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

        CREATE TABLE IF NOT EXISTS index_versions (
            version_id TEXT PRIMARY KEY,
            sha256_manifest TEXT NOT NULL,
            row_count INTEGER NOT NULL,
            is_current INTEGER NOT NULL DEFAULT 0,
            published_at_utc TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS pipeline_checkpoints (
            partition_id INTEGER PRIMARY KEY,
            last_offset INTEGER NOT NULL,
            state_hash TEXT NOT NULL,
            updated_at_utc TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS pending_clicks (
            click_event_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            item_id TEXT NOT NULL,
            query_hash TEXT NOT NULL,
            click_ts_utc INTEGER NOT NULL,
            dwell_ms INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS item_catalog (
            item_id TEXT PRIMARY KEY,
            doc_text TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS query_catalog (
            query_hash TEXT PRIMARY KEY,
            query_text TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS dead_letter_seen (
            line_no INTEGER PRIMARY KEY,
            error_code TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS watermark_meta (
            key TEXT PRIMARY KEY,
            value INTEGER NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_session_lookup
            ON session_state (session_id, item_id, query_hash, evicted, imp_ts_utc);
        CREATE INDEX IF NOT EXISTS idx_session_evict
            ON session_state (evicted, imp_ts_utc);
        CREATE INDEX IF NOT EXISTS idx_session_agg
            ON session_state (item_id, query_hash);
        CREATE INDEX IF NOT EXISTS idx_pending_lookup
            ON pending_clicks (session_id, item_id, query_hash, click_ts_utc);
        CREATE INDEX IF NOT EXISTS idx_raw_part
            ON raw_events (partition_id, offset_seq);
        """
    )
    return conn
