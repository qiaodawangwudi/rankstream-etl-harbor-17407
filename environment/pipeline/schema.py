"""Shared data types, tokenization, hashing, and legacy database bootstrap."""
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


def init_legacy_db(db_path: Path) -> sqlite3.Connection:
    """Legacy SQLite connection without WAL mode or composite dedupe keys."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS raw_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT,
            partition_id INTEGER,
            offset_seq INTEGER,
            event_type TEXT,
            session_id TEXT,
            query_text TEXT,
            query_hash TEXT,
            item_id TEXT,
            rank_pos INTEGER,
            event_ts_utc INTEGER,
            dwell_ms INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS session_state (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            imp_event_id TEXT,
            session_id TEXT,
            item_id TEXT,
            query_hash TEXT,
            rank_pos INTEGER,
            imp_ts_utc INTEGER,
            click_count INTEGER DEFAULT 0,
            dwell_ms INTEGER DEFAULT 0,
            evicted INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS item_features (
            item_id TEXT,
            query_hash TEXT,
            query_text TEXT,
            impressions INTEGER,
            clicks INTEGER,
            pos_weighted_ctr REAL,
            bm25_score REAL,
            final_score REAL
        );
        CREATE TABLE IF NOT EXISTS index_versions (
            version_id TEXT,
            sha256_manifest TEXT,
            row_count INTEGER,
            is_current INTEGER,
            published_at_utc TEXT
        );
        CREATE TABLE IF NOT EXISTS pipeline_checkpoints (
            partition_id INTEGER,
            last_offset INTEGER,
            state_hash TEXT,
            updated_at_utc TEXT
        );
        """
    )
    return conn
