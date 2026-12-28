"""Bounded-memory SQLite-backed watermark session joiner with out-of-order attribution."""
from __future__ import annotations

import sqlite3


def _get_max_seen_ts(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT value FROM watermark_meta WHERE key = 'max_seen_ts'").fetchone()
    return int(row[0]) if row is not None else 0


def _set_max_seen_ts(conn: sqlite3.Connection, val: int) -> None:
    conn.execute(
        """
        INSERT INTO watermark_meta (key, value) VALUES ('max_seen_ts', ?)
        ON CONFLICT(key) DO UPDATE SET value = MAX(value, excluded.value)
        """,
        (val,),
    )


def apply_batch_events(
    conn: sqlite3.Connection,
    valid_events: list[dict],
    watermark_sec: int = 300,
    session_timeout_sec: int = 1800,
) -> tuple[int, int, dict[int, int]]:
    """Deduplicate and join a batch inside an active SQLite transaction.

    Returns (accepted_count, duplicate_count, partition_max_offsets).
    """
    accepted = 0
    duplicates = 0
    partition_max: dict[int, int] = {}
    max_seen_ts = _get_max_seen_ts(conn)

    for evt in valid_events:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO raw_events
            (event_id, partition_id, offset_seq, event_type, session_id, query_text,
             query_hash, item_id, rank_pos, event_ts_utc, dwell_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                evt["event_id"],
                evt["partition_id"],
                evt["offset_seq"],
                evt["event_type"],
                evt["session_id"],
                evt["query_text"],
                evt["query_hash"],
                evt["item_id"],
                evt["rank_pos"],
                evt["event_ts_utc"],
                evt["dwell_ms"],
            ),
        )
        if cur.rowcount == 0:
            duplicates += 1
            continue

        accepted += 1
        part = evt["partition_id"]
        off = evt["offset_seq"]
        if part not in partition_max or off > partition_max[part]:
            partition_max[part] = off

        ts = evt["event_ts_utc"]
        if ts > max_seen_ts:
            max_seen_ts = ts

        # Maintain deterministic query and item document catalogs
        conn.execute(
            "INSERT OR IGNORE INTO query_catalog (query_hash, query_text) VALUES (?, ?)",
            (evt["query_hash"], evt["query_text"]),
        )
        if evt["doc_text"]:
            conn.execute(
                """
                INSERT INTO item_catalog (item_id, doc_text) VALUES (?, ?)
                ON CONFLICT(item_id) DO UPDATE SET doc_text = excluded.doc_text
                WHERE length(excluded.doc_text) >= length(item_catalog.doc_text)
                """,
                (evt["item_id"], evt["doc_text"]),
            )
        else:
            conn.execute(
                "INSERT OR IGNORE INTO item_catalog (item_id, doc_text) VALUES (?, ?)",
                (evt["item_id"], evt["item_id"]),
            )

        if evt["event_type"] == "impression":
            conn.execute(
                """
                INSERT OR IGNORE INTO session_state
                (imp_event_id, session_id, item_id, query_hash, rank_pos, imp_ts_utc, click_count, dwell_ms, evicted)
                VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0)
                """,
                (
                    evt["event_id"],
                    evt["session_id"],
                    evt["item_id"],
                    evt["query_hash"],
                    evt["rank_pos"],
                    ts,
                ),
            )
            # Match any buffered out-of-order clicks that arrived slightly before this impression
            matched = conn.execute(
                """
                SELECT click_event_id, dwell_ms FROM pending_clicks
                WHERE session_id = ? AND item_id = ? AND query_hash = ?
                  AND click_ts_utc >= ? AND (click_ts_utc - ?) <= ?
                """,
                (
                    evt["session_id"],
                    evt["item_id"],
                    evt["query_hash"],
                    ts,
                    ts,
                    session_timeout_sec,
                ),
            ).fetchall()
            if matched:
                max_dwell = max(int(m[1]) for m in matched)
                conn.execute(
                    """
                    UPDATE session_state
                    SET click_count = 1, dwell_ms = MAX(dwell_ms, ?)
                    WHERE imp_event_id = ?
                    """,
                    (max_dwell, evt["event_id"]),
                )
                conn.executemany(
                    "DELETE FROM pending_clicks WHERE click_event_id = ?",
                    [(m[0],) for m in matched],
                )
        else:
            # Click event: attribute to latest active matching impression (preferring unclicked)
            imp_row = conn.execute(
                """
                SELECT imp_event_id FROM session_state
                WHERE session_id = ? AND item_id = ? AND query_hash = ?
                  AND evicted = 0
                  AND imp_ts_utc <= ?
                  AND (? - imp_ts_utc) <= ?
                ORDER BY click_count ASC, imp_ts_utc DESC, imp_event_id DESC
                LIMIT 1
                """,
                (
                    evt["session_id"],
                    evt["item_id"],
                    evt["query_hash"],
                    ts,
                    ts,
                    session_timeout_sec,
                ),
            ).fetchone()
            if imp_row is not None:
                conn.execute(
                    """
                    UPDATE session_state
                    SET click_count = 1, dwell_ms = MAX(dwell_ms, ?)
                    WHERE imp_event_id = ?
                    """,
                    (evt["dwell_ms"], imp_row[0]),
                )
            else:
                evict_cutoff = max_seen_ts - session_timeout_sec - watermark_sec
                if ts >= evict_cutoff:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO pending_clicks
                        (click_event_id, session_id, item_id, query_hash, click_ts_utc, dwell_ms)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            evt["event_id"],
                            evt["session_id"],
                            evt["item_id"],
                            evt["query_hash"],
                            ts,
                            evt["dwell_ms"],
                        ),
                    )

    # Advance watermark eviction to bound active session join state
    evict_before = max_seen_ts - session_timeout_sec - watermark_sec
    if evict_before > 0:
        conn.execute(
            "UPDATE session_state SET evicted = 1 WHERE evicted = 0 AND imp_ts_utc < ?",
            (evict_before,),
        )
        conn.execute(
            "DELETE FROM pending_clicks WHERE click_ts_utc < ?",
            (evict_before,),
        )
    _set_max_seen_ts(conn, max_seen_ts)
    return accepted, duplicates, partition_max
