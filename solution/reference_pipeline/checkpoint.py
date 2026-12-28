"""Atomic SQLite WAL per-partition checkpoint persistence."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import sqlite3


def update_partition_checkpoints(
    conn: sqlite3.Connection, partition_max_offsets: dict[int, int]
) -> None:
    """Atomically advance per-partition checkpoints inside the active WAL transaction."""
    if not partition_max_offsets:
        return

    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for part_id, batch_max_off in sorted(partition_max_offsets.items()):
        existing = conn.execute(
            "SELECT last_offset FROM pipeline_checkpoints WHERE partition_id = ?",
            (part_id,),
        ).fetchone()
        new_last_off = max(int(existing[0]), int(batch_max_off)) if existing is not None else int(batch_max_off)
        part_count = int(
            conn.execute(
                "SELECT COUNT(*) FROM raw_events WHERE partition_id = ?",
                (part_id,),
            ).fetchone()[0]
        )
        state_hash = hashlib.sha256(
            f"p={part_id}|off={new_last_off}|cnt={part_count}".encode("utf-8")
        ).hexdigest()
        conn.execute(
            """
            INSERT INTO pipeline_checkpoints (partition_id, last_offset, state_hash, updated_at_utc)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(partition_id) DO UPDATE SET
                last_offset = MAX(pipeline_checkpoints.last_offset, excluded.last_offset),
                state_hash = excluded.state_hash,
                updated_at_utc = excluded.updated_at_utc
            """,
            (part_id, new_last_off, state_hash, now_utc),
        )
