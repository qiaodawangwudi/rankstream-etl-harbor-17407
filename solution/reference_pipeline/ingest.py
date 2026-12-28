"""Streaming batch ingestion with strict schema validation, DLQ routing, and idempotent dedupe."""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from typing import Iterator

from pipeline.schema import compute_query_hash, normalize_query

VALID_EVENT_TYPES = {"impression", "click"}


def _is_valid_int(val: object) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_non_empty_str(val: object) -> bool:
    return isinstance(val, str) and val.strip() != ""


def validate_raw_line(line_no: int, raw_bytes: bytes) -> tuple[dict | None, dict | None]:
    """Validate a single JSONL line; returns (event_dict, None) or (None, dlq_dict)."""
    try:
        raw_text = raw_bytes.decode("utf-8").rstrip("\r\n")
    except UnicodeDecodeError:
        preview = raw_bytes[:160].decode("utf-8", errors="replace").rstrip("\r\n")
        return None, {
            "line_no": line_no,
            "error_code": "MALFORMED_JSON",
            "raw_preview": preview,
        }

    preview = raw_text[:160]
    try:
        obj = json.loads(raw_text)
    except (json.JSONDecodeError, ValueError):
        return None, {
            "line_no": line_no,
            "error_code": "MALFORMED_JSON",
            "raw_preview": preview,
        }

    if not isinstance(obj, dict):
        return None, {
            "line_no": line_no,
            "error_code": "MALFORMED_JSON",
            "raw_preview": preview,
        }

    ts = obj.get("event_ts_utc")
    if isinstance(ts, (int, float)) and not isinstance(ts, bool) and ts < 0:
        return None, {
            "line_no": line_no,
            "error_code": "NEGATIVE_TIMESTAMP",
            "raw_preview": preview,
        }

    et = obj.get("event_type")
    if isinstance(et, str) and et not in VALID_EVENT_TYPES:
        return None, {
            "line_no": line_no,
            "error_code": "UNKNOWN_EVENT_TYPE",
            "raw_preview": preview,
        }

    dwell = obj.get("dwell_ms", 0)
    if dwell is None:
        dwell = 0

    if not (
        _is_non_empty_str(obj.get("event_id"))
        and _is_non_empty_str(obj.get("session_id"))
        and _is_non_empty_str(obj.get("query_text"))
        and _is_non_empty_str(obj.get("item_id"))
        and et in VALID_EVENT_TYPES
        and _is_valid_int(obj.get("partition_id"))
        and obj["partition_id"] >= 0
        and _is_valid_int(obj.get("offset_seq"))
        and obj["offset_seq"] >= 0
        and _is_valid_int(ts)
        and ts >= 0
        and _is_valid_int(obj.get("rank_pos"))
        and obj["rank_pos"] >= 1
        and _is_valid_int(dwell)
        and dwell >= 0
    ):
        return None, {
            "line_no": line_no,
            "error_code": "INVALID_SCHEMA",
            "raw_preview": preview,
        }

    item_title = obj.get("item_title") or ""
    item_tags = obj.get("item_tags") or ""
    if isinstance(item_tags, list):
        item_tags_str = " ".join(str(t) for t in item_tags)
    else:
        item_tags_str = str(item_tags)
    doc_text = f"{item_title} {item_tags_str}".strip()

    norm_q = normalize_query(obj["query_text"])
    return (
        {
            "event_id": obj["event_id"].strip(),
            "partition_id": obj["partition_id"],
            "offset_seq": obj["offset_seq"],
            "event_type": et,
            "session_id": obj["session_id"].strip(),
            "query_text": norm_q,
            "query_hash": compute_query_hash(norm_q),
            "item_id": obj["item_id"].strip(),
            "rank_pos": obj["rank_pos"],
            "event_ts_utc": ts,
            "dwell_ms": dwell,
            "doc_text": doc_text,
        },
        None,
    )


def iter_validated_batches(
    input_path: Path, batch_size: int = 2000
) -> Iterator[tuple[int, list[dict], list[dict]]]:
    """Stream JSONL file in bounded batches without loading the whole file into memory."""
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")

    batch_num = 0
    valid_batch: list[dict] = []
    dlq_batch: list[dict] = []
    lines_in_batch = 0

    with open(input_path, "rb") as fh:
        for line_no, raw_bytes in enumerate(fh, start=1):
            if not raw_bytes.strip():
                continue
            evt, dlq = validate_raw_line(line_no, raw_bytes)
            if evt is not None:
                valid_batch.append(evt)
            elif dlq is not None:
                dlq_batch.append(dlq)
            lines_in_batch += 1
            if lines_in_batch >= batch_size:
                batch_num += 1
                yield batch_num, valid_batch, dlq_batch
                valid_batch = []
                dlq_batch = []
                lines_in_batch = 0

    if valid_batch or dlq_batch:
        batch_num += 1
        yield batch_num, valid_batch, dlq_batch


def record_new_dlq_in_tx(conn: sqlite3.Connection, dlq_batch: list[dict]) -> list[dict]:
    """Filter DLQ records against dead_letter_seen inside the active DB transaction."""
    newly_added: list[dict] = []
    for rec in dlq_batch:
        cur = conn.execute(
            "INSERT OR IGNORE INTO dead_letter_seen (line_no, error_code) VALUES (?, ?)",
            (rec["line_no"], rec["error_code"]),
        )
        if cur.rowcount == 1:
            newly_added.append(rec)
    return newly_added


def append_dlq_file(work_dir: Path, records: list[dict]) -> None:
    """Append newly seen DLQ entries to dead_letter_events.jsonl cleanly."""
    dlq_path = work_dir / "dead_letter_events.jsonl"
    if not dlq_path.exists():
        dlq_path.write_text("", encoding="utf-8", newline="\n")
    if not records:
        return
    with open(dlq_path, "a", encoding="utf-8", newline="\n") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
