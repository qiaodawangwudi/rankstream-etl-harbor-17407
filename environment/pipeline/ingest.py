"""Legacy monolithic ingestion module (intentionally unrefactored baseline).

Known production defects:
1. Loads the entire JSONL file into memory at once instead of streaming batches.
2. Crashes immediately on malformed JSON, negative timestamps, unknown event types,
   or invalid schema records instead of routing them to dead_letter_events.jsonl.
3. Performs no (event_id, partition_id, offset_seq) deduplication.
"""
from __future__ import annotations

import json
from pathlib import Path

from pipeline.schema import compute_query_hash


def ingest_all_legacy(input_path: Path) -> list[dict]:
    """Load and parse every line eagerly in memory without validation or dedupe."""
    raw_lines = input_path.read_text(encoding="utf-8").splitlines()
    events: list[dict] = []
    for line_no, raw in enumerate(raw_lines, start=1):
        if not raw.strip():
            continue
        obj = json.loads(raw)  # Crashes on MALFORMED_JSON
        if obj["event_ts_utc"] < 0:
            raise ValueError(f"Negative timestamp at line {line_no}")
        if obj["event_type"] not in ("impression", "click"):
            raise ValueError(f"Unsupported event_type {obj['event_type']} at line {line_no}")
        obj["query_hash"] = compute_query_hash(obj["query_text"])
        obj["_raw_copy"] = raw
        events.append(obj)
    return events
