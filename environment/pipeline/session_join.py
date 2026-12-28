"""Legacy unbounded-memory batch session joiner (intentionally unrefactored baseline).

Known production defects:
1. Materializes full event copies and redundant per-session lookup archives in Python RAM,
   exceeding the 32 MB tracemalloc heap budget on the 60,000-event stream.
2. Processes isolated naive slices with no watermark buffer, silently dropping cross-batch
   and out-of-order clicks.
3. Fails to cap multiple clicks per unique impression.
"""
from __future__ import annotations

from collections import defaultdict


def join_sessions_legacy(events: list[dict], slice_size: int = 2000) -> tuple[list[dict], dict[str, str]]:
    """Naive chunked in-memory join that retains full debug history in RAM."""
    joined_rows: list[dict] = []
    catalog: dict[str, str] = {}
    # Legacy debug buffer intentionally retains copies of all chunks in memory
    retained_audit_snapshots: list[dict] = []

    for start in range(0, len(events), slice_size):
        chunk = events[start : start + slice_size]
        local_imps: dict[tuple[str, str, str], list[dict]] = defaultdict(list)

        for evt in chunk:
            retained_audit_snapshots.append(dict(evt))
            if evt.get("item_title") or evt.get("item_tags"):
                tags = evt.get("item_tags", "")
                if isinstance(tags, list):
                    tags = " ".join(str(t) for t in tags)
                catalog[evt["item_id"]] = f"{evt.get('item_title', '')} {tags}".strip()

            if evt["event_type"] == "impression":
                row = {
                    "imp_event_id": evt["event_id"],
                    "session_id": evt["session_id"],
                    "item_id": evt["item_id"],
                    "query_hash": evt["query_hash"],
                    "query_text": evt["query_text"],
                    "rank_pos": int(evt["rank_pos"]),
                    "imp_ts_utc": int(evt["event_ts_utc"]),
                    "click_count": 0,
                    "dwell_ms": 0,
                }
                local_imps[(evt["session_id"], evt["item_id"], evt["query_hash"])].append(row)
                joined_rows.append(row)
            elif evt["event_type"] == "click":
                key = (evt["session_id"], evt["item_id"], evt["query_hash"])
                # Drops clicks whose impression was in a previous chunk or arrives later
                candidates = local_imps.get(key, [])
                if candidates:
                    candidates[-1]["click_count"] += 1  # No 1-click cap per impression
                    candidates[-1]["dwell_ms"] += int(evt.get("dwell_ms", 0))

    # Keep snapshot reference alive until return to expose unbounded-memory defect
    _ = len(retained_audit_snapshots)
    return joined_rows, catalog
