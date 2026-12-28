"""Milestone M2 Checkpoint: Streaming validation, 4-code DLQ quarantine, and idempotent dedupe."""
from __future__ import annotations

import importlib
import json
import os
from pathlib import Path
import sqlite3
import sys

APP_DIR = Path(os.environ.get("RANKSTREAM_APP_DIR", "/app")).resolve()
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))


def test_m2_dlq_and_dedupe(tmp_path):
    runner = importlib.import_module("pipeline.runner")
    imp = {
        "event_id": "m2_i1",
        "partition_id": 0,
        "offset_seq": 1,
        "event_type": "impression",
        "session_id": "s1",
        "query_text": "wireless headphones",
        "item_id": "it1",
        "item_title": "Wireless Headphones",
        "rank_pos": 1,
        "event_ts_utc": 1000,
    }
    bad_ts = dict(imp, event_id="m2_bad_ts", offset_seq=2, event_ts_utc=-5)
    bad_et = dict(imp, event_id="m2_bad_et", offset_seq=3, event_type="scroll")
    bad_sc = dict(imp, event_id="m2_bad_sc", offset_seq=4, rank_pos=0)

    stream = tmp_path / "m2.jsonl"
    stream.write_text(
        "\n".join(
            [
                "{broken",
                json.dumps(bad_ts),
                json.dumps(bad_et),
                json.dumps(bad_sc),
                json.dumps(imp),
                json.dumps(imp),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    work = tmp_path / "work"
    runner.run_pipeline(stream, work, batch_size=2)

    dlq = [
        json.loads(l)
        for l in (work / "dead_letter_events.jsonl").read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]
    assert {d["error_code"] for d in dlq} == {
        "MALFORMED_JSON",
        "NEGATIVE_TIMESTAMP",
        "UNKNOWN_EVENT_TYPE",
        "INVALID_SCHEMA",
    }

    conn = sqlite3.connect(str(work / "state.sqlite"))
    try:
        cnt = conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]
    finally:
        conn.close()
    assert cnt == 1
