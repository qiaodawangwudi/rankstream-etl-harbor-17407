"""Milestone M3 Checkpoint: Bounded-memory watermark session join & exact CTR/BM25 features."""
from __future__ import annotations

import gc
import importlib
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
import tracemalloc

APP_DIR = Path(os.environ.get("RANKSTREAM_APP_DIR", "/app")).resolve()
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))


def test_m3_watermark_join_ctr_and_memory(tmp_path):
    runner = importlib.import_module("pipeline.runner")
    seed_mod = importlib.import_module("pipeline.seed_events")

    # 1. Out-of-order click arriving before impression + exact position-weighted CTR
    q = "ergonomic office chair"
    stream = tmp_path / "m3_ooo.jsonl"
    stream.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "event_id": "m3_clk",
                        "partition_id": 0,
                        "offset_seq": 1,
                        "event_type": "click",
                        "session_id": "s1",
                        "query_text": q,
                        "item_id": "c1",
                        "rank_pos": 3,
                        "event_ts_utc": 2050,
                        "dwell_ms": 4000,
                    }
                ),
                json.dumps(
                    {
                        "event_id": "m3_imp",
                        "partition_id": 0,
                        "offset_seq": 2,
                        "event_type": "impression",
                        "session_id": "s1",
                        "query_text": q,
                        "item_id": "c1",
                        "item_title": "Ergonomic Mesh Office Chair",
                        "rank_pos": 3,
                        "event_ts_utc": 2000,
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    work = tmp_path / "work_ooo"
    runner.run_pipeline(stream, work, batch_size=1, watermark_sec=300)

    conn = sqlite3.connect(str(work / "state.sqlite"))
    try:
        row = conn.execute(
            "SELECT impressions, clicks, pos_weighted_ctr, bm25_score FROM item_features WHERE item_id='c1'"
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    w3 = 1.0 / math.log2(4)
    exp_ctr = round((0.05 + w3) / (1.0 + w3), 6)
    assert row[0] == 1 and row[1] == 1
    assert math.isclose(row[2], exp_ctr, abs_tol=1e-6)
    assert row[3] > 0.0

    # 2. Bounded memory on 15k events
    big = tmp_path / "m3_15k.jsonl"
    seed_mod.generate_stream(big, seed=12345, count=15000)
    gc.collect()
    tracemalloc.start()
    try:
        runner.run_pipeline(big, tmp_path / "work_big", batch_size=2000)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak <= 32 * 1024 * 1024
