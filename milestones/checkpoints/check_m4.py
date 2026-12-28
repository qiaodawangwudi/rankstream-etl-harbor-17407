"""Milestone M4 Checkpoint: Atomic index publish/rollback and WAL crash-resume exact parity."""
from __future__ import annotations

import importlib
import os
from pathlib import Path
import sqlite3
import sys

import pytest

APP_DIR = Path(os.environ.get("RANKSTREAM_APP_DIR", "/app")).resolve()
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))


def test_m4_atomic_publish_rollback_and_crash_resume(tmp_path):
    runner = importlib.import_module("pipeline.runner")
    idx_mod = importlib.import_module("pipeline.index_builder")
    seed_mod = importlib.import_module("pipeline.seed_events")

    stream = tmp_path / "m4_4k.jsonl"
    seed_mod.generate_stream(stream, seed=999, count=4000)

    # Clean run
    work_clean = tmp_path / "work_clean"
    res_clean = runner.run_pipeline(stream, work_clean, batch_size=1000)
    top_clean = idx_mod.query_top_k(work_clean, "wireless noise canceling headphones", k=10)

    # Mid-index fault must preserve live CURRENT index
    with pytest.raises(RuntimeError):
        runner.run_pipeline(stream, work_clean, batch_size=1000, fail_during_index=True)
    assert (work_clean / "serving" / "CURRENT").read_text(encoding="utf-8").strip() == res_clean.version_id
    assert idx_mod.query_top_k(work_clean, "wireless noise canceling headphones", k=10) == top_clean

    # Crash after batch 2 + resume must match clean run identically
    work_crash = tmp_path / "work_crash"
    with pytest.raises(RuntimeError):
        runner.run_pipeline(stream, work_crash, batch_size=1000, fail_after_batch=2)
    runner.run_pipeline(stream, work_crash, batch_size=1000)

    c1 = sqlite3.connect(str(work_clean / "state.sqlite"))
    c2 = sqlite3.connect(str(work_crash / "state.sqlite"))
    try:
        f1 = c1.execute("SELECT * FROM item_features ORDER BY item_id, query_hash").fetchall()
        f2 = c2.execute("SELECT * FROM item_features ORDER BY item_id, query_hash").fetchall()
    finally:
        c1.close()
        c2.close()
    assert f1 == f2
    assert idx_mod.query_top_k(work_crash, "wireless noise canceling headphones", k=10) == top_clean
