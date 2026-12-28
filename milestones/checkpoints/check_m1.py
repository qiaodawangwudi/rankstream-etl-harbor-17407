"""Milestone M1 Checkpoint: Deterministic 60k stream generation and environment integrity."""
from __future__ import annotations

import hashlib
import importlib
import os
from pathlib import Path
import sys

APP_DIR = Path(os.environ.get("RANKSTREAM_APP_DIR", "/app")).resolve()
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))


def test_m1_stream_determinism_and_composition(tmp_path):
    seed_mod = importlib.import_module("pipeline.seed_events")
    p1 = tmp_path / "m1_a.jsonl"
    p2 = tmp_path / "m1_b.jsonl"
    r1 = seed_mod.generate_stream(p1, seed=202608394, count=3000)
    r2 = seed_mod.generate_stream(p2, seed=202608394, count=3000)
    assert r1["sha256"] == r2["sha256"]
    assert hashlib.sha256(p1.read_bytes()).hexdigest() == r1["sha256"]
    assert r1["malformed_injected"] >= 4
    assert r1["duplicates_injected"] > 0
    assert r1["out_of_order_injected"] > 0
