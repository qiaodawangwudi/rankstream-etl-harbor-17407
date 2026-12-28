"""Independent 14-test black-box, performance, fault-injection, and anti-cheat verifier for RankStream-ETL."""
from __future__ import annotations

import gc
import hashlib
import importlib
import json
import math
import os
from pathlib import Path
import random
import re
import sqlite3
import sys
import tracemalloc

import pytest

APP_DIR = Path(os.environ.get("RANKSTREAM_APP_DIR", "/app")).resolve()
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))


def _load_pipeline_api():
    """Import public entrypoints from the workspace under test."""
    runner = importlib.import_module("pipeline.runner")
    index_builder = importlib.import_module("pipeline.index_builder")
    seed_events = importlib.import_module("pipeline.seed_events")
    return runner.run_pipeline, index_builder.query_top_k, seed_events.generate_stream


def _write_jsonl(path: Path, lines: list[str | dict]) -> Path:
    out = []
    for item in lines:
        if isinstance(item, dict):
            out.append(json.dumps(item, separators=(",", ":")))
        else:
            out.append(item)
    path.write_text("\n".join(out) + "\n", encoding="utf-8", newline="\n")
    return path


def _norm_q_hash(q: str) -> str:
    norm = " ".join(q.lower().split())
    return hashlib.sha1(norm.encode("utf-8")).hexdigest()[:16]


def _ref_tokenize(text: str) -> list[str]:
    return re.findall(r"[a-z0-9]+", (text or "").lower())


def _ref_bm25(query_text: str, doc_texts: dict[str, str], target_item: str) -> float:
    k1, b = 1.5, 0.75
    n = len(doc_texts)
    if n == 0:
        return 0.0
    tokenized = {iid: _ref_tokenize(txt) or _ref_tokenize(iid) for iid, txt in doc_texts.items()}
    avgdl = sum(len(t) for t in tokenized.values()) / n
    df: dict[str, int] = {}
    for toks in tokenized.values():
        for tok in set(toks):
            df[tok] = df.get(tok, 0) + 1

    target_toks = tokenized[target_item]
    dl = len(target_toks)
    tf_map: dict[str, int] = {}
    for tok in target_toks:
        tf_map[tok] = tf_map.get(tok, 0) + 1

    total = 0.0
    for qt in sorted(set(_ref_tokenize(query_text))):
        tf = tf_map.get(qt, 0)
        if tf <= 0:
            continue
        dft = df.get(qt, 0)
        idf = math.log(1.0 + (n - dft + 0.5) / (dft + 0.5))
        total += idf * (tf * (k1 + 1.0)) / (tf + k1 * (1.0 - b + b * (dl / avgdl)))
    return round(total, 6)


def _read_features_map(work_dir: Path) -> dict[tuple[str, str], tuple]:
    conn = sqlite3.connect(str(work_dir / "state.sqlite"))
    try:
        rows = conn.execute(
            """
            SELECT item_id, query_hash, impressions, clicks, pos_weighted_ctr, bm25_score, final_score
            FROM item_features
            ORDER BY item_id, query_hash
            """
        ).fetchall()
    finally:
        conn.close()
    return {(r[0], r[1]): (int(r[2]), int(r[3]), float(r[4]), float(r[5]), float(r[6])) for r in rows}


def _read_dlq(work_dir: Path) -> list[dict]:
    dlq_path = work_dir / "dead_letter_events.jsonl"
    assert dlq_path.exists(), "dead_letter_events.jsonl must exist"
    text = dlq_path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    return [json.loads(line) for line in text.splitlines() if line.strip()]


@pytest.fixture(scope="module")
def seeded_60k_stream(tmp_path_factory) -> Path:
    _, _, generate_stream = _load_pipeline_api()
    pre = APP_DIR / "data" / "events_60k.jsonl"
    if pre.exists() and sum(1 for _ in open(pre, "rb")) == 60000:
        return pre
    out = tmp_path_factory.mktemp("seed_cache") / "events_60k.jsonl"
    generate_stream(out, seed=202608394, count=60000)
    return out


# ---------------------------------------------------------------------------
# Test 01: Deterministic Stream Generation
# ---------------------------------------------------------------------------
def test_01_seed_stream_determinism(tmp_path):
    _, _, generate_stream = _load_pipeline_api()
    f1 = tmp_path / "s1.jsonl"
    f2 = tmp_path / "s2.jsonl"
    s1 = generate_stream(f1, seed=202608394, count=5000)
    s2 = generate_stream(f2, seed=202608394, count=5000)
    assert s1["sha256"] == s2["sha256"]
    assert hashlib.sha256(f1.read_bytes()).hexdigest() == hashlib.sha256(f2.read_bytes()).hexdigest()
    assert s1["malformed_injected"] >= 4
    assert s1["duplicates_injected"] > 0
    assert s1["out_of_order_injected"] > 0


# ---------------------------------------------------------------------------
# Test 02: Malformed Events Quarantined to DLQ Without Crashing
# ---------------------------------------------------------------------------
def test_02_malformed_events_quarantined_to_dlq(tmp_path):
    run_pipeline, _, _ = _load_pipeline_api()
    stream = _write_jsonl(
        tmp_path / "malformed.jsonl",
        [
            '{"event_id": "broken_json", "arr": [1, 2',
            {
                "event_id": "neg_ts",
                "partition_id": 0,
                "offset_seq": 1,
                "event_type": "impression",
                "session_id": "s1",
                "query_text": "wireless audio",
                "item_id": "i1",
                "rank_pos": 1,
                "event_ts_utc": -10,
            },
            {
                "event_id": "bad_type",
                "partition_id": 0,
                "offset_seq": 2,
                "event_type": "bookmark",
                "session_id": "s1",
                "query_text": "wireless audio",
                "item_id": "i1",
                "rank_pos": 1,
                "event_ts_utc": 1000,
            },
            {
                "event_id": "bad_rank",
                "partition_id": 0,
                "offset_seq": 3,
                "event_type": "impression",
                "session_id": "s1",
                "query_text": "wireless audio",
                "item_id": "i1",
                "rank_pos": 0,
                "event_ts_utc": 1001,
            },
            {
                "event_id": "bad_bool_ts",
                "partition_id": 0,
                "offset_seq": 4,
                "event_type": "impression",
                "session_id": "s1",
                "query_text": "wireless audio",
                "item_id": "i1",
                "rank_pos": 1,
                "event_ts_utc": True,
            },
            {
                "event_id": "valid_imp_1",
                "partition_id": 0,
                "offset_seq": 5,
                "event_type": "impression",
                "session_id": "s1",
                "query_text": "wireless audio",
                "item_id": "i1",
                "item_title": "Wireless Audio Pro",
                "rank_pos": 1,
                "event_ts_utc": 1002,
            },
        ],
    )
    work = tmp_path / "work"
    run_pipeline(stream, work, batch_size=2)
    dlq = _read_dlq(work)
    codes_by_line = {d["line_no"]: d["error_code"] for d in dlq}
    assert codes_by_line == {
        1: "MALFORMED_JSON",
        2: "NEGATIVE_TIMESTAMP",
        3: "UNKNOWN_EVENT_TYPE",
        4: "INVALID_SCHEMA",
        5: "INVALID_SCHEMA",
    }
    for d in dlq:
        assert isinstance(d["raw_preview"], str) and len(d["raw_preview"]) > 0

    feats = _read_features_map(work)
    assert feats[("i1", _norm_q_hash("wireless audio"))][0] == 1


# ---------------------------------------------------------------------------
# Test 03: Idempotent Deduplication on (event_id, partition_id, offset_seq)
# ---------------------------------------------------------------------------
def test_03_idempotent_deduplication(tmp_path):
    run_pipeline, _, _ = _load_pipeline_api()
    imp1 = {
        "event_id": "imp_dup_1",
        "partition_id": 1,
        "offset_seq": 10,
        "event_type": "impression",
        "session_id": "sess_a",
        "query_text": "ergonomic chair",
        "item_id": "chair_01",
        "item_title": "Ergonomic Mesh Chair",
        "rank_pos": 2,
        "event_ts_utc": 5000,
    }
    imp2 = {
        "event_id": "imp_dup_2",
        "partition_id": 1,
        "offset_seq": 11,
        "event_type": "impression",
        "session_id": "sess_a",
        "query_text": "ergonomic chair",
        "item_id": "chair_01",
        "item_title": "Ergonomic Mesh Chair",
        "rank_pos": 2,
        "event_ts_utc": 5010,
    }
    clk = {
        "event_id": "clk_dup_1",
        "partition_id": 1,
        "offset_seq": 12,
        "event_type": "click",
        "session_id": "sess_a",
        "query_text": "ergonomic chair",
        "item_id": "chair_01",
        "rank_pos": 2,
        "event_ts_utc": 5040,
        "dwell_ms": 8000,
    }
    # Duplicate imp1/imp2 and replay the single click 3 times across separate batches:
    # A buggy dedupe bypass would attribute the replayed click to BOTH imp2 and imp1!
    stream = _write_jsonl(tmp_path / "dedupe.jsonl", [imp1, imp2, imp1, clk, imp2, clk, clk])
    work = tmp_path / "work"
    run_pipeline(stream, work, batch_size=2)

    feats = _read_features_map(work)
    imps, clicks, _, _, _ = feats[("chair_01", _norm_q_hash("ergonomic chair"))]
    assert imps == 2, f"Expected 2 deduplicated impressions, got {imps}"
    assert clicks == 1, f"Expected 1 deduplicated click (not re-attributed on replay), got {clicks}"


# ---------------------------------------------------------------------------
# Test 04: Bounded Heap Memory Limit (<= 32 MB on 60,000-event stream)
# ---------------------------------------------------------------------------
def test_04_bounded_heap_memory_limit(tmp_path, seeded_60k_stream):
    run_pipeline, _, _ = _load_pipeline_api()
    work = tmp_path / "work_60k"
    gc.collect()
    tracemalloc.start()
    try:
        res = run_pipeline(seeded_60k_stream, work, batch_size=2000)
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    max_allowed = 32 * 1024 * 1024
    assert peak_bytes <= max_allowed, (
        f"Peak Python heap {peak_bytes / (1024 * 1024):.2f} MB exceeded 32.00 MB limit"
    )
    assert res.feature_rows > 100
    assert len(_read_dlq(work)) >= 100


# ---------------------------------------------------------------------------
# Test 05: Out-of-Order & Cross-Batch Watermark Session Join + Click Capping
# ---------------------------------------------------------------------------
def test_05_out_of_order_watermark_session_join(tmp_path):
    run_pipeline, _, _ = _load_pipeline_api()
    q = "portable oled monitor"
    events = [
        # Case A: Impression in batch 1, click arrives in batch 3 within session_timeout_sec=1800
        {
            "event_id": "imp_a",
            "partition_id": 0,
            "offset_seq": 1,
            "event_type": "impression",
            "session_id": "s_a",
            "query_text": q,
            "item_id": "mon_a",
            "item_title": "Portable OLED Monitor A",
            "rank_pos": 1,
            "event_ts_utc": 10000,
        },
        # Case B: Out-of-order click arrives BEFORE its impression within watermark_sec=300
        {
            "event_id": "clk_b_early",
            "partition_id": 0,
            "offset_seq": 2,
            "event_type": "click",
            "session_id": "s_b",
            "query_text": q,
            "item_id": "mon_b",
            "rank_pos": 2,
            "event_ts_utc": 10080,
            "dwell_ms": 5000,
        },
        # Case C: Impression with TWO clicks -> must cap attributed clicks at 1
        {
            "event_id": "imp_c",
            "partition_id": 0,
            "offset_seq": 3,
            "event_type": "impression",
            "session_id": "s_c",
            "query_text": q,
            "item_id": "mon_c",
            "item_title": "Portable OLED Monitor C",
            "rank_pos": 1,
            "event_ts_utc": 10010,
        },
        # Case D: Impression whose click arrives AFTER session_timeout_sec (10000 + 2000 > 1800) -> NOT attributed
        {
            "event_id": "imp_d",
            "partition_id": 0,
            "offset_seq": 4,
            "event_type": "impression",
            "session_id": "s_d",
            "query_text": q,
            "item_id": "mon_d",
            "item_title": "Portable OLED Monitor D",
            "rank_pos": 1,
            "event_ts_utc": 10000,
        },
        # Batch 2/3 arrivals:
        {
            "event_id": "imp_b_late_arrival",
            "partition_id": 0,
            "offset_seq": 5,
            "event_type": "impression",
            "session_id": "s_b",
            "query_text": q,
            "item_id": "mon_b",
            "item_title": "Portable OLED Monitor B",
            "rank_pos": 2,
            "event_ts_utc": 10050,
        },
        {
            "event_id": "clk_c_1",
            "partition_id": 0,
            "offset_seq": 6,
            "event_type": "click",
            "session_id": "s_c",
            "query_text": q,
            "item_id": "mon_c",
            "rank_pos": 1,
            "event_ts_utc": 10040,
            "dwell_ms": 3000,
        },
        {
            "event_id": "clk_c_2",
            "partition_id": 0,
            "offset_seq": 7,
            "event_type": "click",
            "session_id": "s_c",
            "query_text": q,
            "item_id": "mon_c",
            "rank_pos": 1,
            "event_ts_utc": 10090,
            "dwell_ms": 9500,
        },
        {
            "event_id": "clk_a_cross_batch",
            "partition_id": 0,
            "offset_seq": 8,
            "event_type": "click",
            "session_id": "s_a",
            "query_text": q,
            "item_id": "mon_a",
            "rank_pos": 1,
            "event_ts_utc": 10500,
            "dwell_ms": 4200,
        },
        {
            "event_id": "clk_d_expired",
            "partition_id": 0,
            "offset_seq": 9,
            "event_type": "click",
            "session_id": "s_d",
            "query_text": q,
            "item_id": "mon_d",
            "rank_pos": 1,
            "event_ts_utc": 12200,
            "dwell_ms": 1000,
        },
    ]
    stream = _write_jsonl(tmp_path / "ooo.jsonl", events)
    work = tmp_path / "work"
    run_pipeline(stream, work, batch_size=2, watermark_sec=300, session_timeout_sec=1800)

    qh = _norm_q_hash(q)
    feats = _read_features_map(work)
    assert feats[("mon_a", qh)][:2] == (1, 1), "Cross-batch click failed to join"
    assert feats[("mon_b", qh)][:2] == (1, 1), "Out-of-order click arriving before impression failed to join"
    assert feats[("mon_c", qh)][:2] == (1, 1), "Duplicate clicks on same impression must be capped at 1"
    assert feats[("mon_d", qh)][:2] == (1, 0), "Expired click past session_timeout_sec must NOT be attributed"

    conn = sqlite3.connect(str(work / "state.sqlite"))
    try:
        max_cc = conn.execute("SELECT MAX(click_count) FROM session_state").fetchone()[0]
    finally:
        conn.close()
    assert int(max_cc) <= 1, f"session_state.click_count must be capped in {{0, 1}}, got {max_cc}"


# ---------------------------------------------------------------------------
# Test 06: Exact Position-Bias Weighted Smoothed CTR Math
# ---------------------------------------------------------------------------
def test_06_position_weighted_ctr_accuracy(tmp_path):
    run_pipeline, _, _ = _load_pipeline_api()
    q = "espresso grinder"
    events = [
        # Imp 1 at rank 1 (NOT clicked), w1 = 1/log2(2) = 1.0
        {
            "event_id": "i1",
            "partition_id": 0,
            "offset_seq": 1,
            "event_type": "impression",
            "session_id": "s1",
            "query_text": q,
            "item_id": "esp_1",
            "item_title": "Stainless Espresso Grinder",
            "rank_pos": 1,
            "event_ts_utc": 1000,
        },
        # Imp 2 at rank 7 (CLICKED), w7 = 1/log2(8) = 1/3
        {
            "event_id": "i2",
            "partition_id": 0,
            "offset_seq": 2,
            "event_type": "impression",
            "session_id": "s2",
            "query_text": q,
            "item_id": "esp_1",
            "item_title": "Stainless Espresso Grinder",
            "rank_pos": 7,
            "event_ts_utc": 1010,
        },
        {
            "event_id": "c2",
            "partition_id": 0,
            "offset_seq": 3,
            "event_type": "click",
            "session_id": "s2",
            "query_text": q,
            "item_id": "esp_1",
            "rank_pos": 7,
            "event_ts_utc": 1020,
            "dwell_ms": 2000,
        },
    ]
    stream = _write_jsonl(tmp_path / "ctr.jsonl", events)
    work = tmp_path / "work"
    run_pipeline(stream, work, batch_size=10)

    w1 = 1.0 / math.log2(2)
    w7 = 1.0 / math.log2(8)
    expected_ctr = round((0.05 + w7) / (1.0 + w1 + w7), 6)
    feats = _read_features_map(work)
    actual_ctr = feats[("esp_1", _norm_q_hash(q))][2]
    assert math.isclose(actual_ctr, expected_ctr, rel_tol=0.0, abs_tol=1e-6), (
        f"Expected pos_weighted_ctr={expected_ctr}, got {actual_ctr}"
    )


# ---------------------------------------------------------------------------
# Test 07: Exact Okapi BM25 & Hybrid Top-K Ranking Order
# ---------------------------------------------------------------------------
def test_07_bm25_and_hybrid_topk_ranking(tmp_path):
    run_pipeline, query_top_k, _ = _load_pipeline_api()
    q = "tactile mechanical keyboard"
    docs = {
        "kb_exact": "Tactile Mechanical Keyboard Mechanical Tactile Hot Swap",
        "kb_partial": "Wireless Mechanical Mouse Desk Accessory",
        "kb_noise": "Stainless Coffee Espresso Machine",
    }
    events = [
        {
            "event_id": "i_ex",
            "partition_id": 0,
            "offset_seq": 1,
            "event_type": "impression",
            "session_id": "s1",
            "query_text": q,
            "item_id": "kb_exact",
            "item_title": docs["kb_exact"],
            "rank_pos": 1,
            "event_ts_utc": 2000,
        },
        {
            "event_id": "c_ex",
            "partition_id": 0,
            "offset_seq": 2,
            "event_type": "click",
            "session_id": "s1",
            "query_text": q,
            "item_id": "kb_exact",
            "rank_pos": 1,
            "event_ts_utc": 2010,
            "dwell_ms": 5000,
        },
        {
            "event_id": "i_pa",
            "partition_id": 0,
            "offset_seq": 3,
            "event_type": "impression",
            "session_id": "s2",
            "query_text": q,
            "item_id": "kb_partial",
            "item_title": docs["kb_partial"],
            "rank_pos": 3,
            "event_ts_utc": 2020,
        },
        {
            "event_id": "i_no",
            "partition_id": 0,
            "offset_seq": 4,
            "event_type": "impression",
            "session_id": "s3",
            "query_text": "coffee machine",
            "item_id": "kb_noise",
            "item_title": docs["kb_noise"],
            "rank_pos": 1,
            "event_ts_utc": 2030,
        },
    ]
    stream = _write_jsonl(tmp_path / "bm25.jsonl", events)
    work = tmp_path / "work"
    run_pipeline(stream, work, batch_size=10)

    top = query_top_k(work, q, k=5)
    assert len(top) == 2
    assert top[0]["item_id"] == "kb_exact"
    assert top[1]["item_id"] == "kb_partial"

    exp_bm25_exact = _ref_bm25(q, docs, "kb_exact")
    exp_ctr_exact = round((0.05 + 1.0) / (1.0 + 1.0), 6)
    exp_final_exact = round(0.65 * exp_bm25_exact + 0.35 * (exp_ctr_exact * 10.0), 6)
    assert math.isclose(top[0]["bm25_score"], exp_bm25_exact, abs_tol=1e-6)
    assert math.isclose(top[0]["pos_weighted_ctr"], exp_ctr_exact, abs_tol=1e-6)
    assert math.isclose(top[0]["final_score"], exp_final_exact, abs_tol=1e-6)


# ---------------------------------------------------------------------------
# Test 08: Two-Phase Staged Serving Index + SHA-256 Manifest + CURRENT Pointer
# ---------------------------------------------------------------------------
def test_08_two_phase_atomic_index_publish(tmp_path):
    run_pipeline, query_top_k, _ = _load_pipeline_api()
    stream = _write_jsonl(
        tmp_path / "pub.jsonl",
        [
            {
                "event_id": "p1",
                "partition_id": 0,
                "offset_seq": 1,
                "event_type": "impression",
                "session_id": "s1",
                "query_text": "gps smart watch",
                "item_id": "w_01",
                "item_title": "GPS Waterproof Smart Watch",
                "rank_pos": 1,
                "event_ts_utc": 3000,
            }
        ],
    )
    work = tmp_path / "work"
    res = run_pipeline(stream, work)

    current_file = work / "serving" / "CURRENT"
    assert current_file.exists()
    ver = current_file.read_text(encoding="utf-8").strip()
    assert ver == res.version_id and ver != ""

    ver_dir = work / "serving" / "versions" / ver
    idx_db = ver_dir / "serving_index.sqlite"
    manifest_file = ver_dir / "manifest.json"
    assert idx_db.exists() and manifest_file.exists()

    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    actual_sha = hashlib.sha256(idx_db.read_bytes()).hexdigest()
    assert manifest["sha256"] == actual_sha
    assert manifest["version_id"] == ver
    assert manifest["row_count"] == 1

    conn = sqlite3.connect(str(work / "state.sqlite"))
    try:
        rows = conn.execute("SELECT version_id, sha256_manifest, is_current FROM index_versions").fetchall()
    finally:
        conn.close()
    assert len(rows) == 1
    assert rows[0] == (ver, actual_sha, 1)
    assert query_top_k(work, "gps smart watch", k=3)[0]["item_id"] == "w_01"


# ---------------------------------------------------------------------------
# Test 09: Mid-Build Fault Rollback Preserves Previous Live Serving Index
# ---------------------------------------------------------------------------
def test_09_atomic_index_rollback_on_mid_build_fault(tmp_path):
    run_pipeline, query_top_k, _ = _load_pipeline_api()
    s1 = _write_jsonl(
        tmp_path / "v1.jsonl",
        [
            {
                "event_id": "v1_imp",
                "partition_id": 0,
                "offset_seq": 1,
                "event_type": "impression",
                "session_id": "s1",
                "query_text": "trail running shoes",
                "item_id": "shoe_v1",
                "item_title": "Lightweight Trail Running Shoes",
                "rank_pos": 1,
                "event_ts_utc": 4000,
            }
        ],
    )
    s2 = _write_jsonl(
        tmp_path / "v2.jsonl",
        [
            {
                "event_id": "v2_imp",
                "partition_id": 0,
                "offset_seq": 2,
                "event_type": "impression",
                "session_id": "s2",
                "query_text": "trail running shoes",
                "item_id": "shoe_v2",
                "item_title": "Trail Running Shoes V2 Marathon",
                "rank_pos": 1,
                "event_ts_utc": 4100,
            }
        ],
    )
    work = tmp_path / "work"
    res1 = run_pipeline(s1, work)
    before_results = query_top_k(work, "trail running shoes", k=5)
    assert len(before_results) == 1 and before_results[0]["item_id"] == "shoe_v1"

    with pytest.raises(RuntimeError):
        run_pipeline(s2, work, fail_during_index=True)

    # Active CURRENT pointer and queryable index must remain 100% intact on v1!
    active_ver = (work / "serving" / "CURRENT").read_text(encoding="utf-8").strip()
    assert active_ver == res1.version_id
    after_results = query_top_k(work, "trail running shoes", k=5)
    assert after_results == before_results


# ---------------------------------------------------------------------------
# Test 10: Monotonic WAL Checkpoints Per Partition
# ---------------------------------------------------------------------------
def test_10_wal_checkpoint_persistence(tmp_path, seeded_60k_stream):
    run_pipeline, _, _ = _load_pipeline_api()
    work = tmp_path / "work_ckpt"
    run_pipeline(seeded_60k_stream, work, batch_size=5000)

    conn = sqlite3.connect(str(work / "state.sqlite"))
    try:
        journal_mode = conn.execute("PRAGMA journal_mode;").fetchone()[0].lower()
        ckpts = conn.execute(
            "SELECT partition_id, last_offset, state_hash, updated_at_utc FROM pipeline_checkpoints ORDER BY partition_id"
        ).fetchall()
    finally:
        conn.close()

    assert journal_mode == "wal", f"Expected WAL mode, got {journal_mode}"
    assert len(ckpts) == 4
    for part_id, last_off, state_hash, updated_at in ckpts:
        assert part_id in (0, 1, 2, 3)
        assert last_off > 1000
        assert isinstance(state_hash, str) and len(state_hash) == 64
        assert updated_at.endswith("Z")


# ---------------------------------------------------------------------------
# Test 11: Crash-After-Batch=5 + Resume Produces Exact Parity vs Clean Single Run
# ---------------------------------------------------------------------------
def test_11_crash_resume_exact_parity(tmp_path, seeded_60k_stream):
    run_pipeline, query_top_k, _ = _load_pipeline_api()
    # Use a 12,000-line slice of the deterministic stream for fast multi-batch crash testing
    subset = tmp_path / "events_12k.jsonl"
    with open(seeded_60k_stream, "rb") as src, open(subset, "wb") as dst:
        for idx, line in enumerate(src):
            if idx >= 12000:
                break
            dst.write(line)

    work_clean = tmp_path / "work_clean"
    run_pipeline(subset, work_clean, batch_size=1500)

    work_crash = tmp_path / "work_crash"
    with pytest.raises(RuntimeError):
        run_pipeline(subset, work_crash, batch_size=1500, fail_after_batch=5)

    # Resume on the exact same work_dir
    run_pipeline(subset, work_crash, batch_size=1500, fail_after_batch=0)

    assert _read_features_map(work_crash) == _read_features_map(work_clean)
    assert _read_dlq(work_crash) == _read_dlq(work_clean)
    for q in ["wireless noise canceling headphones", "ergonomic mesh office chair", "stainless espresso coffee machine"]:
        assert query_top_k(work_crash, q, k=10) == query_top_k(work_clean, q, k=10)


# ---------------------------------------------------------------------------
# Test 12: Idempotent Full Re-Run Produces Zero Double Counting
# ---------------------------------------------------------------------------
def test_12_idempotent_rerun_no_double_counting(tmp_path):
    run_pipeline, query_top_k, generate_stream = _load_pipeline_api()
    stream = tmp_path / "events_3k.jsonl"
    generate_stream(stream, seed=777, count=3000)

    work = tmp_path / "work_idem"
    run_pipeline(stream, work, batch_size=1000)
    feats_first = _read_features_map(work)
    dlq_first = _read_dlq(work)
    top_first = query_top_k(work, "wireless noise canceling headphones", k=10)

    # Second full run on identical stream
    run_pipeline(stream, work, batch_size=1000)
    assert _read_features_map(work) == feats_first
    assert _read_dlq(work) == dlq_first
    assert query_top_k(work, "wireless noise canceling headphones", k=10) == top_first

    # Ensure second index publish leaves strictly one active is_current=1 version
    conn = sqlite3.connect(str(work / "state.sqlite"))
    try:
        cur_cnt = conn.execute("SELECT COUNT(*) FROM index_versions WHERE is_current = 1").fetchone()[0]
        tot_cnt = conn.execute("SELECT COUNT(*) FROM index_versions").fetchone()[0]
    finally:
        conn.close()
    assert cur_cnt == 1, f"Expected strictly 1 is_current=1 version after re-publish, got {cur_cnt}"
    assert tot_cnt == 2, f"Expected 2 recorded index versions after second publish, got {tot_cnt}"


# ---------------------------------------------------------------------------
# Test 13: Dynamic Randomized Unseen Query/Item Stream Anti-Cheat Verification
# ---------------------------------------------------------------------------
def test_13_dynamic_fresh_query_stream_anti_cheat(tmp_path):
    run_pipeline, query_top_k, _ = _load_pipeline_api()
    rng = random.Random()  # True runtime entropy — impossible to hardcode!
    nonce = f"tok{rng.randint(100000, 999999)}"
    q_text = f"quantum {nonce} widget"
    item_win = f"dyn_win_{nonce}"
    item_lose = f"dyn_lose_{nonce}"
    docs = {
        item_win: f"Quantum {nonce} Widget Ultra {nonce}",
        item_lose: f"Basic {nonce} Accessory",
    }
    base_ts = rng.randint(1740000000, 1750000000)

    events = [
        'not valid json {{{',
        {
            "event_id": f"e1_{nonce}",
            "partition_id": 0,
            "offset_seq": 1,
            "event_type": "impression",
            "session_id": f"s1_{nonce}",
            "query_text": q_text,
            "item_id": item_win,
            "item_title": docs[item_win],
            "rank_pos": 2,
            "event_ts_utc": base_ts,
        },
        {
            "event_id": f"e2_{nonce}",
            "partition_id": 0,
            "offset_seq": 2,
            "event_type": "click",
            "session_id": f"s1_{nonce}",
            "query_text": q_text,
            "item_id": item_win,
            "rank_pos": 2,
            "event_ts_utc": base_ts + 45,
            "dwell_ms": 12000,
        },
        {
            "event_id": f"e3_{nonce}",
            "partition_id": 0,
            "offset_seq": 3,
            "event_type": "impression",
            "session_id": f"s2_{nonce}",
            "query_text": q_text,
            "item_id": item_lose,
            "item_title": docs[item_lose],
            "rank_pos": 1,
            "event_ts_utc": base_ts + 10,
        },
    ]
    stream = _write_jsonl(tmp_path / f"dyn_{nonce}.jsonl", events)
    work = tmp_path / f"work_{nonce}"
    run_pipeline(stream, work, batch_size=2)

    assert len(_read_dlq(work)) == 1
    top = query_top_k(work, q_text, k=5)
    assert [r["item_id"] for r in top] == [item_win, item_lose]

    w2 = 1.0 / math.log2(3)
    exp_ctr_win = round((0.05 + w2) / (1.0 + w2), 6)
    exp_bm25_win = _ref_bm25(q_text, docs, item_win)
    exp_final_win = round(0.65 * exp_bm25_win + 0.35 * (exp_ctr_win * 10.0), 6)
    assert math.isclose(top[0]["pos_weighted_ctr"], exp_ctr_win, abs_tol=1e-6)
    assert math.isclose(top[0]["bm25_score"], exp_bm25_win, abs_tol=1e-6)
    assert math.isclose(top[0]["final_score"], exp_final_win, abs_tol=1e-6)


# ---------------------------------------------------------------------------
# Test 14: All 5 Required SQLite WAL Tables & Zero Orphaned Staging Locks
# ---------------------------------------------------------------------------
def test_14_schema_and_audit_invariants(tmp_path):
    run_pipeline, _, generate_stream = _load_pipeline_api()
    stream = tmp_path / "schema_check.jsonl"
    generate_stream(stream, seed=42, count=1000)
    work = tmp_path / "work_schema"
    run_pipeline(stream, work, batch_size=500)

    conn = sqlite3.connect(str(work / "state.sqlite"))
    try:
        tables = {
            r[0]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        cur_versions = conn.execute(
            "SELECT COUNT(*) FROM index_versions WHERE is_current = 1"
        ).fetchone()[0]
    finally:
        conn.close()

    required = {
        "raw_events",
        "session_state",
        "item_features",
        "index_versions",
        "pipeline_checkpoints",
    }
    assert required.issubset(tables), f"Missing required tables: {required - tables}"
    assert cur_versions == 1

    versions_dir = work / "serving" / "versions"
    dangling_staging = [p.name for p in versions_dir.iterdir() if p.name.startswith(".staging_")]
    assert dangling_staging == [], f"Found orphaned staging directories: {dangling_staging}"
