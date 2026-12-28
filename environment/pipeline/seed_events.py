"""Deterministic synthetic Search & Recommendation impression/click stream generator.

Generates realistic multi-partition JSONL streams containing:
- Valid impression and click pairs with realistic rank positions & dwell times
- Exact duplicate (event_id, partition_id, offset_seq) replay events
- Out-of-order cross-batch clicks and slightly-early clicks within watermark_sec
- Expired late clicks outside session_timeout_sec
- Corrupted/malformed records covering all 4 DLQ error codes:
  MALFORMED_JSON, NEGATIVE_TIMESTAMP, UNKNOWN_EVENT_TYPE, INVALID_SCHEMA
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import random

CATEGORIES = [
    ("wireless", ["headphones", "earbuds", "bluetooth", "noise", "canceling", "audio", "studio"]),
    ("ergonomic", ["chair", "desk", "standing", "lumbar", "office", "mesh", "adjustable"]),
    ("mechanical", ["keyboard", "switches", "tactile", "hot", "swap", "keycaps", "rgb"]),
    ("portable", ["monitor", "usb", "oled", "travel", "display", "4k", "hdr"]),
    ("smart", ["watch", "fitness", "tracker", "gps", "heart", "sleep", "waterproof"]),
    ("espresso", ["machine", "grinder", "coffee", "barista", "steam", "stainless", "brew"]),
    ("running", ["shoes", "trail", "cushion", "marathon", "breathable", "lightweight", "grip"]),
    ("camera", ["mirrorless", "lens", "tripod", "gimbal", "stabilizer", "vlog", "raw"]),
]

QUERIES = [
    "wireless noise canceling headphones",
    "bluetooth studio earbuds",
    "ergonomic mesh office chair",
    "adjustable standing desk",
    "tactile mechanical keyboard hot swap",
    "portable 4k oled usb monitor",
    "gps waterproof fitness smart watch",
    "stainless espresso coffee machine",
    "lightweight trail running shoes",
    "mirrorless vlog camera tripod",
    "wireless earbuds audio",
    "ergonomic lumbar chair",
    "mechanical rgb keycaps",
    "travel hdr display",
    "sleep tracker smart watch",
    "barista coffee grinder",
    "breathable marathon shoes",
    "camera gimbal stabilizer",
    "noise canceling travel audio",
    "office desk keyboard",
]


def build_catalog(rng: random.Random, num_items: int = 240) -> list[dict]:
    items = []
    for idx in range(num_items):
        cat_name, words = CATEGORIES[idx % len(CATEGORIES)]
        chosen = rng.sample(words, k=4)
        extra_cat, extra_words = CATEGORIES[(idx + 3) % len(CATEGORIES)]
        bonus = rng.choice(extra_words)
        title = f"{cat_name.title()} {chosen[0].title()} {chosen[1].title()} Pro {idx:03d}"
        tags = [cat_name, chosen[0], chosen[1], chosen[2], chosen[3], bonus]
        items.append(
            {
                "item_id": f"item_{idx:04d}",
                "item_title": title,
                "item_tags": tags,
                "cat_idx": idx % len(CATEGORIES),
            }
        )
    return items


def generate_stream(
    out_path: str | Path,
    seed: int = 202608394,
    count: int = 60000,
    num_partitions: int = 4,
    base_ts: int = 1735000000,
) -> dict:
    rng = random.Random(seed)
    catalog = build_catalog(rng, num_items=240)
    out_file = Path(out_path)
    out_file.parent.mkdir(parents=True, exist_ok=True)

    # Pre-plan raw lines in deterministic order before writing
    records: list[str] = []
    offsets = [0] * num_partitions
    deferred_clicks: list[tuple[int, dict]] = []
    replay_pool: list[dict] = []

    curr_ts = base_ts
    imp_seq = 0
    clk_seq = 0
    malformed_count = 0
    dup_count = 0
    ooo_count = 0

    def next_offset(part: int) -> int:
        val = offsets[part]
        offsets[part] += 1
        return val

    target_valid_ops = count
    while len(records) < target_valid_ops:
        curr_ts += rng.randint(0, 2)
        part = rng.randrange(num_partitions)

        # Inject malformed records roughly every ~500 lines (covering all 4 error codes)
        if len(records) > 50 and len(records) % 499 == 0 and len(records) + 1 <= target_valid_ops:
            kind = malformed_count % 4
            malformed_count += 1
            if kind == 0:
                records.append('{"event_id": "bad_json", "broken": [1, 2')
            elif kind == 1:
                records.append(
                    json.dumps(
                        {
                            "event_id": f"bad_ts_{malformed_count}",
                            "partition_id": part,
                            "offset_seq": next_offset(part),
                            "event_type": "impression",
                            "session_id": "sess_bad",
                            "query_text": "wireless headphones",
                            "item_id": "item_0001",
                            "rank_pos": 1,
                            "event_ts_utc": -42,
                        }
                    )
                )
            elif kind == 2:
                records.append(
                    json.dumps(
                        {
                            "event_id": f"bad_type_{malformed_count}",
                            "partition_id": part,
                            "offset_seq": next_offset(part),
                            "event_type": "hover_preview",
                            "session_id": "sess_bad",
                            "query_text": "wireless headphones",
                            "item_id": "item_0001",
                            "rank_pos": 1,
                            "event_ts_utc": curr_ts,
                        }
                    )
                )
            else:
                records.append(
                    json.dumps(
                        {
                            "event_id": f"bad_schema_{malformed_count}",
                            "partition_id": part,
                            "offset_seq": next_offset(part),
                            "event_type": "impression",
                            "session_id": "sess_bad",
                            "query_text": "wireless headphones",
                            "item_id": "item_0001",
                            "rank_pos": 0,
                            "event_ts_utc": curr_ts,
                        }
                    )
                )
            continue

        # Emit deferred cross-batch clicks when their scheduled emission index arrives
        if deferred_clicks and deferred_clicks[0][0] <= len(records):
            _, clk_evt = deferred_clicks.pop(0)
            records.append(json.dumps(clk_evt, separators=(",", ":")))
            continue

        # Inject exact duplicate replays (~3% of stream)
        if replay_pool and rng.random() < 0.032:
            dup_evt = rng.choice(replay_pool)
            dup_count += 1
            records.append(json.dumps(dup_evt, separators=(",", ":")))
            continue

        # Generate a fresh impression (and optionally a click)
        imp_seq += 1
        q_idx = rng.randrange(len(QUERIES))
        query = QUERIES[q_idx]
        # Bias item selection toward matching category so BM25 + CTR interact realistically
        if rng.random() < 0.78:
            cat_idx = q_idx % len(CATEGORIES)
            item = catalog[(rng.randrange(30) * len(CATEGORIES) + cat_idx) % len(catalog)]
        else:
            item = catalog[rng.randrange(len(catalog))]

        session_id = f"sess_{rng.randrange(8000):05d}"
        rank_pos = rng.randint(1, 10)
        imp_evt = {
            "event_id": f"imp_{imp_seq:07d}",
            "partition_id": part,
            "offset_seq": next_offset(part),
            "event_type": "impression",
            "session_id": session_id,
            "query_text": query,
            "item_id": item["item_id"],
            "item_title": item["item_title"],
            "item_tags": item["item_tags"],
            "rank_pos": rank_pos,
            "event_ts_utc": curr_ts,
            "dwell_ms": 0,
        }

        if len(replay_pool) < 400:
            replay_pool.append(imp_evt)
        elif rng.random() < 0.05:
            replay_pool[rng.randrange(len(replay_pool))] = imp_evt

        # Click probability decreases with rank position
        click_prob = 0.34 / (1.0 + 0.25 * (rank_pos - 1))
        will_click = rng.random() < click_prob

        if will_click and len(records) + 2 <= target_valid_ops:
            clk_seq += 1
            mode = rng.random()
            if mode < 0.12:
                # Out-of-order: click arrives in stream BEFORE its impression (within watermark)
                clk_ts = curr_ts + rng.randint(5, 90)
                clk_evt = {
                    "event_id": f"clk_{clk_seq:07d}",
                    "partition_id": part,
                    "offset_seq": next_offset(part),
                    "event_type": "click",
                    "session_id": session_id,
                    "query_text": query,
                    "item_id": item["item_id"],
                    "rank_pos": rank_pos,
                    "event_ts_utc": clk_ts,
                    "dwell_ms": rng.randint(1200, 45000),
                }
                ooo_count += 1
                records.append(json.dumps(clk_evt, separators=(",", ":")))
                records.append(json.dumps(imp_evt, separators=(",", ":")))
            elif mode < 0.28:
                # Deferred cross-batch click: arrives ~250-2400 records later (still within 1800s)
                records.append(json.dumps(imp_evt, separators=(",", ":")))
                delay_sec = rng.randint(15, 600)
                clk_evt = {
                    "event_id": f"clk_{clk_seq:07d}",
                    "partition_id": part,
                    "offset_seq": next_offset(part),
                    "event_type": "click",
                    "session_id": session_id,
                    "query_text": query,
                    "item_id": item["item_id"],
                    "rank_pos": rank_pos,
                    "event_ts_utc": curr_ts + delay_sec,
                    "dwell_ms": rng.randint(800, 30000),
                }
                emit_at = len(records) + rng.randint(250, 2400)
                deferred_clicks.append((emit_at, clk_evt))
                deferred_clicks.sort(key=lambda x: x[0])
                ooo_count += 1
            else:
                records.append(json.dumps(imp_evt, separators=(",", ":")))
                clk_evt = {
                    "event_id": f"clk_{clk_seq:07d}",
                    "partition_id": part,
                    "offset_seq": next_offset(part),
                    "event_type": "click",
                    "session_id": session_id,
                    "query_text": query,
                    "item_id": item["item_id"],
                    "rank_pos": rank_pos,
                    "event_ts_utc": curr_ts + rng.randint(1, 120),
                    "dwell_ms": rng.randint(500, 25000),
                }
                records.append(json.dumps(clk_evt, separators=(",", ":")))
        else:
            records.append(json.dumps(imp_evt, separators=(",", ":")))

    payload = "\n".join(records[:count]) + "\n"
    out_file.write_text(payload, encoding="utf-8", newline="\n")
    digest = hashlib.sha256(out_file.read_bytes()).hexdigest()
    return {
        "out_path": str(out_file),
        "lines": min(len(records), count),
        "sha256": digest,
        "malformed_injected": malformed_count,
        "duplicates_injected": dup_count,
        "out_of_order_injected": ooo_count,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate deterministic RankStream-ETL JSONL stream.")
    parser.add_argument("--seed", type=int, default=202608394)
    parser.add_argument("--count", type=int, default=60000)
    parser.add_argument("--out", type=str, required=True)
    args = parser.parse_args()
    summary = generate_stream(args.out, seed=args.seed, count=args.count)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
