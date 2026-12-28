"""Legacy monolithic RankStream-ETL pipeline entrypoint."""
from __future__ import annotations

import argparse
from dataclasses import asdict
import json
from pathlib import Path

from pipeline.checkpoint import save_legacy_checkpoint
from pipeline.features import compute_features_legacy
from pipeline.index_builder import publish_index_legacy
from pipeline.ingest import ingest_all_legacy
from pipeline.schema import PipelineResult, init_legacy_db
from pipeline.session_join import join_sessions_legacy


def run_pipeline(
    input_path: str | Path,
    work_dir: str | Path,
    batch_size: int = 2000,
    watermark_sec: int = 300,
    session_timeout_sec: int = 1800,
    fail_after_batch: int = 0,
    fail_during_index: bool = False,
) -> PipelineResult:
    """Run legacy monolithic ETL (fails validation, memory, fault-isolation & resume invariants)."""
    in_path = Path(input_path)
    out_dir = Path(work_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    conn = init_legacy_db(out_dir / "state.sqlite")

    try:
        events = ingest_all_legacy(in_path)
        if fail_after_batch > 0 and len(events) >= fail_after_batch * batch_size:
            # Non-idempotent partial write before simulated crash
            partial = events[: fail_after_batch * batch_size]
            conn.executemany(
                """
                INSERT INTO raw_events
                (event_id, partition_id, offset_seq, event_type, session_id, query_text, query_hash, item_id, rank_pos, event_ts_utc, dwell_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        e["event_id"],
                        e["partition_id"],
                        e["offset_seq"],
                        e["event_type"],
                        e["session_id"],
                        e["query_text"],
                        e["query_hash"],
                        e["item_id"],
                        e["rank_pos"],
                        e["event_ts_utc"],
                        e.get("dwell_ms", 0),
                    )
                    for e in partial
                ],
            )
            conn.commit()
            raise RuntimeError(f"Simulated crash after batch {fail_after_batch}")

        joined_rows, catalog = join_sessions_legacy(events, slice_size=batch_size)
        feature_rows = compute_features_legacy(joined_rows, catalog)
        version_id = publish_index_legacy(
            out_dir,
            feature_rows,
            catalog,
            fail_during_index=fail_during_index,
        )
        save_legacy_checkpoint(out_dir, len(events))
        return PipelineResult(
            valid_events=len(events),
            deduped_events=0,
            dlq_events=0,
            batches_committed=1,
            feature_rows=len(feature_rows),
            version_id=version_id,
        )
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run RankStream-ETL pipeline.")
    parser.add_argument("--input", required=True, dest="input_path")
    parser.add_argument("--work-dir", required=True, dest="work_dir")
    parser.add_argument("--batch-size", type=int, default=2000)
    parser.add_argument("--watermark-sec", type=int, default=300)
    parser.add_argument("--session-timeout-sec", type=int, default=1800)
    parser.add_argument("--fail-after-batch", type=int, default=0)
    parser.add_argument("--fail-during-index", action="store_true")
    args = parser.parse_args()

    res = run_pipeline(
        input_path=args.input_path,
        work_dir=args.work_dir,
        batch_size=args.batch_size,
        watermark_sec=args.watermark_sec,
        session_timeout_sec=args.session_timeout_sec,
        fail_after_batch=args.fail_after_batch,
        fail_during_index=args.fail_during_index,
    )
    print(json.dumps(asdict(res), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
