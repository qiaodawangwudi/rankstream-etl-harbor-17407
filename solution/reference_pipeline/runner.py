"""Fault-tolerant, bounded-memory streaming RankStream-ETL pipeline runner."""
from __future__ import annotations

import argparse
from dataclasses import asdict
import json
from pathlib import Path

from pipeline.checkpoint import update_partition_checkpoints
from pipeline.features import recompute_item_features
from pipeline.index_builder import publish_serving_index
from pipeline.ingest import append_dlq_file, iter_validated_batches, record_new_dlq_in_tx
from pipeline.schema import PipelineResult, init_state_db
from pipeline.session_join import apply_batch_events


def run_pipeline(
    input_path: str | Path,
    work_dir: str | Path,
    batch_size: int = 2000,
    watermark_sec: int = 300,
    session_timeout_sec: int = 1800,
    fail_after_batch: int = 0,
    fail_during_index: bool = False,
) -> PipelineResult:
    """Execute bounded-memory streaming ingestion, watermark join, WAL checkpointing, and atomic index publish."""
    in_path = Path(input_path)
    out_dir = Path(work_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    append_dlq_file(out_dir, [])  # Ensure DLQ file exists cleanly

    conn = init_state_db(out_dir / "state.sqlite")
    total_accepted = 0
    total_dups = 0
    total_dlq = 0
    batches_committed = 0

    try:
        for batch_num, valid_batch, dlq_batch in iter_validated_batches(in_path, batch_size=batch_size):
            conn.execute("BEGIN IMMEDIATE;")
            try:
                accepted, dups, part_max = apply_batch_events(
                    conn,
                    valid_batch,
                    watermark_sec=watermark_sec,
                    session_timeout_sec=session_timeout_sec,
                )
                new_dlq = record_new_dlq_in_tx(conn, dlq_batch)
                update_partition_checkpoints(conn, part_max)
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

            append_dlq_file(out_dir, new_dlq)
            total_accepted += accepted
            total_dups += dups
            total_dlq += len(new_dlq)
            batches_committed += 1

            if fail_after_batch > 0 and batch_num == fail_after_batch:
                raise RuntimeError(f"Simulated crash after batch {fail_after_batch}")

        feature_rows, item_docs, term_freqs, avgdl = recompute_item_features(conn)
        version_id = publish_serving_index(
            conn,
            out_dir,
            feature_rows,
            item_docs,
            term_freqs,
            avgdl,
            fail_during_index=fail_during_index,
        )
        return PipelineResult(
            valid_events=total_accepted,
            deduped_events=total_dups,
            dlq_events=total_dlq,
            batches_committed=batches_committed,
            feature_rows=len(feature_rows),
            version_id=version_id,
        )
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run RankStream-ETL refactored streaming pipeline.")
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
