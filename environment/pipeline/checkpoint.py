"""Legacy non-transactional checkpoint stub (intentionally unrefactored baseline).

Known production defects:
1. Writes an unstructured JSON counter file only after the entire run finishes.
2. Does not update SQLite WAL pipeline_checkpoints per batch, so crashes cause full
   re-processing and double counting on restart.
"""
from __future__ import annotations

import json
from pathlib import Path


def save_legacy_checkpoint(work_dir: Path, total_events: int) -> None:
    ckpt_file = work_dir / "legacy_checkpoint.json"
    ckpt_file.write_text(json.dumps({"processed": total_events}), encoding="utf-8")
