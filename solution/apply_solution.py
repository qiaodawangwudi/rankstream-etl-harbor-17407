"""Idempotent cross-platform reference solution installer for RankStream-ETL."""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys

REF_DIR = Path(__file__).resolve().parent / "reference_pipeline"
FILES_TO_INSTALL = [
    "schema.py",
    "ingest.py",
    "session_join.py",
    "features.py",
    "index_builder.py",
    "checkpoint.py",
    "runner.py",
]


def apply_reference_solution(app_dir: Path, run_on_seeded: bool = True) -> None:
    target_pkg = app_dir / "pipeline"
    if not target_pkg.is_dir():
        raise FileNotFoundError(f"Target pipeline package not found: {target_pkg}")

    for name in FILES_TO_INSTALL:
        src = REF_DIR / name
        dst = target_pkg / name
        content = src.read_text(encoding="utf-8")
        dst.write_text(content, encoding="utf-8", newline="\n")

    # Clear stale bytecode cache
    pycache = target_pkg / "__pycache__"
    if pycache.exists():
        shutil.rmtree(pycache, ignore_errors=True)

    seeded = app_dir / "data" / "events_60k.jsonl"
    if run_on_seeded and seeded.exists():
        work_dir = app_dir / "work"
        env = os.environ.copy()
        env["PYTHONPATH"] = str(app_dir)
        subprocess.run(
            [
                sys.executable,
                "-m",
                "pipeline.runner",
                "--input",
                str(seeded),
                "--work-dir",
                str(work_dir),
            ],
            cwd=str(app_dir),
            env=env,
            check=True,
        )


def main() -> int:
    app_dir = Path(os.environ.get("RANKSTREAM_APP_DIR", "/app"))
    run_seeded = os.environ.get("RANKSTREAM_SKIP_RUN", "0") != "1"
    apply_reference_solution(app_dir, run_on_seeded=run_seeded)
    print(f"Reference solution applied cleanly to {app_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
