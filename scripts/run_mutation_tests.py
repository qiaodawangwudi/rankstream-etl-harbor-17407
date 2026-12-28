"""Cross-platform AST-based Mutation Testing Runner for RankStream-ETL (#17407).

Applies real AST / source mutations to the refactored reference pipeline in isolated
temporary workspaces, runs the full black-box pytest suite (`tests/test_outputs.py`)
against every mutant, verifies kill rate >= 85%, and emits:
  - reports/mutation_report.json
  - reports/mutation_report.md
"""
from __future__ import annotations

import ast
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parent.parent
ENV_DIR = REPO_ROOT / "environment"
SOL_SCRIPT = REPO_ROOT / "solution" / "apply_solution.py"
TEST_FILE = REPO_ROOT / "tests" / "test_outputs.py"
REPORTS_DIR = REPO_ROOT / "reports"


def _mutate_replace_once(src: str, old: str, new: str) -> str:
    if old not in src:
        raise ValueError(f"Mutation target snippet not found: {old!r}")
    out = src.replace(old, new, 1)
    ast.parse(out)  # Guarantee every mutant is syntactically valid Python AST!
    return out


# 24 targeted, realistic, non-equivalent code mutations across all 6 refactored modules
MUTATION_SPECS: list[dict] = [
    # --- ingest.py (5 mutants) ---
    {
        "id": "M_ING_01",
        "file": "ingest.py",
        "category": "validation_boundary",
        "description": "Allow negative timestamps (change `ts < 0` to `ts < -999999`)",
        "old": "and ts < 0:",
        "new": "and ts < -999999:",
    },
    {
        "id": "M_ING_02",
        "file": "ingest.py",
        "category": "validation_error_code",
        "description": "Misclassify UNKNOWN_EVENT_TYPE as INVALID_SCHEMA",
        "old": '"error_code": "UNKNOWN_EVENT_TYPE",',
        "new": '"error_code": "INVALID_SCHEMA",',
    },
    {
        "id": "M_ING_03",
        "file": "ingest.py",
        "category": "schema_boundary",
        "description": "Allow rank_pos == 0 (`rank_pos >= 1` -> `rank_pos >= 0`)",
        "old": 'and obj["rank_pos"] >= 1',
        "new": 'and obj["rank_pos"] >= 0',
    },
    {
        "id": "M_ING_04",
        "file": "ingest.py",
        "category": "bool_type_guard",
        "description": "Accept Python bool as int in _is_valid_int",
        "old": "return isinstance(val, int) and not isinstance(val, bool)",
        "new": "return isinstance(val, int)",
    },
    {
        "id": "M_ING_05",
        "file": "ingest.py",
        "category": "dlq_idempotency",
        "description": "Disable DLQ line_no deduplication across crash-resume",
        "old": "if cur.rowcount == 1:\n            newly_added.append(rec)",
        "new": "if True:\n            newly_added.append(rec)",
    },
    # --- session_join.py (5 mutants) ---
    {
        "id": "M_JOIN_01",
        "file": "session_join.py",
        "category": "deduplication_bypass",
        "description": "Skip duplicate continue guard so replayed events mutate session_state",
        "old": "if cur.rowcount == 0:\n            duplicates += 1\n            continue",
        "new": "if cur.rowcount == 0:\n            duplicates += 1",
    },
    {
        "id": "M_JOIN_02",
        "file": "session_join.py",
        "category": "out_of_order_join",
        "description": "Disable matching buffered early clicks when late impression arrives",
        "old": "if matched:\n                max_dwell = max(int(m[1]) for m in matched)",
        "new": "if False:\n                max_dwell = max(int(m[1]) for m in matched)",
    },
    {
        "id": "M_JOIN_03",
        "file": "session_join.py",
        "category": "click_capping",
        "description": "Increment click_count unboundedly instead of capping at 1 per impression",
        "old": "SET click_count = 1, dwell_ms = MAX(dwell_ms, ?)",
        "new": "SET click_count = click_count + 1, dwell_ms = MAX(dwell_ms, ?)",
    },
    {
        "id": "M_JOIN_04",
        "file": "session_join.py",
        "category": "session_timeout_boundary",
        "description": "Ignore session_timeout_sec upper bound (`<= ?` -> `<= ? + 100000`)",
        "old": "AND (? - imp_ts_utc) <= ?",
        "new": "AND (? - imp_ts_utc) <= (? + 100000)",
    },
    {
        "id": "M_JOIN_05",
        "file": "session_join.py",
        "category": "pending_click_buffering",
        "description": "Drop unmatched early clicks instead of buffering within watermark",
        "old": "if ts >= evict_cutoff:\n                    conn.execute(",
        "new": "if False and ts >= evict_cutoff:\n                    conn.execute(",
    },
    # --- features.py (5 mutants) ---
    {
        "id": "M_FEAT_01",
        "file": "features.py",
        "category": "position_bias_formula",
        "description": "Remove log2 position-bias weighting (constant weight 1.0)",
        "old": "return 1.0 / math.log2(rank_pos + 1)",
        "new": "return 1.0",
    },
    {
        "id": "M_FEAT_02",
        "file": "features.py",
        "category": "smoothing_prior",
        "description": "Alter Bayesian CTR smoothing prior alpha (0.05 -> 0.50)",
        "old": "CTR_ALPHA = 0.05",
        "new": "CTR_ALPHA = 0.50",
    },
    {
        "id": "M_FEAT_03",
        "file": "features.py",
        "category": "bm25_parameters",
        "description": "Corrupt Okapi BM25 k1 parameter (1.5 -> 0.2)",
        "old": "BM25_K1 = 1.5",
        "new": "BM25_K1 = 0.2",
    },
    {
        "id": "M_FEAT_04",
        "file": "features.py",
        "category": "hybrid_blend_weight",
        "description": "Corrupt hybrid ranking blend weight WEIGHT_BM25 (0.65 -> 0.20)",
        "old": "WEIGHT_BM25 = 0.65",
        "new": "WEIGHT_BM25 = 0.20",
    },
    {
        "id": "M_FEAT_05",
        "file": "features.py",
        "category": "ctr_click_weighting",
        "description": "Omit clicked position weight accumulation in feature rollup",
        "old": "if int(click_count) > 0:\n            entry[1] += c_cnt\n            entry[3] += w * c_cnt",
        "new": "if int(click_count) > 0:\n            entry[1] += c_cnt",
    },
    # --- index_builder.py (5 mutants) ---
    {
        "id": "M_IDX_01",
        "file": "index_builder.py",
        "category": "fault_rollback_safety",
        "description": "Ignore fail_during_index flag instead of raising mid-build fault",
        "old": "if fail_during_index:\n            idx_conn.close()",
        "new": "if False and fail_during_index:\n            idx_conn.close()",
    },
    {
        "id": "M_IDX_02",
        "file": "index_builder.py",
        "category": "manifest_integrity",
        "description": "Write corrupted manifest SHA-256 digest",
        "old": '"sha256": digest,',
        "new": '"sha256": "0" * 64,',
    },
    {
        "id": "M_IDX_03",
        "file": "index_builder.py",
        "category": "current_version_flag",
        "description": "Do not clear prior is_current=1 rows when publishing a new version",
        "old": 'conn.execute("UPDATE index_versions SET is_current = 0 WHERE is_current = 1;")',
        "new": "pass",
    },
    {
        "id": "M_IDX_04",
        "file": "index_builder.py",
        "category": "ranking_sort_order",
        "description": "Reverse top-K final_score sorting (ascending instead of descending)",
        "old": 'scored.sort(key=lambda r: (-r["final_score"], -r["impressions"], r["item_id"]))',
        "new": 'scored.sort(key=lambda r: (r["final_score"], -r["impressions"], r["item_id"]))',
    },
    {
        "id": "M_IDX_05",
        "file": "index_builder.py",
        "category": "atomic_pointer_swap",
        "description": "Skip writing CURRENT pointer file on publish",
        "old": 'os.replace(str(tmp_current), str(serving_dir / "CURRENT"))',
        "new": "pass",
    },
    # --- checkpoint.py & runner.py (4 mutants) ---
    {
        "id": "M_CKPT_01",
        "file": "checkpoint.py",
        "category": "checkpoint_persistence",
        "description": "No-op update_partition_checkpoints so pipeline_checkpoints stays empty",
        "old": "if not partition_max_offsets:\n        return",
        "new": "return",
    },
    {
        "id": "M_CKPT_02",
        "file": "checkpoint.py",
        "category": "checkpoint_hash",
        "description": "Truncate state_hash to invalid 8-char stub",
        "old": "state_hash = hashlib.sha256(\n            f\"p={part_id}|off={new_last_off}|cnt={part_count}\".encode(\"utf-8\")\n        ).hexdigest()",
        "new": 'state_hash = "deadbeef"',
    },
    {
        "id": "M_RUN_01",
        "file": "runner.py",
        "category": "crash_injection",
        "description": "Disable fail_after_batch crash simulation hook",
        "old": "if fail_after_batch > 0 and batch_num == fail_after_batch:",
        "new": "if False and fail_after_batch > 0 and batch_num == fail_after_batch:",
    },
    {
        "id": "M_RUN_02",
        "file": "runner.py",
        "category": "wal_mode_check",
        "description": "Disable SQLite WAL mode in schema.py (change WAL -> DELETE)",
        "file_override": "schema.py",
        "old": 'conn.execute("PRAGMA journal_mode=WAL;")',
        "new": 'conn.execute("PRAGMA journal_mode=DELETE;")',
    },
]


def _prepare_solved_workspace(dest: Path) -> None:
    shutil.copytree(ENV_DIR, dest)
    env = os.environ.copy()
    env["RANKSTREAM_APP_DIR"] = str(dest)
    env["RANKSTREAM_SKIP_RUN"] = "1"
    subprocess.run([sys.executable, str(SOL_SCRIPT)], env=env, check=True, capture_output=True)


def run_all_mutations() -> dict:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    started_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    t_global = time.perf_counter()

    # Pre-generate shared 60k seed once inside temp workspace to speed up mutant runs
    with tempfile.TemporaryDirectory(prefix="rankstream_mut_") as tmp_root:
        base_ws = Path(tmp_root) / "base_solved"
        _prepare_solved_workspace(base_ws)

        # Generate 60k seed once inside base_ws/data/events_60k.jsonl
        env_seed = os.environ.copy()
        env_seed["PYTHONPATH"] = str(base_ws)
        subprocess.run(
            [
                sys.executable,
                "-m",
                "pipeline.seed_events",
                "--seed",
                "202608394",
                "--count",
                "60000",
                "--out",
                str(base_ws / "data" / "events_60k.jsonl"),
            ],
            cwd=str(base_ws),
            env=env_seed,
            check=True,
            capture_output=True,
        )

        # Confirm clean reference solution passes 14/14 before mutating
        env_clean = os.environ.copy()
        env_clean["RANKSTREAM_APP_DIR"] = str(base_ws)
        clean_proc = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", str(TEST_FILE)],
            env=env_clean,
            capture_output=True,
            text=True,
        )
        if clean_proc.returncode != 0:
            raise RuntimeError(f"Reference solution failed clean pre-mutation check:\n{clean_proc.stdout}\n{clean_proc.stderr}")

        results = []
        killed = 0
        survived = 0

        for spec in MUTATION_SPECS:
            target_file = spec.get("file_override", spec["file"])
            mut_ws = Path(tmp_root) / f"ws_{spec['id']}"
            shutil.copytree(base_ws, mut_ws)
            py_path = mut_ws / "pipeline" / target_file
            orig_src = py_path.read_text(encoding="utf-8")
            mut_src = _mutate_replace_once(orig_src, spec["old"], spec["new"])
            py_path.write_text(mut_src, encoding="utf-8", newline="\n")

            # Remove stale __pycache__
            shutil.rmtree(mut_ws / "pipeline" / "__pycache__", ignore_errors=True)

            t0 = time.perf_counter()
            env_m = os.environ.copy()
            env_m["RANKSTREAM_APP_DIR"] = str(mut_ws)
            proc = subprocess.run(
                [sys.executable, "-m", "pytest", "-x", "-q", str(TEST_FILE)],
                env=env_m,
                capture_output=True,
                text=True,
                timeout=90,
            )
            elapsed_ms = int((time.perf_counter() - t0) * 1000)
            is_killed = proc.returncode != 0
            if is_killed:
                killed += 1
            else:
                survived += 1

            # Extract failing test name (normalized to POSIX repo-relative path)
            failed_test = None
            for line in (proc.stdout + "\n" + proc.stderr).splitlines():
                if line.startswith("FAILED "):
                    raw_ft = line.split("FAILED ", 1)[1].split(" - ", 1)[0].strip().replace("\\", "/")
                    if "tests/test_outputs.py::" in raw_ft:
                        raw_ft = "tests/test_outputs.py::" + raw_ft.split("tests/test_outputs.py::", 1)[1]
                    failed_test = raw_ft
                    break

            rec = {
                "id": spec["id"],
                "file": f"pipeline/{target_file}",
                "category": spec["category"],
                "description": spec["description"],
                "status": "killed" if is_killed else "survived",
                "exit_code": proc.returncode,
                "killed_by_test": failed_test,
                "elapsed_ms": elapsed_ms,
            }
            results.append(rec)
            print(f"[{rec['status'].upper():8s}] {rec['id']:10s} ({rec['file']:25s}) -> {rec['killed_by_test'] or 'SURVIVED'} ({elapsed_ms}ms)")
            shutil.rmtree(mut_ws, ignore_errors=True)

    total = len(results)
    kill_rate = round(killed / max(total, 1), 4)
    report = {
        "task_id": "rankstream-etl-17407",
        "executed_at_utc": started_at,
        "engine": "ast_verified_python_mutation_runner (cross-platform; setup.cfg mutmut profile included for Linux Harbor)",
        "total_mutants": total,
        "killed": killed,
        "survived": survived,
        "kill_rate": kill_rate,
        "threshold_required": 0.85,
        "passed": kill_rate >= 0.85,
        "total_elapsed_sec": round(time.perf_counter() - t_global, 2),
        "mutants": results,
    }

    json_path = REPORTS_DIR / "mutation_report.json"
    json_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")

    md_lines = [
        "# RankStream-ETL (#17407) — Mutation Testing Report",
        "",
        f"- **Executed (UTC)**: `{started_at}`",
        f"- **Total AST-Validated Mutants**: `{total}`",
        f"- **Killed**: `{killed}` | **Survived**: `{survived}` | **Kill Rate**: **`{kill_rate * 100:.2f}%`** (Target >= `85.0%` -> **{'PASSED' if report['passed'] else 'FAILED'}**)",
        f"- **Total Wall Time**: `{report['total_elapsed_sec']}s`",
        "",
        "| Mutant ID | Module | Category | Mutation Description | Status | Killed By | Time |",
        "|---|---|---|---|---|---|---:|",
    ]
    for m in results:
        md_lines.append(
            f"| `{m['id']}` | `{m['file']}` | `{m['category']}` | {m['description']} | **{m['status'].upper()}** | `{m['killed_by_test'] or '-'}` | {m['elapsed_ms']}ms |"
        )
    md_path = REPORTS_DIR / "mutation_report.md"
    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8", newline="\n")
    print(f"\nMutation summary: {killed}/{total} killed ({kill_rate * 100:.2f}%). Saved to {json_path}")
    return report


if __name__ == "__main__":
    rep = run_all_mutations()
    raise SystemExit(0 if rep["passed"] else 1)
