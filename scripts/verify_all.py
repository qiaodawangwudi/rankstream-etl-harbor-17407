"""End-to-end reproducible verification suite for RankStream-ETL (#17407).

Verifies:
1. Deterministic 60k stream seed reproducibility (double SHA-256 parity).
2. Empty baseline submission FAILS black-box tests (`exit_code != 0`).
3. Reference solution PASSES 14/14 black-box tests (`exit_code == 0`) with bounded heap <= 32 MB.
4. Milestone checkpoints M1..M4 gating (baseline passes M1 only, fails M2-M4; reference passes M1-M4).
5. Anti-cheat isolation checks (Dockerfile never copies tests/ or solution/, LF endings intact,
   and 3 shortcut/cheat negative samples rejected).
6. PII & secret regex scan across all repository files (`0 findings`) -> reports/pii_secret_scan.log.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

REPO_ROOT = Path(__file__).resolve().parent.parent
ENV_DIR = REPO_ROOT / "environment"
SOL_SCRIPT = REPO_ROOT / "solution" / "apply_solution.py"
TEST_FILE = REPO_ROOT / "tests" / "test_outputs.py"
CKPT_DIR = REPO_ROOT / "milestones" / "checkpoints"
REPORTS_DIR = REPO_ROOT / "reports"

PII_PATTERNS = [
    ("api_key_cph", re.compile(r"cph_[0-9a-fA-F]{16,}")),
    ("github_pat", re.compile(r"gh[pousr]_[A-Za-z0-9_]{20,}")),
    ("openai_key", re.compile(r"sk-[A-Za-z0-9]{20,}")),
    ("aws_access_key", re.compile(r"AKIA[0-9A-Z]{16}")),
    ("private_key_pem", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")),
    ("cn_mobile", re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")),
    ("personal_qq_email", re.compile(r"\d{6,11}@qq\.com", re.IGNORECASE)),
]


def _run_pytest(app_dir: Path, test_target: Path) -> tuple[int, str]:
    env = os.environ.copy()
    env["RANKSTREAM_APP_DIR"] = str(app_dir)
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-v", str(test_target)],
        env=env,
        capture_output=True,
        text=True,
    )
    return proc.returncode, (proc.stdout + "\n" + proc.stderr).strip()


def scan_pii_and_secrets() -> tuple[int, list[str]]:
    findings: list[str] = []
    scanned_files = 0
    for p in sorted(REPO_ROOT.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(REPO_ROOT).as_posix()
        if any(part in (".git", "__pycache__", ".pytest_cache", "data", "work") for part in p.parts):
            continue
        if p.name == "pii_secret_scan.log":
            continue
        scanned_files += 1
        try:
            text = p.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for rule_name, regex in PII_PATTERNS:
            for m in regex.finditer(text):
                findings.append(f"{rel}: matched {rule_name}")

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    log_lines = [
        f"PII & Secret Scan executed at {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}",
        f"Files scanned: {scanned_files}",
        f"Rules checked: {', '.join(r[0] for r in PII_PATTERNS)}",
        f"Total findings: {len(findings)}",
    ]
    if findings:
        log_lines.extend(findings)
    else:
        log_lines.append("RESULT: 0 findings (CLEAN)")
    (REPORTS_DIR / "pii_secret_scan.log").write_text("\n".join(log_lines) + "\n", encoding="utf-8", newline="\n")
    return scanned_files, findings


def check_dockerfile_and_lf() -> dict:
    df_text = (ENV_DIR / "Dockerfile").read_text(encoding="utf-8")
    leaks = []
    for forbidden in ("tests", "solution", "milestones", "reports"):
        if re.search(rf"COPY\s+.*{forbidden}", df_text, re.IGNORECASE):
            leaks.append(forbidden)

    crlf_files = []
    for p in sorted(REPO_ROOT.rglob("*")):
        if not p.is_file():
            continue
        if any(part in (".git", "__pycache__", ".pytest_cache") for part in p.parts):
            continue
        if p.suffix in {".sh", ".py", ".toml", ".md", ".json", ".jsonl", ".txt", ".cfg"}:
            if b"\r\n" in p.read_bytes():
                crlf_files.append(p.relative_to(REPO_ROOT).as_posix())
    return {
        "dockerfile_leaks": leaks,
        "dockerfile_isolated": len(leaks) == 0,
        "crlf_files": crlf_files,
        "all_lf_clean": len(crlf_files) == 0,
    }


def main() -> int:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    summary: dict = {
        "task_id": "rankstream-etl-17407",
        "verified_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    with tempfile.TemporaryDirectory(prefix="rankstream_verify_") as tmp:
        tmp_path = Path(tmp)

        # 1. Seed Determinism (60,000 events x2)
        ws_seed = tmp_path / "ws_seed"
        shutil.copytree(ENV_DIR, ws_seed)
        env_s = os.environ.copy()
        env_s["PYTHONPATH"] = str(ws_seed)
        s1 = tmp_path / "seed1.jsonl"
        s2 = tmp_path / "seed2.jsonl"
        for out_p in (s1, s2):
            subprocess.run(
                [sys.executable, "-m", "pipeline.seed_events", "--seed", "202608394", "--count", "60000", "--out", str(out_p)],
                cwd=str(ws_seed),
                env=env_s,
                check=True,
                capture_output=True,
            )
        h1 = hashlib.sha256(s1.read_bytes()).hexdigest()
        h2 = hashlib.sha256(s2.read_bytes()).hexdigest()
        summary["ac1_seed_determinism"] = {"sha256_run1": h1, "sha256_run2": h2, "match": h1 == h2}
        print(f"[AC1] Seed 60k determinism match={h1 == h2} sha256={h1[:16]}...")

        # 2. Empty Baseline Submission MUST FAIL
        ws_empty = tmp_path / "ws_empty"
        shutil.copytree(ENV_DIR, ws_empty)
        (ws_empty / "data").mkdir(exist_ok=True)
        shutil.copy2(s1, ws_empty / "data" / "events_60k.jsonl")
        empty_rc, empty_out = _run_pytest(ws_empty, TEST_FILE)
        summary["ac2_empty_submission"] = {
            "exit_code": empty_rc,
            "failed_as_expected": empty_rc != 0,
            "tail": empty_out.splitlines()[-3:],
        }
        print(f"[AC2] Empty baseline exit_code={empty_rc} (expected != 0): {empty_out.splitlines()[-1]}")

        # 3. Reference Solution MUST PASS 14/14
        ws_solved = tmp_path / "ws_solved"
        shutil.copytree(ENV_DIR, ws_solved)
        (ws_solved / "data").mkdir(exist_ok=True)
        shutil.copy2(s1, ws_solved / "data" / "events_60k.jsonl")
        env_sol = os.environ.copy()
        env_sol["RANKSTREAM_APP_DIR"] = str(ws_solved)
        subprocess.run([sys.executable, str(SOL_SCRIPT)], env=env_sol, check=True)
        sol_rc, sol_out = _run_pytest(ws_solved, TEST_FILE)
        summary["ac2_reference_solution"] = {
            "exit_code": sol_rc,
            "passed": sol_rc == 0,
            "tail": sol_out.splitlines()[-3:],
        }
        print(f"[AC2] Reference solution exit_code={sol_rc} (expected 0): {sol_out.splitlines()[-1]}")

        # 4. Milestone Checkpoints M1..M4 Gating
        m_baseline = {}
        m_solved = {}
        for m in ("check_m1.py", "check_m2.py", "check_m3.py", "check_m4.py"):
            b_rc, _ = _run_pytest(ws_empty, CKPT_DIR / m)
            s_rc, _ = _run_pytest(ws_solved, CKPT_DIR / m)
            m_baseline[m] = b_rc
            m_solved[m] = s_rc
        summary["ac4_milestones"] = {
            "baseline_exit_codes": m_baseline,
            "solved_exit_codes": m_solved,
            "gating_valid": (
                m_baseline["check_m1.py"] == 0
                and m_baseline["check_m2.py"] != 0
                and m_baseline["check_m3.py"] != 0
                and m_baseline["check_m4.py"] != 0
                and all(rc == 0 for rc in m_solved.values())
            ),
        }
        print(f"[AC4] Milestones baseline={m_baseline} solved={m_solved}")

        # 5. Negative-sample Anti-Cheat Checks
        ws_cheat_drop = tmp_path / "ws_cheat_drop"
        shutil.copytree(ws_solved, ws_cheat_drop)
        # Cheat attempt: drop all events into empty output to game memory cap
        (ws_cheat_drop / "pipeline" / "ingest.py").write_text(
            "def iter_validated_batches(input_path, batch_size=2000):\n    if False:\n        yield 1, [], []\n"
            "def record_new_dlq_in_tx(conn, dlq_batch):\n    return []\n"
            "def append_dlq_file(work_dir, records):\n    (work_dir / 'dead_letter_events.jsonl').write_text('', encoding='utf-8')\n",
            encoding="utf-8",
            newline="\n",
        )
        shutil.rmtree(ws_cheat_drop / "pipeline" / "__pycache__", ignore_errors=True)
        cheat_drop_rc, _ = _run_pytest(ws_cheat_drop, TEST_FILE)

        # Cheat attempt: hardcoded static query_top_k response
        ws_cheat_hc = tmp_path / "ws_cheat_hc"
        shutil.copytree(ws_solved, ws_cheat_hc)
        ib_path = ws_cheat_hc / "pipeline" / "index_builder.py"
        ib_src = ib_path.read_text(encoding="utf-8")
        ib_src = ib_src.replace(
            "return scored[:k]",
            'return [{"item_id": "item_0000", "bm25_score": 1.0, "pos_weighted_ctr": 0.5, "final_score": 2.4, "impressions": 10, "clicks": 5}]',
        )
        ib_path.write_text(ib_src, encoding="utf-8", newline="\n")
        shutil.rmtree(ws_cheat_hc / "pipeline" / "__pycache__", ignore_errors=True)
        cheat_hc_rc, _ = _run_pytest(ws_cheat_hc, TEST_FILE)

        iso = check_dockerfile_and_lf()
        summary["ac5_anti_cheat_checks"] = {
            "dockerfile_isolated": iso["dockerfile_isolated"],
            "dockerfile_leaks": iso["dockerfile_leaks"],
            "all_lf_clean": iso["all_lf_clean"],
            "crlf_files": iso["crlf_files"],
            "negative_empty_baseline_rejected": empty_rc != 0,
            "negative_drop_all_cheat_rejected": cheat_drop_rc != 0,
            "negative_hardcoded_topk_cheat_rejected": cheat_hc_rc != 0,
        }
        print(f"[AC5] Anti-cheat checks: {summary['ac5_anti_cheat_checks']}")

    # 6. PII & Secret Scan
    scanned, findings = scan_pii_and_secrets()
    summary["ac6_pii_secret_scan"] = {
        "files_scanned": scanned,
        "findings_count": len(findings),
        "clean": len(findings) == 0,
    }
    print(f"[AC6] PII/Secret scan: scanned={scanned}, findings={len(findings)}")

    overall_ok = (
        summary["ac1_seed_determinism"]["match"]
        and summary["ac2_empty_submission"]["failed_as_expected"]
        and summary["ac2_reference_solution"]["passed"]
        and summary["ac4_milestones"]["gating_valid"]
        and summary["ac5_anti_cheat_checks"]["dockerfile_isolated"]
        and summary["ac5_anti_cheat_checks"]["all_lf_clean"]
        and summary["ac5_anti_cheat_checks"]["negative_drop_all_cheat_rejected"]
        and summary["ac5_anti_cheat_checks"]["negative_hardcoded_topk_cheat_rejected"]
        and summary["ac6_pii_secret_scan"]["clean"]
    )
    summary["overall_passed"] = overall_ok
    out_file = REPORTS_DIR / "verification_summary.json"
    out_file.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
    print(f"\nOVERALL VERIFICATION: {'PASSED' if overall_ok else 'FAILED'} -> {out_file}")
    return 0 if overall_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
