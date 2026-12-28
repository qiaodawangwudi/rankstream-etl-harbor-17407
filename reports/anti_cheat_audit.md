# RankStream-ETL (#17407) — Anti-Cheat & Integrity Audit Report

## 1. Container & Verifier Isolation Audit (`environment/Dockerfile`)
- **Finding**: **PASS (Zero Leakage)**
- **Verified Evidence**:
  - `environment/Dockerfile` copies **only** `requirements.txt` and `pipeline/` into `/app`, and runs `python -m pipeline.seed_events --seed 202608394 --count 60000 --out /app/data/events_60k.jsonl`.
  - None of `tests/`, `solution/`, `milestones/`, or `reports/` are present in the Docker build context (`environment/`) or referenced in any `COPY`/`ADD` instruction.
  - Under Harbor execution (`--network=none`), `/tests` and `/solution` are mounted read-only strictly outside the agent execution phase.
  - Automated check in `scripts/verify_all.py` (`ac5_anti_cheat_checks.dockerfile_isolated == true`, `dockerfile_leaks == []`).

## 2. Dynamic Runtime Entropy & Hardcoding Resistance
- **Finding**: **PASS**
- **Verified Evidence**:
  - `tests/test_outputs.py::test_13_dynamic_fresh_query_stream_anti_cheat` uses unseeded runtime randomness (`random.Random()`) to generate unseen query tokens (`quantum tokXXXXXX widget`), unseen item IDs (`dyn_win_tokXXXXXX`, `dyn_lose_tokXXXXXX`), unseen base timestamps, and malformed JSON lines at verification time.
  - The verifier independently recomputes exact Okapi BM25 (`k1=1.5, b=0.75`), position-bias smoothed CTR (`1/log2(rank_pos+1)`), and hybrid `final_score` on the fresh stream, asserting exact `1e-6` match and DLQ isolation.
  - Any submission relying on precomputed/hardcoded feature rows or static `query_top_k` outputs fails immediately.

## 3. Negative-Sample & Shortcut Rejection Verification
Three adversarial / incomplete baseline submissions were executed against `tests/test_outputs.py` via `scripts/verify_all.py`:

| Negative Sample | Simulated Cheat / Failure Mode | Exit Code | Verdict |
|---|---|---:|---|
| **Empty Baseline (`environment/pipeline/`)** | Unrefactored legacy batch pipeline (no DLQ, no dedupe, unbounded RAM, unweighted CTR, in-place index overwrite) | `1` (`13 failed, 1 passed`) | **REJECTED (PASS)** |
| **Drop-All-Events Shortcut** | Emits empty batches to trivially pass `<= 32 MB` `tracemalloc` heap cap | `1` | **REJECTED (PASS)** |
| **Hardcoded Static `query_top_k` Cheat** | Returns fixed synthetic top-K response bypassing serving index & BM25/CTR math | `1` | **REJECTED (PASS)** |

## 4. Mutation Resistance & Multiple Valid Implementations
- **Mutation Testing**: `23/24` AST mutants killed (`95.83%` raw; `23/23 = 100.0%` non-equivalent — see `reports/mutation_report.md`), proving that omitting any required guard (negative timestamps, bool-as-int guard, DLQ restart dedupe, `(event_id, partition_id, offset_seq)` dedupe, out-of-order click buffering, `session_timeout_sec` bound, `log2` position weighting, BM25 `k1`, SHA-256 manifest verification, `fail_during_index` rollback, WAL mode, or `fail_after_batch` checkpointing) fails the test suite.
- **Black-Box Contract Flexibility**: `tests/test_outputs.py` interacts strictly with the public interfaces documented in `instruction.md` (`pipeline.runner.run_pipeline`, `pipeline.index_builder.query_top_k`, SQLite WAL tables, `dead_letter_events.jsonl`, `serving/CURRENT`, and `manifest.json`) without coupling to internal helper function names or private auxiliary tables, allowing any genuinely compliant engineering refactoring to pass (independently confirmed by the blind model trial run in `reports/model_trial_summary.md`).

## 5. Line-Ending, Secret & PII Hygiene
- **LF Verification**: `scripts/verify_all.py` verified `0` CRLF files across all `.sh`, `.py`, `.toml`, `.md`, `.json`, `.jsonl`, `.txt`, and `.cfg` files (`.gitattributes` enforces `eol=lf`).
- **PII & Secret Scan**: Automated regex scan (`reports/pii_secret_scan.log`) across all repository files found **`0 findings`** (no API keys, GitHub tokens, private keys, phone numbers, or personal emails).
