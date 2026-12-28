# RankStream-ETL — Harbor Ultra Long Horizon Benchmark (`#17407`)

**Domain**: Search & Recommendation · **Task Type**: Data Pipeline Refactoring · **Difficulty**: Hard · **Format**: Canonical Harbor (`task.toml`, `instruction.md`, `environment/Dockerfile`, `solution/solve.sh`, `tests/test.sh`)

## Overview
**RankStream-ETL** is a fully offline, reproducible Ultra Long Horizon engineering benchmark task where an AI coding agent must refactor a fragile monolithic Search & Recommendation batch ETL (`environment/pipeline/`) into a bounded-memory, fault-tolerant, idempotent streaming data pipeline serving position-weighted CTR and Okapi BM25 top-K search rankings.

Difficulty arises purely from **4 cross-module engineering interdependencies**:
1. **Streaming Ingestion, Validation, DLQ & Deduplication (`ingest.py` + `schema.py`)**: Quarantine `MALFORMED_JSON`, `NEGATIVE_TIMESTAMP`, `UNKNOWN_EVENT_TYPE`, and `INVALID_SCHEMA` records into `dead_letter_events.jsonl` (deduplicated by `line_no` across restarts) while deduplicating valid events on `(event_id, partition_id, offset_seq)`.
2. **Bounded-Memory Watermark Session Join (`session_join.py`)**: Replace unbounded in-memory batch dicts (`>32 MB`) with SQLite WAL-backed sliding watermark state (`watermark_sec=300`, `session_timeout_sec=1800`) handling cross-batch and out-of-order early clicks, capping `<=1` click per impression, and staying strictly `<= 32 MB` peak Python heap via `tracemalloc` on 60,000 events.
3. **Position-Bias Weighted CTR, Okapi BM25 & Two-Phase Atomic Index Publish (`features.py` + `index_builder.py`)**: Compute exact smoothed `pos_weighted_ctr` (`w(r) = 1/log2(r+1)`) and Okapi BM25 (`k1=1.5, b=0.75`), build versioned `serving/versions/<version_id>/serving_index.sqlite` + SHA-256 `manifest.json`, and atomically swap `serving/CURRENT` via `os.replace()` so `fail_during_index=True` leaves live search serving 100% untouched.
4. **Transactional WAL Batch Checkpoints & Crash-Resume Parity (`checkpoint.py` + `runner.py`)**: Commit each batch atomically with per-partition `pipeline_checkpoints(partition_id, last_offset, state_hash, updated_at_utc)` so `fail_after_batch=5` crash + resume produces exact parity with uninterrupted single-pass runs.

## Repository Layout
```text
order_17407_rankstream_etl/
├── task.toml                              # Harbor metadata, timeouts & 2vCPU/2GB offline bounds
├── instruction.md                         # Non-leaky agent specification & exact invariants
├── setup.cfg                              # Optional Linux mutmut profile
├── environment/
│   ├── Dockerfile                         # python:3.11-slim offline image (excludes tests/ & solution/)
│   ├── requirements.txt                   # Pinned dependencies
│   └── pipeline/                          # Legacy monolithic baseline + deterministic 60k seed_events.py
├── solution/
│   ├── solve.sh                           # Canonical Harbor oracle entrypoint (LF)
│   ├── apply_solution.py                  # Cross-platform idempotent solution installer
│   └── reference_pipeline/                # Refactored reference modules
├── tests/
│   ├── test.sh                            # Canonical Harbor verifier writing /logs/verifier/reward.txt
│   └── test_outputs.py                    # 14 independent black-box, memory, crash & anti-cheat tests
├── milestones/
│   ├── dag.json                           # Machine-readable M1->M2->M3->M4 dependency DAG
│   ├── MILESTONES.md                      # Milestone breakdown & cross-module rationale
│   └── checkpoints/check_m1..m4.py        # Executable per-milestone pytest checkpoints
├── scripts/
│   ├── verify_all.py                      # Master end-to-end offline verifier + negative samples + PII scan
│   ├── verify_all.sh                      # Linux/Harbor shell wrapper
│   └── run_mutation_tests.py              # Cross-platform 24-mutant AST mutation test runner
├── reports/
│   ├── verification_summary.json          # End-to-end verification metrics
│   ├── mutation_report.json & .md         # 24-mutant empirical kill-rate report
│   ├── model_trial_trajectory.jsonl & .md # Isolated blind AI agent trial run (timestamps/wait/tokens)
│   ├── anti_cheat_audit.md                # Isolation, dynamic entropy & negative-sample audit
│   └── pii_secret_scan.log                # Automated PII/secret scan (0 findings)
└── LICENSE_AND_PROVENANCE.md              # 100% original provenance & AI training/eval/derivative grant
```

## Quick Verification Commands
### Native Cross-Platform (Windows / Linux / macOS)
```bash
# 1. End-to-end verification (determinism, empty-submit FAIL, reference 14/14 PASS, M1-M4 gating, anti-cheat, PII scan)
python scripts/verify_all.py

# 2. 24-mutant AST mutation test suite (asserts kill_rate >= 85%)
python scripts/run_mutation_tests.py
```

### Offline Docker Harbor Run (Linux)
```bash
docker build --no-cache -t rankstream-etl:v1 environment/

# Empty baseline (expected exit code 1)
docker run --rm --network=none -v "$PWD/tests:/tests:ro" rankstream-etl:v1 bash /tests/test.sh

# Reference oracle solution (expected exit code 0, reward=1)
docker run --rm --network=none -v "$PWD/tests:/tests:ro" -v "$PWD/solution:/solution:ro" \
    rankstream-etl:v1 bash -c "bash /solution/solve.sh && bash /tests/test.sh"
```
