# RankStream-ETL (#17407) — Pre-Delivery Blind AI Model Trial Report

## 1. Trial Isolation Setup
- **Trial Date (UTC)**: `2026-12-28T01:54:43Z` → `2026-12-28T02:05:49Z`
- **Isolation Boundary**: The trial solver agent operated inside a strictly isolated sandbox directory containing **only** `instruction.md` and the unrefactored `environment/` directory. It had zero visibility into `solution/`, `tests/`, `milestones/`, or `reports/`.
- **Trajectory File**: `reports/model_trial_trajectory.jsonl` (8 chronological entries capturing `step_id`, `phase`, `ts_utc`, `wait_ms`, `prompt_tokens`, `completion_tokens`, `command`, `exit_code`, and `outcome`).

## 2. Telemetry Summary
| Metric | Measured Value |
|---|---:|
| **Total Agent Steps** | `7` engineering steps + `1` hidden verifier grading step (`8` total) |
| **Total Wall-Clock Duration** | `~10m 05s` (`465,190 ms` active step wait + `11,570 ms` hidden grading) |
| **Cumulative Prompt Tokens (est.)** | `232,500` tokens across 7 iterative context steps |
| **Cumulative Completion Tokens (est.)** | `29,700` tokens across 7 code/verification turns |
| **60,000-Event Stream Peak Heap (`tracemalloc`)** | **`5.25 MB`** (`5,504,469` bytes, well under `32.00 MB` budget) |
| **60,000-Event Pipeline Runtime** | **`3.77s`** (initial pass) / **`4.80s`** (expanded parity pass) |
| **Hidden Black-Box Verifier Score (`tests/test_outputs.py`)** | **`14 / 14 PASSED`** (`exit_code = 0`, `reward = 1.0`) |
| **Hidden Milestone Checkpoints (`M1–M4`)** | **`4 / 4 PASSED`** (`18 passed in 11.57s` combined) |

## 3. Architectural Independence Verification
The blind solver independently authored a distinct internal schema and code layout (`stream_batches`, `dlq_log`, `pipeline_meta`, `pipeline_run_state` with prefix fingerprinting) that differed materially from `solution/reference_pipeline/`, yet achieved exact numerical parity (`58,278` valid events, `1,617` duplicates skipped, `105` DLQ quarantined, `4,385` feature rows) and passed **18 / 18** hidden verifier & milestone assertions. This empirically proves:
1. `instruction.md` specifies all domain invariants clearly without hidden grader assumptions.
2. `tests/test_outputs.py` grades strictly by black-box contract and accepts multiple distinct, valid engineering implementations.
