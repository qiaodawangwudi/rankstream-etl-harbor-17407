# Task: RankStream-ETL — Search & Recommendation Data Pipeline Refactoring

## Context
You are taking over **RankStream-ETL**, a Search & Recommendation offline/nearline feature and serving-index pipeline located in `/app/pipeline` (or the directory specified by `RANKSTREAM_APP_DIR` when running outside Docker).

The legacy batch pipeline was written for small prototypes and has begun failing in production as daily search impression/click streams grew to tens of thousands of multi-partition events:
1. **Fragile Ingestion & Duplicate Inflation**: Replayed partition offsets inflate impressions and clicks, while single corrupted JSON lines, negative timestamps, unknown event types, or malformed records crash the entire run instead of being isolated to a dead-letter queue (DLQ).
2. **Unbounded Memory & Broken Cross-Batch Joins**: The legacy joiner materializes full event histories and copies in Python memory (exceeding the `32 MB` Python heap ceiling on the 60,000-event stream) and drops out-of-order clicks/impressions across batch boundaries.
3. **In-Place Index Overwrite & Unweighted CTR Skew**: The legacy index builder truncates and overwrites `serving_index.sqlite` in place — any failure mid-build corrupts live search serving — and ignores position-bias weighting when computing CTR.
4. **Non-Idempotent Restarts**: There are no transactional per-batch WAL checkpoints; restarting after a mid-stream crash (`fail_after_batch=N`) double-counts previously processed events and drifts ranking features.

## Objective
Refactor the modules under `pipeline/` (`schema.py`, `ingest.py`, `session_join.py`, `features.py`, `index_builder.py`, `checkpoint.py`, `runner.py`) into a bounded-memory, fault-tolerant, idempotent streaming pipeline while preserving the public CLI and Python entrypoints.

---

## Required Public Interfaces
Keep both entrypoints working cleanly:
- **CLI**:
  ```bash
  python -m pipeline.runner \
      --input /app/data/events_60k.jsonl \
      --work-dir /app/work \
      --batch-size 2000 \
      --watermark-sec 300 \
      --session-timeout-sec 1800 \
      [--fail-after-batch 0] \
      [--fail-during-index]
  ```
- **Python API**:
  - `from pipeline.runner import run_pipeline, PipelineResult`
    ```python
    run_pipeline(
        input_path: str | Path,
        work_dir: str | Path,
        batch_size: int = 2000,
        watermark_sec: int = 300,
        session_timeout_sec: int = 1800,
        fail_after_batch: int = 0,
        fail_during_index: bool = False,
    ) -> PipelineResult
    ```
  - `from pipeline.index_builder import query_top_k`
    ```python
    query_top_k(work_dir: str | Path, query_text: str, k: int = 10) -> list[dict]
    ```

---

## Detailed Engineering & Mathematical Specifications

### 1. Required SQLite WAL State Schema (`<work_dir>/state.sqlite`)
Configure SQLite with `PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;` and maintain these 5 core tables (you may add auxiliary tables/indexes as needed):
1. `raw_events`: unique key `PRIMARY KEY (event_id, partition_id, offset_seq)` storing accepted events (`event_id`, `partition_id`, `offset_seq`, `event_type`, `session_id`, `query_text`, `query_hash`, `item_id`, `rank_pos`, `event_ts_utc`, `dwell_ms`).
2. `session_state`: persisted impression-to-click session attribution state (`imp_event_id`, `session_id`, `item_id`, `query_hash`, `rank_pos`, `imp_ts_utc`, `click_count`, `dwell_ms`, `evicted`).
3. `item_features`: aggregated `(item_id, query_hash)` ranking features (`item_id`, `query_hash`, `query_text`, `impressions`, `clicks`, `pos_weighted_ctr`, `bm25_score`, `final_score`).
4. `index_versions`: published serving index audit trail (`version_id`, `sha256_manifest`, `row_count`, `is_current`, `published_at_utc`).
5. `pipeline_checkpoints`: per-partition monotonic progress (`partition_id`, `last_offset`, `state_hash`, `updated_at_utc`).

### 2. Event Validation, Deduplication & Dead-Letter Queue (`ingest.py`)
Read the input `.jsonl` stream line-by-line (never load all lines into a list). Assign 1-based `line_no` to each line.
Validate each line in this priority order:
1. Invalid UTF-8, invalid JSON syntax, or non-object JSON root -> `error_code = "MALFORMED_JSON"`.
2. `event_ts_utc` present as an `int`/`float` (not `bool`) and `< 0` -> `error_code = "NEGATIVE_TIMESTAMP"`.
3. `event_type` present as a string and not in `{"impression", "click"}` -> `error_code = "UNKNOWN_EVENT_TYPE"`.
4. Any missing or invalid required field -> `error_code = "INVALID_SCHEMA"`:
   - `event_id`, `session_id`, `query_text`, `item_id`: non-empty `str` (stripped length > 0).
   - `event_type`: `"impression"` or `"click"`.
   - `partition_id`, `offset_seq`, `event_ts_utc`: `int` (not `bool`) and `>= 0`.
   - `rank_pos`: `int` (not `bool`) and `>= 1`.
   - `dwell_ms` (optional, default `0`): `int` (not `bool`) and `>= 0`.

For every invalid line:
- Do NOT abort the pipeline.
- Append one JSON object to `<work_dir>/dead_letter_events.jsonl`:
  `{"line_no": <int>, "error_code": "<CODE>", "raw_preview": "<first 160 chars of raw line stripped of trailing newline>"}`.
- **Idempotency across restarts**: Never write duplicate DLQ entries for the same `line_no` when resuming after a crash or re-running on the same input file.

For every valid event:
- Deduplicate strictly by `(event_id, partition_id, offset_seq)` via `raw_events`. Replayed duplicates must be ignored completely.

### 3. Bounded-Memory Watermark Session Join (`session_join.py`)
- Query normalization:
  - `normalized_query = " ".join(query_text.lower().split())`
  - `query_hash = hashlib.sha1(normalized_query.encode("utf-8")).hexdigest()[:16]`
- Impression-to-click attribution:
  - A valid `click` matches an `impression` with the same `(session_id, item_id, query_hash)` when `0 <= click.event_ts_utc - imp.event_ts_utc <= session_timeout_sec` (default `1800`).
  - If multiple impressions match, attribute to the **latest** valid impression (`imp_ts_utc <= click_ts`) that has not yet been clicked (falling back to the latest valid impression if all matching impressions were already clicked).
  - **Out-of-order arrivals**: Handle both (a) clicks arriving in later batches after their impression, and (b) clicks arriving slightly before their impression in stream order within `watermark_sec` (default `300`) by buffering unmatched clicks in SQLite and matching them when the impression arrives before eviction.
  - **Watermark eviction**: Track `max_seen_ts`; mark impressions with `imp_ts_utc < max_seen_ts - session_timeout_sec - watermark_sec` as `evicted = 1` (preventing expired impressions from accepting late clicks beyond the window) and prune expired pending clicks older than `max_seen_ts - session_timeout_sec - watermark_sec`.
  - **Click capping**: Each unique impression (`imp_event_id`) contributes at most `1` attributed click (`click_count in {0, 1}` so `0 <= clicks <= impressions`). Multiple clicks matching the same impression keep `click_count = 1` and update `dwell_ms = max(existing_dwell_ms, click.dwell_ms)`.
- **Memory budget**: Processing the 60,000-event dataset MUST keep peak Python heap usage measured by `tracemalloc.get_traced_memory()[1]` at or below **`32 MB` (`33,554,432` bytes)**.

### 4. Feature Computation & Ranking Math (`features.py` & `index_builder.py`)
- **Position-Bias Weighted Smoothed CTR (`pos_weighted_ctr`)**:
  - For each impression at 1-based rank $r = \text{rank\_pos} \ge 1$, define position weight:
    $$w(r) = \frac{1.0}{\log_2(r + 1)}$$
  - For each `(item_id, query_hash)` pair across all deduplicated impressions $i$:
    $$\text{pos\_weighted\_ctr} = \text{round}\!\left(\frac{0.05 + \sum_i c_i \cdot w(r_i)}{1.0 + \sum_i w(r_i)},\ 6\right)$$
    where $c_i \in \{0, 1\}$ is the attributed click indicator for impression $i$.
  - If an item has `0` impressions for a queried `query_hash` during `query_top_k`, use the smoothed prior `0.05` (`0.05 / 1.0`).
- **Okapi BM25 (`bm25_score`)**:
  - Build each item's catalog document text deterministically from `item_title` and `item_tags` seen on valid events for that `item_id` (falling back to `item_id` if empty).
  - Tokenize text with `re.findall(r"[a-z0-9]+", text.lower())`.
  - Over the corpus of all $N$ indexed unique items (average document length $\text{avgdl}$), with $k_1 = 1.5, b = 0.75$:
    $$\text{IDF}(t) = \ln\!\left(1.0 + \frac{N - \text{df}(t) + 0.5}{\text{df}(t) + 0.5}\right)$$
    $$\text{BM25}(d, q) = \text{round}\!\left(\sum_{t \in \text{unique\_tokens}(q)} \text{IDF}(t) \cdot \frac{\text{tf}(t, d) \cdot (k_1 + 1)}{\text{tf}(t, d) + k_1 \cdot \left(1 - b + b \cdot \frac{|d|}{\text{avgdl}}\right)},\ 6\right)$$
- **Hybrid Ranking Score (`final_score`) & `query_top_k`**:
  - `final_score = round(0.65 * bm25_score + 0.35 * (pos_weighted_ctr * 10.0), 6)`
  - `query_top_k(work_dir, query_text, k=10)` MUST read strictly from the active serving index indicated by `<work_dir>/serving/CURRENT`, verify its `manifest.json` SHA-256 matches `serving_index.sqlite`, score all candidate items matching at least one query token or present in `item_features` for `query_hash`, and return up to `k` dicts:
    `{"item_id": str, "bm25_score": float, "pos_weighted_ctr": float, "final_score": float, "impressions": int, "clicks": int}`
    sorted deterministically by `(-final_score, -impressions, item_id)`.

### 5. Two-Phase Atomic Index Publish & Fault Isolation (`index_builder.py`)
- Never modify the active serving index in place.
- Build each new version inside a staging directory `<work_dir>/serving/versions/<version_id>/` containing:
  - `serving_index.sqlite` (self-contained with `item_docs`, `inverted_index`, `corpus_stats`, `item_features`)
  - `manifest.json` (`version_id`, `index_file`, `sha256`, `row_count`, `published_at_utc`)
- If `fail_during_index=True`, simulate an interrupted build during staging by raising `RuntimeError("Simulated index build failure")` **before** updating `CURRENT` or `index_versions.is_current`, leaving any previously published `CURRENT` version 100% intact and queryable.
- On success, close and hash `serving_index.sqlite`, write `manifest.json`, record the version in `state.sqlite.index_versions` with `is_current=1` (clearing previous `is_current=0` atomically), and atomically swap `<work_dir>/serving/CURRENT` via temp file + `os.replace()`.

### 6. Atomic WAL Batch Checkpoints & Crash-Resume Parity (`checkpoint.py` & `runner.py`)
- Stream the input file in batches of `batch_size` lines (default `2000`).
- Commit each batch atomically (`BEGIN IMMEDIATE`) to `state.sqlite`, updating `raw_events`, `session_state`, `item_catalog`, DLQ tracking, and `pipeline_checkpoints(partition_id, last_offset, state_hash, updated_at_utc)` together.
- `last_offset` per partition must be monotonically non-decreasing; `state_hash` must be a non-empty deterministic SHA-256 hex digest reflecting committed partition progress.
- If `fail_after_batch > 0`, raise `RuntimeError(f"Simulated crash after batch {fail_after_batch}")` immediately after committing batch `fail_after_batch`.
- Re-running `run_pipeline` on the same `input_path` and `work_dir` after a crash (or after a completed run) must resume cleanly and produce **exact parity** across `item_features`, `dead_letter_events.jsonl`, and `query_top_k()` outputs compared with an uninterrupted single pass.
