# RankStream-ETL (#17407) — Mutation Testing Report

- **Executed (UTC)**: `2026-12-28T01:57:15Z`
- **Total AST-Validated Mutants**: `24`
- **Killed**: `23` | **Survived**: `1` | **Kill Rate**: **`95.83%`** (Target >= `85.0%` -> **PASSED**)
- **Total Wall Time**: `157.8s`

| Mutant ID | Module | Category | Mutation Description | Status | Killed By | Time |
|---|---|---|---|---|---|---:|
| `M_ING_01` | `pipeline/ingest.py` | `validation_boundary` | Allow negative timestamps (change `ts < 0` to `ts < -999999`) | **KILLED** | `tests/test_outputs.py::test_02_malformed_events_quarantined_to_dlq` | 1053ms |
| `M_ING_02` | `pipeline/ingest.py` | `validation_error_code` | Misclassify UNKNOWN_EVENT_TYPE as INVALID_SCHEMA | **KILLED** | `tests/test_outputs.py::test_02_malformed_events_quarantined_to_dlq` | 1085ms |
| `M_ING_03` | `pipeline/ingest.py` | `schema_boundary` | Allow rank_pos == 0 (`rank_pos >= 1` -> `rank_pos >= 0`) | **KILLED** | `tests/test_outputs.py::test_02_malformed_events_quarantined_to_dlq` | 1020ms |
| `M_ING_04` | `pipeline/ingest.py` | `bool_type_guard` | Accept Python bool as int in _is_valid_int | **KILLED** | `tests/test_outputs.py::test_02_malformed_events_quarantined_to_dlq` | 1030ms |
| `M_ING_05` | `pipeline/ingest.py` | `dlq_idempotency` | Disable DLQ line_no deduplication across crash-resume | **KILLED** | `tests/test_outputs.py::test_11_crash_resume_exact_parity` | 9538ms |
| `M_JOIN_01` | `pipeline/session_join.py` | `deduplication_bypass` | Skip duplicate continue guard so replayed events mutate session_state | **KILLED** | `tests/test_outputs.py::test_03_idempotent_deduplication` | 1145ms |
| `M_JOIN_02` | `pipeline/session_join.py` | `out_of_order_join` | Disable matching buffered early clicks when late impression arrives | **KILLED** | `tests/test_outputs.py::test_05_out_of_order_watermark_session_join` | 6086ms |
| `M_JOIN_03` | `pipeline/session_join.py` | `click_capping` | Increment click_count unboundedly instead of capping at 1 per impression | **SURVIVED** | `-` | 10000ms |
| `M_JOIN_04` | `pipeline/session_join.py` | `session_timeout_boundary` | Ignore session_timeout_sec upper bound (`<= ?` -> `<= ? + 100000`) | **KILLED** | `tests/test_outputs.py::test_05_out_of_order_watermark_session_join` | 6121ms |
| `M_JOIN_05` | `pipeline/session_join.py` | `pending_click_buffering` | Drop unmatched early clicks instead of buffering within watermark | **KILLED** | `tests/test_outputs.py::test_05_out_of_order_watermark_session_join` | 6111ms |
| `M_FEAT_01` | `pipeline/features.py` | `position_bias_formula` | Remove log2 position-bias weighting (constant weight 1.0) | **KILLED** | `tests/test_outputs.py::test_06_position_weighted_ctr_accuracy` | 6192ms |
| `M_FEAT_02` | `pipeline/features.py` | `smoothing_prior` | Alter Bayesian CTR smoothing prior alpha (0.05 -> 0.50) | **KILLED** | `tests/test_outputs.py::test_06_position_weighted_ctr_accuracy` | 6250ms |
| `M_FEAT_03` | `pipeline/features.py` | `bm25_parameters` | Corrupt Okapi BM25 k1 parameter (1.5 -> 0.2) | **KILLED** | `tests/test_outputs.py::test_07_bm25_and_hybrid_topk_ranking` | 6344ms |
| `M_FEAT_04` | `pipeline/features.py` | `hybrid_blend_weight` | Corrupt hybrid ranking blend weight WEIGHT_BM25 (0.65 -> 0.20) | **KILLED** | `tests/test_outputs.py::test_07_bm25_and_hybrid_topk_ranking` | 6357ms |
| `M_FEAT_05` | `pipeline/features.py` | `ctr_click_weighting` | Omit clicked position weight accumulation in feature rollup | **KILLED** | `tests/test_outputs.py::test_06_position_weighted_ctr_accuracy` | 6224ms |
| `M_IDX_01` | `pipeline/index_builder.py` | `fault_rollback_safety` | Ignore fail_during_index flag instead of raising mid-build fault | **KILLED** | `tests/test_outputs.py::test_09_atomic_index_rollback_on_mid_build_fault` | 6742ms |
| `M_IDX_02` | `pipeline/index_builder.py` | `manifest_integrity` | Write corrupted manifest SHA-256 digest | **KILLED** | `tests/test_outputs.py::test_07_bm25_and_hybrid_topk_ranking` | 6347ms |
| `M_IDX_03` | `pipeline/index_builder.py` | `current_version_flag` | Do not clear prior is_current=1 rows when publishing a new version | **KILLED** | `tests/test_outputs.py::test_12_idempotent_rerun_no_double_counting` | 9807ms |
| `M_IDX_04` | `pipeline/index_builder.py` | `ranking_sort_order` | Reverse top-K final_score sorting (ascending instead of descending) | **KILLED** | `tests/test_outputs.py::test_07_bm25_and_hybrid_topk_ranking` | 6312ms |
| `M_IDX_05` | `pipeline/index_builder.py` | `atomic_pointer_swap` | Skip writing CURRENT pointer file on publish | **KILLED** | `tests/test_outputs.py::test_07_bm25_and_hybrid_topk_ranking` | 6318ms |
| `M_CKPT_01` | `pipeline/checkpoint.py` | `checkpoint_persistence` | No-op update_partition_checkpoints so pipeline_checkpoints stays empty | **KILLED** | `tests/test_outputs.py::test_10_wal_checkpoint_persistence` | 8392ms |
| `M_CKPT_02` | `pipeline/checkpoint.py` | `checkpoint_hash` | Truncate state_hash to invalid 8-char stub | **KILLED** | `tests/test_outputs.py::test_10_wal_checkpoint_persistence` | 8544ms |
| `M_RUN_01` | `pipeline/runner.py` | `crash_injection` | Disable fail_after_batch crash simulation hook | **KILLED** | `tests/test_outputs.py::test_11_crash_resume_exact_parity` | 9316ms |
| `M_RUN_02` | `pipeline/schema.py` | `wal_mode_check` | Disable SQLite WAL mode in schema.py (change WAL -> DELETE) | **KILLED** | `tests/test_outputs.py::test_10_wal_checkpoint_persistence` | 9389ms |

## Surviving Mutant Manual Review (1/24)
- **`M_JOIN_03` (`pipeline/session_join.py`, `click_capping`)**: **Equivalent Mutant** on the first occurrence of `SET click_count = 1`. That SQL statement executes strictly inside the `event_type == "impression"` branch immediately after inserting a brand-new `session_state` row initialized to `click_count = 0` when absorbing pre-buffered `pending_clicks`. Setting `click_count = click_count + 1` once on a fresh `0` row always produces `1`, which is semantically equivalent to `SET click_count = 1`. Meanwhile, duplicate clicks arriving *after* the impression execute in the `else` (`event_type == "click"`) branch, where `test_05_out_of_order_watermark_session_join` explicitly asserts both `clicks == 1` and `MAX(click_count) <= 1`.
- **Adjusted Non-Equivalent Mutation Kill Rate**: **`23 / 23 (100.00%)`** (Raw: **`23 / 24 = 95.83%`**).

