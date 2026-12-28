# RankStream-ETL (#17407) — Milestone Decomposition & Dependency Graph

## Dependency DAG
```mermaid
flowchart LR
    M1["M1: Baseline Fault Reproduction & Stream Determinism"]
    M2["M2: Streaming Validation, DLQ & Deduplication"]
    M3["M3: Bounded Watermark Join & CTR/BM25 Features"]
    M4["M4: Atomic Index Publish & WAL Crash-Resume Parity"]

    M1 --> M2
    M2 --> M3
    M2 --> M4
    M3 --> M4
```

## Milestone Summary & Checkpoints
| Milestone | Depends On | Core Modules | Verification Command |
|---|---|---|---|
| **M1** | — | `pipeline/seed_events.py`, `pipeline/schema.py` | `pytest -v milestones/checkpoints/check_m1.py` |
| **M2** | `M1` | `pipeline/schema.py`, `pipeline/ingest.py` | `pytest -v milestones/checkpoints/check_m2.py` |
| **M3** | `M2` | `pipeline/session_join.py`, `pipeline/features.py` | `pytest -v milestones/checkpoints/check_m3.py` |
| **M4** | `M2`, `M3` | `pipeline/index_builder.py`, `pipeline/checkpoint.py`, `pipeline/runner.py` | `pytest -v milestones/checkpoints/check_m4.py` |

## Cross-Module Interdependence Rationale
- Completing **M2** without **M3** prevents crashes on malformed events, yet fails the `<= 32 MB` heap cap, drops out-of-order clicks, and produces skewed unweighted CTR.
- Completing **M3** without **M2**'s `(event_id, partition_id, offset_seq)` primary key fails deduplication and causes feature inflation on replays.
- Completing **M4**'s atomic index publish without **M2/M3**'s transactional WAL batch state causes `fail_after_batch=5` restarts to double-count impressions and diverge from uninterrupted single-pass rankings.
