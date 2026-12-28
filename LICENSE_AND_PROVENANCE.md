# License, Provenance & AI Training Authorization — RankStream-ETL (#17407)

## 1. Original Authorship & Provenance Statement
- **Task Package**: `RankStream-ETL` — Harbor Ultra Long Horizon Benchmark for Search & Recommendation Data Pipeline Refactoring (Difficulty: Hard; ClawHunt Order `#17407`).
- **Authorship**: 100% of the source code (`environment/pipeline/`, `solution/reference_pipeline/`), Harbor configuration (`task.toml`, `instruction.md`, `environment/Dockerfile`), black-box verifier (`tests/test_outputs.py`, `tests/test.sh`), milestone checkpoints (`milestones/`), mutation testing harness (`scripts/`), and synthetic event generator (`pipeline/seed_events.py`) were authored completely from scratch specifically for this benchmark task.
- **No "Delete-OSS-Implementation" Shortcut**: No existing open-source pipeline or third-party repository was stripped or repurposed to fabricate this problem. All 4 coupled engineering bottlenecks (streaming validation/DLQ/dedupe, SQLite-backed bounded-memory watermark session join, position-weighted CTR & Okapi BM25 + two-phase atomic serving index publish, and WAL transactional batch checkpoints) were designed from first principles to model authentic Search & Recommendation data engineering interdependence.
- **Synthetic Data Only / Zero PII**: All catalog items, queries, session IDs, impression/click timestamps, and malformed records are deterministically synthesized by `pipeline/seed_events.py` (`seed=202608394`). Zero real user search logs, zero production data, zero personal identifiable information (PII), and zero live credentials/API keys exist anywhere in this package (independently verified in `reports/pii_secret_scan.log`: `0 findings`).

## 2. Explicit License & AI Model Training / Evaluation / Modification Grant
Copyright (c) 2026 `agy-pro-studio` (on behalf of the ClawHunt order delivery for `#17407`).

Permission is hereby granted, free of charge, under the **MIT License** AND an **irrevocable, perpetual, worldwide, royalty-free, sublicensable license**, to the customer and authorized recipients to:
1. Use, execute, copy, modify, adapt, translate, rewrite, and create derivative works of all files, specifications, code, tests, trajectories, and audit artifacts in this repository;
2. Use the entire deliverable (and any derivatives thereof) for **AI model pre-training, post-training, supervised fine-tuning (SFT), reinforcement learning (RL), agent trajectory collection, internal/external benchmarking, and automated evaluation**;
3. Redistribute or package the work in private or public benchmark corpora without restriction, subject only to standard copyright notice retention where practical.

THE SOFTWARE AND BENCHMARK ARTIFACTS ARE PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED.

## 3. Third-Party Open-Source Dependency SPDX Inventory
No proprietary, commercial, or GPL/AGPL dependencies are used. Every runtime/test dependency uses a permissive open-source license:

| Package / Base Image | Pinned Version | SPDX License | Source | Purpose |
|---|---|---|---|---|
| `python:3.11-slim` (Debian/Python) | `3.11` | `PSF-2.0` / Debian DFSG | Docker Hub / python.org | Offline container base runtime |
| Python Standard Library (`sqlite3`, `tracemalloc`, `hashlib`, `ast`, `json`, `math`, `re`) | Built-in (`3.10+`/`3.11`) | `PSF-2.0` | python.org | WAL state DB, heap tracing, hashing, AST mutation runner |
| `pydantic` | `2.9.2` | `MIT` | PyPI (`pydantic/pydantic`) | Optional schema tooling in container environment |
| `pytest` | `8.3.4` (compatible `8.x`/`9.x`) | `MIT` | PyPI (`pytest-dev/pytest`) | Black-box verifier & milestone checkpoints |
| `mutmut` (optional Linux Harbor profile in `setup.cfg`) | `2.5.1` | `BSD-3-Clause` | PyPI (`boxed/mutmut`) | Optional Linux mutation testing profile alongside built-in cross-platform AST runner |
