#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "=== RankStream-ETL (#17407) End-to-End Offline Verification ==="
python3 "${REPO_ROOT}/scripts/verify_all.py"
python3 "${REPO_ROOT}/scripts/run_mutation_tests.py"
echo "=== ALL CHECKS PASSED ==="
