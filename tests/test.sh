#!/usr/bin/env bash
set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export RANKSTREAM_APP_DIR="${RANKSTREAM_APP_DIR:-/app}"
LOG_DIR="${HARBOR_VERIFIER_LOG_DIR:-/logs/verifier}"
mkdir -p "${LOG_DIR}"

set +e
pytest -v "${SCRIPT_DIR}/test_outputs.py"
EXIT_CODE=$?
set -e

if [ "${EXIT_CODE}" -eq 0 ]; then
    echo "1" > "${LOG_DIR}/reward.txt"
    echo '{"reward": 1.0, "passed": true}' > "${LOG_DIR}/reward.json"
else
    echo "0" > "${LOG_DIR}/reward.txt"
    echo '{"reward": 0.0, "passed": false}' > "${LOG_DIR}/reward.json"
fi

exit "${EXIT_CODE}"
