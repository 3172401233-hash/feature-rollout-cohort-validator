#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

PYTHON_BIN="${PYTHON:-python3}"

echo "== compileall =="
"$PYTHON_BIN" -m compileall -q feature_rollout_cohort_validator tests

echo "== unittest =="
"$PYTHON_BIN" -m unittest discover -s tests -p 'test_*.py' -v

echo "== demo smoke =="
"$PYTHON_BIN" -m feature_rollout_cohort_validator demo --json \
  --output artifacts/feature-rollout-cohort-demo.json >/tmp/feature-rollout-demo-stdout.json
"$PYTHON_BIN" -c 'import json; d=json.load(open("/tmp/feature-rollout-demo-stdout.json")); assert d["ok"] is True; print("DEMO_JSON_OK")'

echo "== strict quick acceptance =="
"$PYTHON_BIN" -m feature_rollout_cohort_validator acceptance --quick --strict \
  --output artifacts/feature-rollout-cohort-acceptance-quick.json

echo "== standard validation report =="
"$PYTHON_BIN" validate.py --quick --output artifacts/validation-report-quick.json
"$PYTHON_BIN" -c 'import json; d=json.load(open("artifacts/validation-report-quick.json")); assert d["success"] is True and all(c["passed"] for c in d["checks"]); print("VALIDATION_REPORT_OK")'

echo "All checks passed."
