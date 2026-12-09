#!/usr/bin/env bash
# One-command verification for the tiered-memory demotion controller.
set -euo pipefail

cd "$(dirname "$0")"

echo "== [1/3] Syntax / bytecode compilation =="
python3 -m compileall -q tiered_memory_demotion_controller tests run_validator.py
echo "compileall OK"

echo "== [2/3] Unit and invariant test suite (stdlib unittest) =="
python3 -m unittest discover -s tests -v

echo "== [3/3] End-to-end acceptance validator =="
mkdir -p artifacts
python3 run_validator.py --output artifacts/validation-report.json

echo ""
echo "All checks passed."
