#!/usr/bin/env bash
# Reproduce every number in SUBMISSION.md from scratch. Stdlib Python only.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p results

echo "==> Benchmark: proposed design (zero-loss buffer) vs current system, 10x spike"
{
  echo "# captured $(date -u +%Y-%m-%dT%H:%M:%SZ) on $(uname -sr), python $(python3 --version 2>&1)"
  echo "### RUN A: WITH spill (proposed) ###"
  python3 pipeline.py --events 60000 --rate 4000 --spike-mult 10
  echo
  echo "### RUN B: WITHOUT spill (current system) ###"
  python3 pipeline.py --events 60000 --rate 4000 --spike-mult 10 --no-spill
} | tee results/benchmark.txt

python3 pipeline.py --events 60000 --rate 4000 --spike-mult 10 --json > results/run_spill.json
python3 pipeline.py --events 60000 --rate 4000 --spike-mult 10 --no-spill --json > results/run_nospill.json

echo
echo "==> Cost model"
python3 cost_model.py | tee results/cost_breakdown.txt

echo
echo "All artifacts refreshed in results/."
