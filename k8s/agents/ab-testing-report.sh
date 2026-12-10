#!/usr/bin/env bash
# Evaluate the LLM or agent split for a Prometheus window.
set -euo pipefail
cd "$(dirname "$0")/../.."
. k8s/cluster.sh

command kubectl --context "$CONTEXT" -n observability port-forward svc/kps-prometheus 19090:9090 >/dev/null &
forward=$!
trap 'kill $forward 2>/dev/null; wait $forward 2>/dev/null || true' EXIT
sleep 2

PYTHONPATH=agents/src env -u VIRTUAL_ENV uv run --project agents python agents/tools/ab_testing_report.py "$1" \
  --prometheus http://127.0.0.1:19090 --window "${2:-30m}"
