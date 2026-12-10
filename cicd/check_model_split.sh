#!/usr/bin/env bash
# Compare the versions serving replayed payments with the configured split.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${GATEWAY_USER:?set GATEWAY_USER}" "${GATEWAY_PASSWORD:?set GATEWAY_PASSWORD}"
. cicd/gateway.sh

work=$(mktemp -d)
kubectl -n kserve-models get inferenceservice fraud-detection -o json > "$work/isvc.json"
head -30 api/tools/payments.jsonl | while IFS= read -r payment; do
  gateway_curl -s --max-time 30 -u "$GATEWAY_USER:$GATEWAY_PASSWORD" \
    -H 'Content-Type: application/json' -d "$payment" \
    "https://inference.$DOMAIN/v1/predict" || true
  echo
done > "$work/answers.jsonl"
uv run --no-project python api/tools/model_split.py "$work/isvc.json" "$work/answers.jsonl"
