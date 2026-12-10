#!/usr/bin/env bash
# Copy Airflow and stream-push code into the deployment directory.
set -euo pipefail

target=$1
cd "$(dirname "$0")/.."

[ ! -d "$target/.git" ] || { echo "$target is a git checkout, not a deploy folder" >&2; exit 1; }

for dir in airflow/dags airflow/include airflow/config airflow/scripts src configs feature_store/src feature_store/feature_repo \
  monitoring/src api/src api/reference ml/src rag/src rag/feature_repo rag/checks datahub/src datahub/contracts infra/postgres/init; do
  mkdir -p "$target/$dir"
  rsync -a --delete --exclude __pycache__ "$dir/" "$target/$dir/"
done
[ ! -f local-ca.crt ] || cp local-ca.crt "$target/local-ca.crt"
