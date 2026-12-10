#!/usr/bin/env bash
# Wait for the deployed API version to serve through the gateway.
set -euo pipefail
cd "$(dirname "$0")/.."
. cicd/gateway.sh

host=$1
expected=$2

answer=""
# NGINX may still route to the old pod after the new one is Ready.
for _ in $(seq 30); do
  answer=$(gateway_curl -s -o /dev/null --max-time 5 -w '%{http_code} %header{x-app-version}' \
    -u "$GATEWAY_USER:$GATEWAY_PASSWORD" "https://$host/livez" || true)
  if [ "$answer" = "200 $expected" ]; then
    echo "$host is serving $expected"
    exit 0
  fi
  sleep 2
done

echo "$host answered '$answer', wanted '200 $expected'" >&2
exit 1
