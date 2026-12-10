#!/usr/bin/env bash
# Check UI access through the gateway with and without credentials.
set -euo pipefail
cd "$(dirname "$0")/.."
. cicd/gateway.sh

host=$1
path=${2:-/}
status() { gateway_curl -s -o /dev/null -w '%{http_code}' "$@" "https://$host$path"; }

without=$(status)
with=$(status -u "$GATEWAY_USER:$GATEWAY_PASSWORD")
if [ "$without" = 401 ] && [ "$with" = 200 ]; then
  echo "$host is behind the gateway"
else
  echo "$host: no password gave $without (want 401), the password gave $with (want 200)" >&2
  exit 1
fi
