#!/usr/bin/env bash
# End-to-end check of the MCP gateway: keys, which tools each consumer sees and can call,
# a real call per server, the rate limit, and the Prometheus counts.
#   ./k8s/mcp/check.sh                 the checks
#   ./k8s/mcp/check.sh --loop 120      call a tool for 120 s, counting failures
set -euo pipefail
cd "$(dirname "$0")/../.."
# --context on every call: install.sh may be rewriting the kubeconfig.
. k8s/cluster.sh
kubectl() { command kubectl --context "$CONTEXT" "$@"; }
kubectl -n mcp wait --for=condition=Programmed gateway/mcp-gateway --timeout=60s >/dev/null

key() { kubectl -n mcp get secret "mcp-key-$1" -o jsonpath='{.data.key}' | base64 -d; }
# Kill the binary, not a function: a function runs in a subshell and can leave kubectl listening.
command kubectl --context "$CONTEXT" -n mcp port-forward svc/mcp-gateway 18090:8080 >/dev/null &
forward=$!
trap 'kill $forward' EXIT
sleep 2

CONTEXT_AGENT_KEY=$(key context-agent) RISK_AGENT_KEY=$(key risk-agent) MCP_CHECK_KEY=$(key mcp-check) \
  uv run --project mcp_servers python mcp_servers/tools/check_gateway.py http://127.0.0.1:18090/mcp "$@"
[ "$#" -gt 0 ] && exit 0

# Prometheus scrapes every 15 seconds.
sleep 30
prom=/api/v1/namespaces/observability/services/kps-prometheus:9090/proxy/api/v1/query
uv run --project mcp_servers python - "$prom" <<'PY'
import json, os, subprocess, sys, urllib.parse
bad = 0
for query in ("sum by (consumer) (agentgateway_mcp_requests_total)",
              "sum by (server, tool, outcome) (mcp_tool_calls_total)"):
    url = sys.argv[1] + "?query=" + urllib.parse.quote(query)
    out = json.loads(subprocess.run(["kubectl", "--context", os.environ["CONTEXT"], "get", "--raw", url], capture_output=True, text=True, check=True).stdout)
    series = out["data"]["result"]
    print(("ok  " if series else "FAIL") + f"  {query}: {len(series)} series")
    for item in series:
        print(f"        {item['metric']} {item['value'][1]}")
    bad += not series
sys.exit(1 if bad else 0)
PY
