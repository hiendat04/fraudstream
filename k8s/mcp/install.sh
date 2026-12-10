#!/usr/bin/env bash
# Build and roll out the MCP servers, gateway, and access policy.
set -euo pipefail
cd "$(dirname "$0")/../.."
. k8s/cluster.sh
kubectl config use-context "$CONTEXT" >/dev/null
TAG=${TAG:-$(git rev-parse --short=7 HEAD)}

echo "==> image fraudstream-mcp:$TAG"
docker build -f k8s/Dockerfile.mcp -t "fraudstream-mcp:$TAG" .
./cicd/ship_image.sh "fraudstream-mcp:$TAG"

echo "==> MCP servers"
kubectl create namespace mcp --dry-run=client -o yaml | kubectl apply -f - >/dev/null
for server in fraud-context fraud-risk; do
  helm upgrade --install "$server" k8s/charts/fraudstream-api -n mcp -f "k8s/mcp/$server.yaml" \
    --set image.repository="$(image fraudstream-mcp)" --set-string image.tag="$TAG" --rollback-on-failure --timeout 3m
done

echo "==> API keys"
if [ -n "${VAULT_TOKEN:-}" ] || [ -f ~/.vault-token ]; then
  for consumer in context-agent risk-agent mcp-check; do ./infra/vault/new-key.sh "mcp/$consumer"; done
fi
kubectl apply -f k8s/mcp/secrets.yaml >/dev/null
kubectl -n mcp wait externalsecret --all --for=condition=Ready --timeout=2m

echo "==> the MCP gateway and its policy"
kubectl apply -f k8s/mcp/gateway.yaml >/dev/null
kubectl -n mcp wait --for=condition=Programmed gateway/mcp-gateway --timeout=3m
kubectl apply -f k8s/mcp/policy.yaml -f k8s/observability/servicemonitors.yaml >/dev/null

echo "MCP gateway: http://mcp-gateway.mcp.svc.cluster.local:8080/mcp"
