#!/usr/bin/env bash
# Install the agent platform: the A2A gateway, Agent Substrate (gVisor workers), kagent and its agents,
# NetworkPolicies, agentregistry, and both UIs behind NGINX with the gateway login.
# Each agent gets its prompt from MLflow and its own gateway keys. The pool is a fixed three workers:
# KEDA can't scale a WorkerPool.
# Safe to rerun. Needs Vault unsealed, External Secrets (k8s/secrets/install.sh) and the LLM and MCP installs.
#   ./k8s/agents/install.sh            the platform and the agents
#   ./k8s/agents/install.sh platform   the platform only: Jenkins deploys the agents
set -euo pipefail
cd "$(dirname "$0")/../.."
source k8s/versions.sh
# --context on every call: another script may be rewriting the kubeconfig.
. k8s/cluster.sh
kubectl() { command kubectl --context "$CONTEXT" "$@"; }

kubectl create namespace kagent --dry-run=client -o yaml | kubectl apply -f - >/dev/null

kubectl create namespace agentregistry --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# A key is made once per caller in Vault. External Secrets syncs the keys, the gateway's key-hash list and the UIs' login.
echo "==> the A2A keys, and every key and login the agents use"
for consumer in coordinator-agent a2a-check; do ./infra/vault/new-key.sh "a2a/$consumer"; done
kubectl apply -f k8s/agents/secrets.yaml >/dev/null
kubectl -n kagent wait externalsecret --all --for=condition=Ready --timeout=2m
kubectl -n agentregistry wait externalsecret --all --for=condition=Ready --timeout=2m

# Before kagent, whose proxy setting sends the agents' calls to it.
echo "==> the A2A gateway and its policy"
kubectl apply -f k8s/agents/a2a-gateway.yaml >/dev/null
kubectl -n kagent wait --for=condition=Programmed gateway/a2a-gateway --timeout=3m
kubectl apply -f k8s/agents/a2a-policy.yaml -f k8s/agents/network.yaml >/dev/null

# Before kagent, whose controller connects to it.
./k8s/agents/substrate.sh

echo "==> kagent ${KAGENT_VERSION}"
helm --kube-context "$CONTEXT" upgrade --install kagent-crds oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds \
  --version "$KAGENT_VERSION" -n kagent >/dev/null
helm --kube-context "$CONTEXT" upgrade --install kagent oci://ghcr.io/kagent-dev/kagent/helm/kagent \
  --version "$KAGENT_VERSION" -n kagent -f k8s/agents/kagent-values.yaml \
  $(on_gke --values k8s/gke/requests/kagent-values.yaml) --wait --timeout 10m >/dev/null

echo "==> agent telemetry and the Agents dashboard"
kubectl apply -f k8s/observability/servicemonitors.yaml -f k8s/observability/dashboards/agents.yaml >/dev/null

echo "==> agentregistry ${AGENTREGISTRY_VERSION}"
helm --kube-context "$CONTEXT" upgrade --install agentregistry oci://ghcr.io/agentregistry-dev/agentregistry/charts/agentregistry \
  --version "$AGENTREGISTRY_VERSION" -n agentregistry -f k8s/agents/agentregistry-values.yaml \
  $(on_gke --values k8s/gke/requests/agentregistry-values.yaml) --wait --timeout 5m >/dev/null

echo "==> the UIs behind NGINX"
render k8s/agents/ingress.yaml | kubectl apply -f - >/dev/null

echo "kagent UI:   https://kagent.$DOMAIN (gateway password)"
echo "registry UI: https://agentregistry.$DOMAIN (gateway password)"
# Agents call the MCP servers, which call the APIs. On GKE, Jenkins deploys all three in that order.
if [ "${1:-}" = platform ]; then exit 0; fi

agents=(context-agent risk-agent)

# By hand the prompt is promoted on registration; cicd/deploy_agent.sh only promotes it after the evals pass.
echo "==> the agents' prompts"
prompts() { (cd agents && PYTHONPATH=src MLFLOW_TRACKING_URI=${MLFLOW_TRACKING_URI:-http://localhost:18085} uv run python -m fraudstream_agents.prompts "$@"); }
for agent in "${agents[@]}" coordinator-agent; do
  prompts register "$agent" --promote
  prompts render "$agent" | kubectl apply -f - >/dev/null
done

echo "==> the agents"
for agent in "${agents[@]}"; do ./k8s/agents/apply.sh "$agent" < "k8s/agents/$agent.yaml"; done
# The first golden snapshot of each takes about a minute.
for agent in "${agents[@]}"; do kubectl -n kagent wait "sandboxagent/$agent" --for=condition=Ready --timeout=10m; done
# risk-agent-b: the B side of the risk agent's A/B test. The split rests at 100/0.
kubectl apply -f k8s/agents/small-model-config.yaml >/dev/null
./k8s/agents/risk-agent-b.sh
kubectl -n kagent wait sandboxagent/risk-agent-b --for=condition=Ready --timeout=10m
# After the specialists are Ready: kagent rejects a tool pointing at a missing agent.

kubectl -n kagent delete scaledobject/coordinator-agent agent/coordinator-agent --ignore-not-found --wait >/dev/null
./k8s/agents/apply.sh coordinator-agent < k8s/agents/coordinator-agent.yaml
kubectl -n kagent wait sandboxagent/coordinator-agent --for=condition=Ready --timeout=10m

./k8s/agents/publish.sh
