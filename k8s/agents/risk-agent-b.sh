#!/usr/bin/env bash
# Apply risk-agent-b: risk-agent.yaml on small-model-config, so only the model differs.
# It copies the risk agent's prompt version, so rerun it after that prompt is deployed.
#   ./k8s/agents/risk-agent-b.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
. k8s/cluster.sh

command kubectl --context "$CONTEXT" create --dry-run=client -o json -f k8s/agents/risk-agent.yaml |
  jq 'select(.kind == "SandboxAgent") | .metadata.name = "risk-agent-b" | .spec.declarative.modelConfig = "small-model-config"' |
  ./k8s/agents/apply.sh risk-agent
