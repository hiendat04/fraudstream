#!/usr/bin/env bash
# Apply the risk agent's current prompt to the small-model variant.
set -euo pipefail
cd "$(dirname "$0")/../.."
. k8s/cluster.sh

command kubectl --context "$CONTEXT" create --dry-run=client -o json -f k8s/agents/risk-agent.yaml |
  jq 'select(.kind == "SandboxAgent") | .metadata.name = "risk-agent-b" | .spec.declarative.modelConfig = "small-model-config"' |
  ./k8s/agents/apply.sh risk-agent
