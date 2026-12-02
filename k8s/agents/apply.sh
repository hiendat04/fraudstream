#!/usr/bin/env bash
# Apply an agent's YAML from stdin. A SandboxAgent also gets PROMPT_VERSION from its ConfigMap,
# so a new prompt makes a new template with a fresh golden snapshot.
#   ./k8s/agents/apply.sh context-agent < k8s/agents/context-agent.yaml
set -euo pipefail

. "$(dirname "$0")/../cluster.sh"
kubectl() { command kubectl --context "$CONTEXT" "$@"; }

prompt=$(kubectl -n kagent get configmap "$1-prompt" -o jsonpath='{.metadata.annotations.fraudstream\.dev/prompt}')
kubectl create --dry-run=client -o json -f - |
  jq -s --arg version "${prompt##*/}" '{apiVersion: "v1", kind: "List", items: map(
    if .kind == "SandboxAgent" then .spec.declarative.deployment.env =
      [(.spec.declarative.deployment.env // [])[] | select(.name != "PROMPT_VERSION")] + [{name: "PROMPT_VERSION", value: $version}]
    else . end)}' |
  kubectl apply -f - >/dev/null
