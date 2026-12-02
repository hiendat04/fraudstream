#!/usr/bin/env bash
# Install the whole Kubernetes platform on GKE with the same installers as kind.
# Needs the VM up (Ansible done) and `vault login -method=userpass username=operator`.
# Vault calls go to the VM's Vault over an SSH tunnel: the one External Secrets reads. Safe to rerun.
#   ./k8s/gke/up.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
. k8s/gke/env.sh
. k8s/cluster.sh
: "${VM_IP:?the platform VM is not up: apply the platform-vm stack and run Ansible first}"

echo "==> Tunnel to the VM's Vault"
tunnel=$(mktemp -u)
ssh -f -N -M -S "$tunnel" -o ExitOnForwardFailure=yes -L "18200:$VM_IP:8200" "${vm[@]}"
trap 'ssh -S "$tunnel" -O exit "${vm[@]}" 2>/dev/null' EXIT
# The cert names localhost, so the tunnel end verifies like the local Vault.
export VAULT_ADDR=https://localhost:18200 VAULT_CACERT=$PWD/infra/vault/tls/ca.crt
# The VM's Vault only knows the tokens in its snapshot, so log in again here.
# The token stays in this shell; ~/.vault-token is untouched.
if ! vault token lookup >/dev/null 2>&1; then
  echo "    the VM's Vault doesn't know your token: log in to it"
  VAULT_TOKEN=$(vault login -token-only -method=userpass username=operator)
  export VAULT_TOKEN
fi

echo "==> Namespaces, and the VM's stores under the names pods use"
services=$(k8s/gke/vm_services.sh "$VM_IP")
for namespace in $(grep -v '^---$' <<<"$services" | jq -r .metadata.namespace | sort -u); do
  kubectl create namespace "$namespace" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
done
kubectl apply -f - <<<"$services" >/dev/null

./k8s/bootstrap.sh
./k8s/observability/install.sh
./k8s/llm/install.sh

echo "==> the VM's UIs behind the gateway"
kubectl apply -f k8s/apis/secrets.yaml >/dev/null
render k8s/gke/vm-ingress.yaml | kubectl apply -f - >/dev/null

# The MCP install makes these too, but Jenkins has no Vault token and the agent platform waits for them.
for consumer in context-agent risk-agent mcp-check; do ./infra/vault/new-key.sh "mcp/$consumer"; done
# Jenkins' first DEPLOY_ALL build deploys the APIs, MCP servers and agents, in that order.
./k8s/agents/install.sh platform
echo "up: the platform on $CONTEXT, the gateway on https://*.$FRAUDSTREAM_DOMAIN; next, a DEPLOY_ALL build"
