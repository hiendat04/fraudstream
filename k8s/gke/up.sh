#!/usr/bin/env bash
# Install the Kubernetes platform on GKE after Ansible provisions the VM.
set -euo pipefail
cd "$(dirname "$0")/../.."
. k8s/gke/env.sh
. k8s/cluster.sh
: "${VM_IP:?the platform VM is not up: apply the platform-vm stack and run Ansible first}"

echo "==> Tunnel to the VM's Vault"
tunnel=$(mktemp -u)
ssh -f -N -M -S "$tunnel" -o ExitOnForwardFailure=yes -L "18200:$VM_IP:8200" "${vm[@]}"
trap 'ssh -S "$tunnel" -O exit "${vm[@]}" 2>/dev/null' EXIT
export VAULT_ADDR=https://localhost:18200 VAULT_CACERT=$PWD/infra/vault/tls/ca.crt
if ! vault token lookup >/dev/null 2>&1; then
  VAULT_TOKEN=$(VAULT_TOKEN=$(jq -r .root_token ~/.fraudstream/vault-init.json) vault token create -policy=operator -ttl=4h -field=token)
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

# Seed the MCP keys because Jenkins has no Vault token.
for consumer in context-agent risk-agent mcp-check; do ./infra/vault/new-key.sh "mcp/$consumer"; done
./k8s/agents/install.sh platform
echo "up: the platform on $CONTEXT, the gateway on https://*.$FRAUDSTREAM_DOMAIN; next, a DEPLOY_ALL build"
