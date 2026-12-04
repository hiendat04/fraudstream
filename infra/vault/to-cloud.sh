#!/usr/bin/env bash
# Bring the VM's Vault up to date with the local one, over an SSH tunnel: every policy, and every
# secret added locally since the VM's Vault was restored. A secret the VM already has is never
# overwritten, so keys made on the VM stay.
#   ./infra/vault/to-cloud.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
. k8s/gke/env.sh
: "${VM_IP:?the platform VM is not up}"
VAULT_TOKEN=$(jq -r .root_token ~/.fraudstream/vault-init.json)
export VAULT_TOKEN VAULT_CACERT=$PWD/infra/vault/tls/ca.crt
local_vault() { VAULT_ADDR=https://localhost:8200 vault "$@"; }
cloud_vault() { VAULT_ADDR=https://localhost:18200 vault "$@"; }

tunnel=$(mktemp -u)
ssh -f -N -M -S "$tunnel" -o ExitOnForwardFailure=yes -L "18200:$VM_IP:8200" "${vm[@]}"
trap 'ssh -S "$tunnel" -O exit "${vm[@]}" 2>/dev/null' EXIT

VAULT_ADDR=https://localhost:18200 ./infra/vault/configure.sh policies

paths() {
  local key
  for key in $(local_vault kv list -format=json "secret/$1" | jq -r '.[]'); do
    case $key in */) paths "$1$key" ;; *) echo "$1$key" ;; esac
  done
}

echo "==> secrets the VM's Vault doesn't have"
copied=0
for path in $(paths ""); do
  cloud_vault kv metadata get -mount=secret "$path" >/dev/null 2>&1 && continue
  local_vault kv get -mount=secret -format=json "$path" | jq .data.data | cloud_vault kv put -mount=secret "$path" - >/dev/null
  echo "  copied $path"
  copied=$((copied + 1))
done
echo "  $copied copied"
