#!/usr/bin/env bash
# Install External Secrets and configure Vault auth for the cluster.
set -euo pipefail
cd "$(dirname "$0")/../.."
source k8s/versions.sh
. k8s/cluster.sh
kubectl() { command kubectl --context "$CONTEXT" "$@"; }

echo "==> External Secrets ${ESO_VERSION}"
helm --kube-context "$CONTEXT" upgrade --install external-secrets external-secrets \
  --repo https://charts.external-secrets.io --version "$ESO_VERSION" \
  -n external-secrets --create-namespace -f k8s/secrets/values.yaml --wait --timeout 5m >/dev/null

echo "==> Vault's CA and the token reviewer"
kubectl -n external-secrets create configmap vault-ca --from-file=ca.crt=infra/vault/tls/ca.crt \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl apply -f k8s/secrets/token-reviewer.yaml >/dev/null

./infra/vault/configure.sh kubernetes
