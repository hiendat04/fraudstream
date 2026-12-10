#!/usr/bin/env bash
# Install Agent Substrate and repair Valkey membership after restarts.
set -euo pipefail
cd "$(dirname "$0")/../.."
source k8s/versions.sh
. k8s/cluster.sh
kubectl() { command kubectl --context "$CONTEXT" "$@"; }

kubectl create namespace ate-system --dry-run=client -o yaml | kubectl apply -f - >/dev/null

echo "==> RustFS keys, made once in Vault"
./infra/vault/new-key.sh agents/substrate-rustfs access_key secret_key
kubectl apply -f k8s/agents/substrate-secrets.yaml >/dev/null
kubectl -n ate-system wait externalsecret substrate-rustfs --for=condition=Ready --timeout=2m >/dev/null
rustfs() { kubectl -n ate-system get secret substrate-rustfs -o jsonpath="{.data.$1}" | base64 -d; }
issuer=$(kubectl get --raw /.well-known/openid-configuration | jq -r .issuer)

echo "==> Agent Substrate ${SUBSTRATE_VERSION}"
helm --kube-context "$CONTEXT" upgrade --install substrate-crds oci://ghcr.io/kagent-dev/substrate/helm/substrate-crds \
  --version "$SUBSTRATE_VERSION" -n ate-system --wait >/dev/null
helm --kube-context "$CONTEXT" upgrade --install substrate oci://ghcr.io/kagent-dev/substrate/helm/substrate \
  --version "$SUBSTRATE_VERSION" -n ate-system --force-conflicts --set auth.jwt.issuer="$issuer" \
  --set rustfs.accessKey="$(rustfs accessKey)" --set rustfs.secretKey="$(rustfs secretKey)" >/dev/null

echo "==> Valkey"
kubectl -n ate-system patch statefulset valkey-cluster --type json -p '[
  {"op": "replace", "path": "/spec/template/spec/containers/0/command",
   "value": ["valkey-server", "/etc/valkey/valkey.conf", "--cluster-announce-ip", "$(POD_IP)"]},
  {"op": "add", "path": "/spec/template/spec/containers/0/env",
   "value": [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}]}]' >/dev/null
kubectl -n ate-system rollout status statefulset/valkey-cluster --timeout=5m
kubectl -n ate-system wait job/valkey-cluster-init --for=condition=Complete --timeout=5m >/dev/null
for ip in $(kubectl -n ate-system get pods -l app=valkey-cluster -o jsonpath='{.items[*].status.podIP}'); do
  kubectl -n ate-system exec valkey-cluster-0 -c valkey -- valkey-cli cluster meet "$ip" 6379 >/dev/null
done

echo "==> the API server and the controller, on Valkey's current IPs"
kubectl -n ate-system rollout restart deploy/ate-api-server-deployment deploy/ate-controller >/dev/null
kubectl -n ate-system rollout status deploy/ate-api-server-deployment --timeout=5m
kubectl -n ate-system wait deploy --all --for=condition=Available --timeout=5m

echo "==> the sandbox workers, registered on their current IPs"
if kubectl -n kagent get deploy kagent-default-deployment >/dev/null 2>&1; then
  kubectl -n kagent rollout restart deploy/kagent-default-deployment >/dev/null
  kubectl -n kagent rollout status deploy/kagent-default-deployment --timeout=5m
fi
