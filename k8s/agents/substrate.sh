#!/usr/bin/env bash
# Install Agent Substrate, which runs sandboxed agents as gVisor actors on pre-warmed workers:
# CRDs, then the control plane, router, node agent, Valkey and RustFS in ate-system.
# RustFS keeps the actors' snapshots and gets a key pair made once, instead of the chart's default login.
# Valkey on chart 0.0.9 remembers pod IPs, so after a Docker restart the cluster is pointed at the new ones.
# Safe to rerun; rerun after a Docker restart.
#   ./k8s/agents/substrate.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
source k8s/versions.sh
# --context on every call: another script may be rewriting the kubeconfig.
. k8s/cluster.sh
kubectl() { command kubectl --context "$CONTEXT" "$@"; }

kubectl create namespace ate-system --dry-run=client -o yaml | kubectl apply -f - >/dev/null

echo "==> RustFS keys, made once in Vault"
./infra/vault/new-key.sh agents/substrate-rustfs access_key secret_key
kubectl apply -f k8s/agents/substrate-secrets.yaml >/dev/null
kubectl -n ate-system wait externalsecret substrate-rustfs --for=condition=Ready --timeout=2m >/dev/null
rustfs() { kubectl -n ate-system get secret substrate-rustfs -o jsonpath="{.data.$1}" | base64 -d; }
issuer=$(kubectl get --raw /.well-known/openid-configuration | jq -r .issuer)

# No --wait: the API server can't be ready until Valkey is fixed below.
echo "==> Agent Substrate ${SUBSTRATE_VERSION}"
helm --kube-context "$CONTEXT" upgrade --install substrate-crds oci://ghcr.io/kagent-dev/substrate/helm/substrate-crds \
  --version "$SUBSTRATE_VERSION" -n ate-system --wait >/dev/null
helm --kube-context "$CONTEXT" upgrade --install substrate oci://ghcr.io/kagent-dev/substrate/helm/substrate \
  --version "$SUBSTRATE_VERSION" -n ate-system --force-conflicts --set auth.jwt.issuer="$issuer" \
  --set rustfs.accessKey="$(rustfs accessKey)" --set rustfs.secretKey="$(rustfs secretKey)" >/dev/null

echo "==> Valkey"
# shellcheck disable=SC2016
kubectl -n ate-system patch statefulset valkey-cluster --type json -p '[
  {"op": "replace", "path": "/spec/template/spec/containers/0/command",
   "value": ["valkey-server", "/etc/valkey/valkey.conf", "--cluster-announce-ip", "$(POD_IP)"]},
  {"op": "add", "path": "/spec/template/spec/containers/0/env",
   "value": [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}]}]' >/dev/null
kubectl -n ate-system rollout status statefulset/valkey-cluster --timeout=5m
# Only after the chart's job made the cluster: meeting nodes earlier breaks it.
kubectl -n ate-system wait job/valkey-cluster-init --for=condition=Complete --timeout=5m >/dev/null
for ip in $(kubectl -n ate-system get pods -l app=valkey-cluster -o jsonpath='{.items[*].status.podIP}'); do
  kubectl -n ate-system exec valkey-cluster-0 -c valkey -- valkey-cli cluster meet "$ip" 6379 >/dev/null
done

echo "==> the API server and the controller, on Valkey's current IPs"
kubectl -n ate-system rollout restart deploy/ate-api-server-deployment deploy/ate-controller >/dev/null
# Ready only once it reaches Valkey, so this is the check that the cluster is back.
kubectl -n ate-system rollout status deploy/ate-api-server-deployment --timeout=5m
kubectl -n ate-system wait deploy --all --for=condition=Available --timeout=5m

echo "==> the sandbox workers, registered on their current IPs"
# A Docker restart keeps pod names but changes IPs. The workers then never register again,
# and every session is routed to an old address.
if kubectl -n kagent get deploy kagent-default-deployment >/dev/null 2>&1; then
  kubectl -n kagent rollout restart deploy/kagent-default-deployment >/dev/null
  kubectl -n kagent rollout status deploy/kagent-default-deployment --timeout=5m
fi
