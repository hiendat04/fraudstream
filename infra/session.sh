#!/usr/bin/env bash
# Manage the GCP session while keeping the registry, state bucket, and budget.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
: "${VAULT_ADDR:=https://localhost:8200}" "${VAULT_CACERT:=$PWD/infra/vault/tls/ca.crt}"
export VAULT_ADDR VAULT_CACERT
tf=infra/terraform/tf.sh

preflight() {
  # Load Vault credentials for Ansible and deployment.
  vault token lookup >/dev/null 2>&1 \
    || { echo "vault is sealed or you are not logged in: ./infra/vault/unseal.sh, then vault login -method=userpass username=operator" >&2; exit 1; }
  command -v gke-gcloud-auth-plugin >/dev/null \
    || { echo "gke-gcloud-auth-plugin is not on PATH" >&2; exit 1; }
  for name in postgres redis minio; do
    docker exec "fraudstream-$name" true >/dev/null 2>&1 \
      || { echo "fraudstream-$name is not running: the VM is seeded from the local stack" >&2; exit 1; }
  done
}

up() {
  preflight
  for stack in network registry gke platform-vm; do "$tf" "$stack" apply -auto-approve -input=false; done
  (cd infra/ansible && ansible-galaxy collection install -r requirements.yml >/dev/null && no_proxy='*' ansible-playbook site.yml)
  ./infra/vault/to-cloud.sh
  ./k8s/gke/up.sh
  # Refresh Jenkins credentials after recreating the cluster.
  FRAUDSTREAM_CLUSTER=gke ./cicd/jenkins/kubeconfig.sh
  kubectl config use-context kind-fraudstream >/dev/null 2>&1 || true
  gateway_ip=$("$tf" network output -raw gateway_ip)
  echo "up: https://inference.$gateway_ip.sslip.io and https://drift-detection.$gateway_ip.sslip.io"
  echo "point the GitHub webhook at https://jenkins.$gateway_ip.sslip.io/github-webhook/"
}

release_gateway() {
  . k8s/gke/env.sh
  helm --kube-context "$CONTEXT" uninstall nginx-ingress -n nginx-ingress --wait 2>/dev/null || true
  for _ in $(seq 60); do
    [ -z "$(gcloud compute forwarding-rules list --project "$GCP_PROJECT" \
      --filter="IPAddress=$GATEWAY_IP" --format='value(name)')" ] && break
    sleep 5
  done
}

pause() {
  release_gateway
  # Remove pods before resizing to bypass single-replica disruption budgets.
  kubectl drain --selector cloud.google.com/gke-nodepool=default --ignore-daemonsets \
    --delete-emptydir-data --disable-eviction --force --timeout=10m
  "$tf" gke apply -auto-approve -input=false -var paused=true
  "$tf" platform-vm apply -auto-approve -input=false -var paused=true
  kubectl config use-context kind-fraudstream >/dev/null 2>&1 || true
  leftovers
}

resume() {
  "$tf" platform-vm apply -auto-approve -input=false
  # Refresh the VM address before Ansible connects.
  "$tf" platform-vm apply -refresh-only -auto-approve -input=false
  # Unseal Vault after the VM restarts.
  (cd infra/ansible && no_proxy='*' ansible-playbook site.yml)
  ./infra/vault/to-cloud.sh
  "$tf" gke apply -auto-approve -input=false
  . k8s/gke/env.sh
  for _ in $(seq 60); do [ "$(kubectl get nodes -o name | wc -l)" -ge 2 ] && break; sleep 10; done
  kubectl wait node --all --for=condition=Ready --timeout=10m
  kubectl -n kube-system rollout status deploy/konnectivity-agent --timeout=10m
  # Restore the gateway and refresh Valkey pod addresses.
  ./k8s/gke/up.sh
  kubectl config use-context kind-fraudstream >/dev/null 2>&1 || true
}

down() {
  if gcloud container clusters describe fraudstream --zone "$GCP_ZONE" --project "$GCP_PROJECT" >/dev/null 2>&1; then
    release_gateway
  fi
  "$tf" platform-vm destroy -auto-approve -input=false
  "$tf" gke destroy -auto-approve -input=false
  # Delete detached GKE volumes and the firewall rule before removing the network.
  disks=$(gcloud compute disks list --project "$GCP_PROJECT" --filter='name~^pvc-' --format='value(name)')
  [ -z "$disks" ] || gcloud compute disks delete $disks --zone "$GCP_ZONE" --project "$GCP_PROJECT" --quiet
  rules=$(gcloud compute firewall-rules list --project "$GCP_PROJECT" \
    --filter='network~/fraudstream$ AND name~^k8s-' --format='value(name)')
  [ -z "$rules" ] || gcloud compute firewall-rules delete $rules --project "$GCP_PROJECT" --quiet
  "$tf" network destroy -auto-approve -input=false
  kubectl config delete-context fraudstream-gke >/dev/null 2>&1 || true
  kubectl config use-context kind-fraudstream >/dev/null 2>&1 || true
  leftovers
}

# Report resources left running or kept during a pause.
leftovers() {
  found=0
  list() { gcloud $1 list --project "$GCP_PROJECT" --format='value(name)' ${2:+--filter="$2"} 2>/dev/null \
    || { echo "could not list $1" >&2; exit 1; }; }
  stopped=$(list "compute instances" status=TERMINATED)
  for kind in "compute instances" "compute disks" "compute forwarding-rules" "compute target-pools" \
              "compute addresses" "container clusters"; do
    filter=
    [ "$kind" != "compute instances" ] || filter=status!=TERMINATED
    items=$(list "$kind" "$filter")
    if [ -z "$items" ]; then
      echo "  none: $kind"
    elif [ -n "$stopped" ] && { [ "$kind" = "compute disks" ] || [ "$kind" = "compute addresses" ] || [ "$kind" = "container clusters" ]; }; then
      echo "  paused: $kind: $(echo "$items" | paste -sd ' ' -)"
    else
      echo "  LEFT: $kind: $(echo "$items" | paste -sd ' ' -)"; found=1
    fi
  done
  [ -z "$stopped" ] || echo "  paused: compute instances: $(echo "$stopped" | paste -sd ' ' -)"
  if [ "$found" = 0 ]; then
    echo "nothing billing by the hour"
  else
    echo "something is still billing" >&2
    exit 1
  fi
}

case "${1:-}" in
  up | pause | resume | down | leftovers) "$1" ;;
  *) echo "usage: $0 up | pause | resume | down | leftovers" >&2; exit 2 ;;
esac
