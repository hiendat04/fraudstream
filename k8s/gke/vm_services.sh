#!/usr/bin/env bash
# Print a Service and EndpointSlice per VM store and namespace, so GKE pods reach the VM by the kind names.
# A selector-less Service points at the VM's IP and Compose's host port. Same port: headless, so pods get no
# <NAME>_PORT variables overriding POSTGRES_PORT, REDIS_PORT and MINIO_PORT.
# UIs are only mapped in fraudstream-apis, for NGINX (k8s/gke/vm-ingress.yaml).
#   k8s/gke/vm_services.sh VM_IP [NAMESPACE...] | kubectl apply -f -
set -euo pipefail
vm_ip=${1:?usage: $0 VM_IP [NAMESPACE...]}
shift
# Namespaces whose pods use a VM store. vault: External Secrets' controller; default: bootstrap.sh's lakehouse probe.
NAMESPACES=(default external-secrets fraudstream-apis kserve-models kubeflow)
[ $# -gt 0 ] || set -- "${NAMESPACES[@]}"

# name, port pods use, port published on the VM (docker-compose.cloud.yml).
stores=$(cat <<'EOF'
postgres 5432 5432
pgvector 5432 15432
redis 6379 6379
minio 9000 9000
mlflow 5000 5000
vault 8200 8200
kafka 29092 29092
memgraph 7687 7687
trino 8080 18082
lakefs 8000 18000
EOF
)
# NGINX finds no address when the ports differ, so each UI uses its host port.
uis=$(cat <<'EOF'
airflow 18081 18081
jenkins 18086 18086
datahub 9002 9002
kafka-ui 18080 18080
minio-console 19001 19001
lakefs-ui 18000 18000
memgraph-lab 3000 3000
EOF
)

for namespace in "$@"; do
  rows=$stores
  [ "$namespace" != fraudstream-apis ] || rows+=$'\n'$uis
  while read -r name port host_port; do
    cluster_ip=
    [ "$port" != "$host_port" ] || cluster_ip='"clusterIP": "None", '
    cat <<EOF
---
{"apiVersion": "v1", "kind": "Service",
 "metadata": {"name": "$name", "namespace": "$namespace"},
 "spec": {${cluster_ip}"ports": [{"port": $port, "protocol": "TCP"}]}}
---
{"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
 "metadata": {"name": "$name", "namespace": "$namespace", "labels": {"kubernetes.io/service-name": "$name"}},
 "addressType": "IPv4",
 "endpoints": [{"addresses": ["$vm_ip"], "conditions": {"ready": true}}],
 "ports": [{"port": $host_port, "protocol": "TCP"}]}
EOF
  done <<<"$rows"
done
