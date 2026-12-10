#!/usr/bin/env bash
# Create kind or use GKE, then install the Kubernetes platform.

set -euo pipefail

CLUSTER_NAME=fraudstream
COMPOSE_NETWORK=fraudstream_default
HERE="$(cd "$(dirname "$0")" && pwd)"
. "$HERE/versions.sh"
. "$HERE/cluster.sh"


echo "==> Checking the tools are installed and runnable"
# Run tools to catch binaries built for the wrong platform.
if [ "$FRAUDSTREAM_CLUSTER" = kind ] && ! kind version >/dev/null 2>&1; then
  echo "Error: kind will not run. Check:  file \$(command -v kind)"
  exit 1
fi
if ! kubectl version --client >/dev/null 2>&1; then
  echo "Error: kubectl will not run. Check:  file \$(command -v kubectl)"
  exit 1
fi
if ! helm version >/dev/null 2>&1; then
  echo "Error: helm will not run. Check:  file \$(command -v helm)"
  exit 1
fi
if ! docker info >/dev/null 2>&1; then
  echo "Error: docker is not running or will not work."
  exit 1
fi


# GKE workloads reach the platform VM through its Services.
if [ "$FRAUDSTREAM_CLUSTER" = kind ]; then
  echo "==> Creating the cluster"
  if ! kind get clusters | grep -qx "$CLUSTER_NAME"; then
    kind create cluster --config "$HERE/kind-cluster.yaml"
  fi

  echo "==> Connecting the cluster to the lakehouse network"
  # Join the kind node to Compose so pods can resolve the stores.
  docker network connect "$COMPOSE_NETWORK" "${CLUSTER_NAME}-control-plane" 2>/dev/null || true
fi
kubectl config use-context "$CONTEXT" >/dev/null


echo "==> Installing Kubeflow Pipelines ${PIPELINE_VERSION}"
kubectl apply -k "github.com/kubeflow/pipelines/manifests/kustomize/cluster-scoped-resources?ref=${PIPELINE_VERSION}"
kubectl wait --for condition=established --timeout=60s crd/applications.app.k8s.io
# Pin Kubeflow images to the release tag.
kubectl kustomize "github.com/kubeflow/pipelines/manifests/kustomize/env/dev?ref=${PIPELINE_VERSION}" \
  | sed "s|\(ghcr.io/kubeflow/kfp-[a-z-]*\):master$|\1:${PIPELINE_VERSION}|" \
  | with_gke_requests "$HERE/gke/requests/kubeflow-pipelines.yaml" | kubectl apply -f -


echo "==> Installing Kubeflow Trainer ${TRAINER_VERSION}"
# Apply CRDs separately so upgrades can refresh them.
helm show crds oci://ghcr.io/kubeflow/charts/kubeflow-trainer --version "${TRAINER_VERSION#v}" 2>/dev/null \
  | sed -n '/^---$/,$p' \
  | kubectl apply --server-side --force-conflicts -f - >/dev/null

if ! helm status kubeflow-trainer --namespace kubeflow-system >/dev/null 2>&1; then
  helm install kubeflow-trainer oci://ghcr.io/kubeflow/charts/kubeflow-trainer \
    --namespace kubeflow-system --create-namespace \
    --version "${TRAINER_VERSION#v}" $(on_gke --values "$HERE/gke/requests/kubeflow-trainer-values.yaml") \
    --wait --timeout 10m
fi


echo "==> Installing the training runtimes"
kubectl -n kubeflow-system wait --for=condition=Available --timeout=5m \
  deploy/kubeflow-trainer-controller-manager
kubectl apply --server-side -k \
  "https://github.com/kubeflow/trainer.git/manifests/overlays/runtimes?ref=${TRAINER_VERSION}"


echo "==> Switching off the two components nothing here needs"
# Skip Intel-only services replaced by the gateway and metadata-grpc.
kubectl -n kubeflow scale deploy metadata-writer proxy-agent --replicas=0


echo "==> Installing the NGINX Ingress Controller ${NGINX_INGRESS_CHART}"
nginx_values=(--values "$HERE/platform/nginx-ingress-values.yaml")
if [ "$FRAUDSTREAM_CLUSTER" = gke ]; then
  nginx_values+=(--values "$HERE/gke/nginx-ingress-values.yaml"
    --set controller.service.loadBalancerIP="${GATEWAY_IP:?GATEWAY_IP is not set: source k8s/gke/env.sh}")
fi
helm upgrade --install nginx-ingress oci://ghcr.io/nginx/charts/nginx-ingress \
  --version "${NGINX_INGRESS_CHART}" \
  --namespace nginx-ingress --create-namespace \
  "${nginx_values[@]}" \
  --wait --timeout 10m


echo "==> Installing cert-manager ${CERT_MANAGER_VERSION}"
helm upgrade --install cert-manager oci://quay.io/jetstack/charts/cert-manager \
  --version "${CERT_MANAGER_VERSION}" \
  --namespace cert-manager --create-namespace \
  --values "$HERE/platform/cert-manager-values.yaml" \
  --wait --timeout 5m


echo "==> Creating the local certificate authority"
# Wait for cert-manager before applying the issuers.
kubectl -n cert-manager wait --for=condition=Available --timeout=5m deploy/cert-manager-webhook
kubectl apply -f "$HERE/platform/local-ca-issuer.yaml"
kubectl -n cert-manager wait --for=condition=Ready --timeout=2m certificate/local-ca


echo "==> Connecting the cluster to Vault"
# Vault must be unsealed so External Secrets can sync.
"$HERE/secrets/install.sh"
kubectl apply -f "$HERE/platform/kubeflow-secrets.yaml"


# GKE already has Metrics Server.
if [ "$FRAUDSTREAM_CLUSTER" = kind ]; then
  echo "==> Installing metrics-server ${METRICS_SERVER_CHART}"
  # Allow kind's self-signed kubelet certificates.
  CHART_DIR="$(mktemp -d)"
  curl -sfL -o "$CHART_DIR/metrics-server.tgz" \
    "https://github.com/kubernetes-sigs/metrics-server/releases/download/metrics-server-helm-chart-${METRICS_SERVER_CHART}/metrics-server-${METRICS_SERVER_CHART}.tgz"
  helm upgrade --install metrics-server "$CHART_DIR/metrics-server.tgz" \
    --namespace kube-system \
    --values "$HERE/platform/metrics-server-values.yaml" \
    --wait --timeout 5m
  rm -rf "$CHART_DIR"
fi


echo "==> Installing KEDA ${KEDA_VERSION}"
# Use KEDA only for Deployments that Knative doesn't manage.
curl -sfL "https://github.com/kedacore/keda/releases/download/${KEDA_VERSION}/keda-${KEDA_VERSION#v}.yaml" \
  | with_gke_requests "$HERE/gke/requests/keda.yaml" | kubectl apply --server-side -f -
kubectl -n keda wait --for=condition=Available --timeout=5m deploy --all


echo "==> Installing Knative Serving ${KNATIVE_SERVING_VERSION}"
# Pin Knative to a version KServe 0.20 supports.
KNATIVE_SERVING_URL="https://github.com/knative/serving/releases/download/${KNATIVE_SERVING_VERSION}"
kubectl apply -f "${KNATIVE_SERVING_URL}/serving-crds.yaml"
kubectl wait --for=condition=Established --timeout=60s \
  crd/services.serving.knative.dev crd/revisions.serving.knative.dev \
  crd/routes.serving.knative.dev crd/configurations.serving.knative.dev
curl -sfL "${KNATIVE_SERVING_URL}/serving-core.yaml" \
  | with_gke_requests "$HERE/gke/requests/knative-serving.yaml" | kubectl apply -f -
kubectl -n knative-serving wait --for=condition=Available --timeout=5m \
  deploy/activator deploy/autoscaler deploy/controller deploy/webhook


echo "==> Installing Kourier ${KOURIER_VERSION}"
# Kourier routes requests to Knative services.
curl -sfL "https://github.com/knative-extensions/net-kourier/releases/download/${KOURIER_VERSION}/kourier.yaml" \
  | sed 's/^  type: LoadBalancer$/  type: NodePort/' \
  | with_gke_requests "$HERE/gke/requests/kourier.yaml" | kubectl apply -f -
kubectl -n knative-serving wait --for=condition=Available --timeout=5m deploy/net-kourier-controller
kubectl -n kourier-system wait --for=condition=Available --timeout=5m deploy/3scale-kourier-gateway

# Apply Knative config after its admission webhook is ready.
kubectl -n knative-serving patch configmap/config-network --type merge \
  -p '{"data":{"ingress-class":"kourier.ingress.networking.knative.dev"}}'
kubectl -n knative-serving patch configmap/config-domain --type merge \
  -p '{"data":{"knative.localhost":""}}'

# Use a NodePort on kind because it has no cloud load balancer.
kubectl -n kourier-system patch service/kourier \
  -p '{"spec":{"type":"NodePort","ports":[{"port":80,"nodePort":31080}]}}'


echo "==> Installing KServe ${KSERVE_VERSION}"
# Apply server-side to avoid exceeding the annotation size limit.
KSERVE_URL="https://github.com/kserve/kserve/releases/download/${KSERVE_VERSION}"
# Create the namespace required by KServe's manifests.
kubectl create namespace kserve --dry-run=client -o yaml | kubectl apply -f -

# Apply KServe twice so its custom resources follow the CRDs.
kserve=$(curl -sfL "${KSERVE_URL}/kserve.yaml" | with_gke_requests "$HERE/gke/requests/kserve.yaml")
kubectl apply --server-side --force-conflicts -f - <<<"$kserve" || true
kubectl wait --for=condition=Established --timeout=120s \
  crd/inferenceservices.serving.kserve.io \
  crd/clusterservingruntimes.serving.kserve.io \
  crd/clusterstoragecontainers.serving.kserve.io
# Wait for admission webhooks before the second apply.
kubectl -n kserve wait --for=condition=Available --timeout=10m deploy --all
kubectl apply --server-side --force-conflicts -f - <<<"$kserve"
kubectl -n kserve wait --for=condition=Available --timeout=10m deploy --all

# Wait for the controller webhook before applying serving resources.
kubectl apply --server-side --force-conflicts -f "${KSERVE_URL}/kserve-cluster-resources.yaml"

# Remove the Intel-only MLflow runtime.
kubectl patch clusterservingruntime kserve-mlserver --type merge -p '{"spec":{"disabled":true}}'

# Point KServe at Kourier ingress and the Knative domain.
kubectl -n kserve patch configmap inferenceservice-config --type merge \
  --patch-file "$HERE/platform/kserve-ingress-config.yaml"
kubectl -n kserve rollout restart deploy/kserve-controller-manager
kubectl -n kserve rollout status deploy/kserve-controller-manager --timeout=5m


echo "==> Waiting for everything to come up"
kubectl -n kubeflow-system wait --for=condition=Available --timeout=10m deploy --all
kubectl -n kubeflow wait --for=condition=Available --timeout=20m deploy --all
kubectl -n nginx-ingress wait --for=condition=Available --timeout=5m deploy --all
kubectl -n cert-manager wait --for=condition=Available --timeout=5m deploy --all
[ "$FRAUDSTREAM_CLUSTER" = gke ] || kubectl -n kube-system wait --for=condition=Available --timeout=5m deploy/metrics-server
kubectl -n keda wait --for=condition=Available --timeout=5m deploy --all
kubectl -n knative-serving wait --for=condition=Available --timeout=5m deploy --all
kubectl -n kourier-system wait --for=condition=Available --timeout=5m deploy --all


echo "==> Checking the XGBoost runtime exists"
kubectl get clustertrainingruntime xgboost-distributed


echo "==> Checking the pods can reach the lakehouse"
kubectl run lakehouse-probe --rm -i --restart=Never --image=busybox:1.36 --command -- \
  sh -c 'nc -z -w3 postgres 5432 && echo "postgres:5432 reachable"; nc -z -w3 minio 9000 && echo "minio:9000 reachable"'


echo
echo "Done."
echo "  Open the Pipelines UI:  kubectl port-forward -n kubeflow svc/ml-pipeline-ui 8080:80"
echo "  Delete the cluster:     kind delete cluster --name ${CLUSTER_NAME}"
