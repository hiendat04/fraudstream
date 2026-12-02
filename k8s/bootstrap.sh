#!/usr/bin/env bash
# Create the cluster (kind; on gke Terraform made it) and install the platform: Kubeflow Pipelines
# and Trainer, NGINX, cert-manager, External Secrets, Metrics Server, KEDA, Knative and KServe.
#   ./k8s/bootstrap.sh
#   start over: kind delete cluster --name fraudstream
# Stops at the first failure.

set -euo pipefail

CLUSTER_NAME=fraudstream
COMPOSE_NETWORK=fraudstream_default
HERE="$(cd "$(dirname "$0")" && pwd)"
. "$HERE/versions.sh"
. "$HERE/cluster.sh"


echo "==> Checking the tools are installed and runnable"
# Running each one also catches a binary built for the wrong platform.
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


# On gke, Terraform made the cluster and the pods reach the VM through its Services.
if [ "$FRAUDSTREAM_CLUSTER" = kind ]; then
  echo "==> Creating the cluster"
  if ! kind get clusters | grep -qx "$CLUSTER_NAME"; then
    kind create cluster --config "$HERE/kind-cluster.yaml"
  fi

  echo "==> Connecting the cluster to the lakehouse network"
  # kind's node is on its own Docker network; join it to Compose so pods can resolve postgres and minio.
  docker network connect "$COMPOSE_NETWORK" "${CLUSTER_NAME}-control-plane" 2>/dev/null || true
fi
kubectl config use-context "$CONTEXT" >/dev/null


echo "==> Installing Kubeflow Pipelines ${PIPELINE_VERSION}"
kubectl apply -k "github.com/kubeflow/pipelines/manifests/kustomize/cluster-scoped-resources?ref=${PIPELINE_VERSION}"
kubectl wait --for condition=established --timeout=60s crd/applications.app.k8s.io
# The dev manifests use :master images; pin them to the release tag.
kubectl kustomize "github.com/kubeflow/pipelines/manifests/kustomize/env/dev?ref=${PIPELINE_VERSION}" \
  | sed "s|\(ghcr.io/kubeflow/kfp-[a-z-]*\):master$|\1:${PIPELINE_VERSION}|" \
  | with_gke_requests "$HERE/gke/requests/kubeflow-pipelines.yaml" | kubectl apply -f -


echo "==> Installing Kubeflow Trainer ${TRAINER_VERSION}"
# CRDs separately: helm installs them once and never updates them.
# The sed drops the download progress `helm show crds` prints to stdout.
helm show crds oci://ghcr.io/kubeflow/charts/kubeflow-trainer --version "${TRAINER_VERSION#v}" 2>/dev/null \
  | sed -n '/^---$/,$p' \
  | kubectl apply --server-side --force-conflicts -f - >/dev/null

# Skipped once installed: rerunning helm fights the controller over its webhook certs.
# To change TRAINER_VERSION, first: helm uninstall kubeflow-trainer -n kubeflow-system
if ! helm status kubeflow-trainer --namespace kubeflow-system >/dev/null 2>&1; then
  helm install kubeflow-trainer oci://ghcr.io/kubeflow/charts/kubeflow-trainer \
    --namespace kubeflow-system --create-namespace \
    --version "${TRAINER_VERSION#v}" $(on_gke --values "$HERE/gke/requests/kubeflow-trainer-values.yaml") \
    --wait --timeout 10m
fi


echo "==> Installing the training runtimes"
# Validated by the controller's webhook, so it must be up first. kubectl, not helm, to avoid the cert fight.
kubectl -n kubeflow-system wait --for=condition=Available --timeout=5m \
  deploy/kubeflow-trainer-controller-manager
kubectl apply --server-side -k \
  "https://github.com/kubeflow/trainer.git/manifests/overlays/runtimes?ref=${TRAINER_VERSION}"


echo "==> Switching off the two components nothing here needs"
# Kubeflow only publishes these for Intel, so they never start on Apple Silicon. Neither is needed:
# proxy-agent registers with Google's hosted proxy (the gateway replaces it), and metadata goes through metadata-grpc.
kubectl -n kubeflow scale deploy metadata-writer proxy-agent --replicas=0


echo "==> Installing the NGINX Ingress Controller ${NGINX_INGRESS_CHART}"
# Listens on the node's ports 80 and 443, which kind maps locally. On gke it sits behind a load balancer on the gateway IP.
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
# cert-manager makes KServe's webhook certs and the ingress HTTPS certs.
helm upgrade --install cert-manager oci://quay.io/jetstack/charts/cert-manager \
  --version "${CERT_MANAGER_VERSION}" \
  --namespace cert-manager --create-namespace \
  --values "$HERE/platform/cert-manager-values.yaml" \
  --wait --timeout 5m


echo "==> Creating the local certificate authority"
# Issuers are validated by cert-manager's webhook, so wait for it. local-ca signs the *.localhost certs.
kubectl -n cert-manager wait --for=condition=Available --timeout=5m deploy/cert-manager-webhook
kubectl apply -f "$HERE/platform/local-ca-issuer.yaml"
kubectl -n cert-manager wait --for=condition=Ready --timeout=2m certificate/local-ca


echo "==> Connecting the cluster to Vault"
# External Secrets syncs each namespace's secrets from Vault, so Vault must be up and unsealed.
"$HERE/secrets/install.sh"
kubectl apply -f "$HERE/platform/kubeflow-secrets.yaml"


# GKE brings its own metrics-server.
if [ "$FRAUDSTREAM_CLUSTER" = kind ]; then
  echo "==> Installing metrics-server ${METRICS_SERVER_CHART}"
  # kind's kubelet certs are self-signed, hence --kubelet-insecure-tls.
  # The chart comes straight from GitHub, to avoid other Helm repos set up on this machine.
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
# KEDA scales plain Deployments only; never point it at one Knative made.
curl -sfL "https://github.com/kedacore/keda/releases/download/${KEDA_VERSION}/keda-${KEDA_VERSION#v}.yaml" \
  | with_gke_requests "$HERE/gke/requests/keda.yaml" | kubectl apply --server-side -f -
kubectl -n keda wait --for=condition=Available --timeout=5m deploy --all


echo "==> Installing Knative Serving ${KNATIVE_SERVING_VERSION}"
# Pinned to 1.20: KServe 0.20 supports only Knative 1.19 and 1.20.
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
# Kourier routes requests to Knative services. Its controller runs in knative-serving, the gateway in kourier-system.
curl -sfL "https://github.com/knative-extensions/net-kourier/releases/download/${KOURIER_VERSION}/kourier.yaml" \
  | sed 's/^  type: LoadBalancer$/  type: NodePort/' \
  | with_gke_requests "$HERE/gke/requests/kourier.yaml" | kubectl apply -f -
kubectl -n knative-serving wait --for=condition=Available --timeout=5m deploy/net-kourier-controller
kubectl -n kourier-system wait --for=condition=Available --timeout=5m deploy/3scale-kourier-gateway

# Validated by Knative's webhook, ready from the step above. Services get hello.<namespace>.knative.localhost.
kubectl -n knative-serving patch configmap/config-network --type merge \
  -p '{"data":{"ingress-class":"kourier.ingress.networking.knative.dev"}}'
kubectl -n knative-serving patch configmap/config-domain --type merge \
  -p '{"data":{"knative.localhost":""}}'

# kind has no cloud load balancer, so use NodePort 31080 (host port 8081, see kind-cluster.yaml).
kubectl -n kourier-system patch service/kourier \
  -p '{"spec":{"type":"NodePort","ports":[{"port":80,"nodePort":31080}]}}'


echo "==> Installing KServe ${KSERVE_VERSION}"
# Server-side: a normal apply stores the whole file in an annotation, which is over the size limit.
KSERVE_URL="https://github.com/kserve/kserve/releases/download/${KSERVE_VERSION}"
# 48 objects expect the kserve namespace, but the file doesn't create it.
kubectl create namespace kserve --dry-run=client -o yaml | kubectl apply -f -

# The file holds CRDs and objects using them, so it's applied twice: again once the CRDs exist.
kserve=$(curl -sfL "${KSERVE_URL}/kserve.yaml" | with_gke_requests "$HERE/gke/requests/kserve.yaml")
kubectl apply --server-side --force-conflicts -f - <<<"$kserve" || true
kubectl wait --for=condition=Established --timeout=120s \
  crd/inferenceservices.serving.kserve.io \
  crd/clusterservingruntimes.serving.kserve.io \
  crd/clusterstoragecontainers.serving.kserve.io
# Every controller must be running before the second pass, or its own webhook rejects the objects.
kubectl -n kserve wait --for=condition=Available --timeout=10m deploy --all
kubectl apply --server-side --force-conflicts -f - <<<"$kserve"
kubectl -n kserve wait --for=condition=Available --timeout=10m deploy --all

# Validated by the controller's webhook, so it must be running first.
kubectl apply --server-side --force-conflicts -f "${KSERVE_URL}/kserve-cluster-resources.yaml"

# The MLflow runtime is Intel-only; left on, a model could pick it and fail on the image.
kubectl patch clusterservingruntime kserve-mlserver --type merge -p '{"spec":{"disabled":true}}'

# KServe assumes Istio in places; point it at Kourier and Knative's domain.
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
