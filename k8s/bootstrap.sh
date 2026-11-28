#!/usr/bin/env bash
#
# Creates the local cluster the training pipeline runs on, and installs the two
# pieces it needs: Kubeflow Pipelines to orchestrate, and Kubeflow Trainer to
# run the distributed training step. Both install on their own -- neither drags
# in the rest of the Kubeflow platform.
#
# Run it with:   ./k8s/bootstrap.sh
# Start over with: kind delete cluster --name fraudstream
#
# The steps below run in order and stop at the first failure.

set -euo pipefail

CLUSTER_NAME=fraudstream
COMPOSE_NETWORK=fraudstream_default
HERE="$(cd "$(dirname "$0")" && pwd)"
. "$HERE/versions.sh"
. "$HERE/cluster.sh"


echo "==> Checking the tools are installed and runnable"
# Running each one also catches a binary built for the wrong platform, which
# sits on PATH looking perfectly fine until something tries to execute it.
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
  # kind puts its node on a Docker network of its own, so until it joins the
  # compose network the pods cannot resolve postgres or minio at all
  docker network connect "$COMPOSE_NETWORK" "${CLUSTER_NAME}-control-plane" 2>/dev/null || true
fi
kubectl config use-context "$CONTEXT" >/dev/null


echo "==> Installing Kubeflow Pipelines ${PIPELINE_VERSION}"
kubectl apply -k "github.com/kubeflow/pipelines/manifests/kustomize/cluster-scoped-resources?ref=${PIPELINE_VERSION}"
kubectl wait --for condition=established --timeout=60s crd/applications.app.k8s.io
# The release's dev manifests name its own images :master, whatever that is on the day
# of the pull. The release tags keep the images matched to the manifests.
kubectl kustomize "github.com/kubeflow/pipelines/manifests/kustomize/env/dev?ref=${PIPELINE_VERSION}" \
  | sed "s|\(ghcr.io/kubeflow/kfp-[a-z-]*\):master$|\1:${PIPELINE_VERSION}|" \
  | with_gke_requests "$HERE/gke/requests/kubeflow-pipelines.yaml" | kubectl apply -f -


echo "==> Installing Kubeflow Trainer ${TRAINER_VERSION}"
# The CRDs go on separately because helm only ever installs them once and never
# updates them afterwards. The sed is there because `helm show crds` prints its
# download progress onto stdout, which kubectl then tries to read as YAML.
helm show crds oci://ghcr.io/kubeflow/charts/kubeflow-trainer --version "${TRAINER_VERSION#v}" 2>/dev/null \
  | sed -n '/^---$/,$p' \
  | kubectl apply --server-side --force-conflicts -f - >/dev/null

# Skipped once it is installed. Running helm again over a live install fails:
# the controller writes its own webhook certificates at startup and helm then
# argues with it over who owns them. To change TRAINER_VERSION, uninstall first:
#   helm uninstall kubeflow-trainer -n kubeflow-system
if ! helm status kubeflow-trainer --namespace kubeflow-system >/dev/null 2>&1; then
  helm install kubeflow-trainer oci://ghcr.io/kubeflow/charts/kubeflow-trainer \
    --namespace kubeflow-system --create-namespace \
    --version "${TRAINER_VERSION#v}" $(on_gke --values "$HERE/gke/requests/kubeflow-trainer-values.yaml") \
    --wait --timeout 10m
fi


echo "==> Installing the training runtimes"
# These are checked by a webhook the controller serves, so the controller has to
# be up before they can be created. They are applied with kubectl rather than
# through helm to avoid the certificate argument described above.
kubectl -n kubeflow-system wait --for=condition=Available --timeout=5m \
  deploy/kubeflow-trainer-controller-manager
kubectl apply --server-side -k \
  "https://github.com/kubeflow/trainer.git/manifests/overlays/runtimes?ref=${TRAINER_VERSION}"


echo "==> Switching off the two components nothing here needs"
# Kubeflow publishes these for Intel machines only, so on an Apple Silicon one they
# can never start. Neither is needed anywhere: proxy-agent registers the UI with
# Google's hosted proxy, which the gateway replaces (on GKE it fails without that
# setup), and pipelines record their metadata through metadata-grpc rather than
# through metadata-writer.
kubectl -n kubeflow scale deploy metadata-writer proxy-agent --replicas=0


echo "==> Installing the NGINX Ingress Controller ${NGINX_INGRESS_CHART}"
#It listens on the node's ports 80 and 443, which kind maps to the local network.
# On gke it sits behind a cloud load balancer on the gateway's reserved IP instead.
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
# cert-manager makes the certificates that KServe's webhook needs, and the HTTPS
# certificates for the ingress.
helm upgrade --install cert-manager oci://quay.io/jetstack/charts/cert-manager \
  --version "${CERT_MANAGER_VERSION}" \
  --namespace cert-manager --create-namespace \
  --values "$HERE/platform/cert-manager-values.yaml" \
  --wait --timeout 5m


echo "==> Creating the local certificate authority"
# cert-manager checks new issuers through its webhook, so the webhook must be up
# first. local-ca signs the HTTPS certificates for *.localhost names.
kubectl -n cert-manager wait --for=condition=Available --timeout=5m deploy/cert-manager-webhook
kubectl apply -f "$HERE/platform/local-ca-issuer.yaml"
kubectl -n cert-manager wait --for=condition=Ready --timeout=2m certificate/local-ca


echo "==> Connecting the cluster to Vault"
# External Secrets copies each namespace's secrets from Vault, so Vault must be up
# and unsealed first. Kubeflow's lakehouse login is the first of them.
"$HERE/secrets/install.sh"
kubectl apply -f "$HERE/platform/kubeflow-secrets.yaml"


# GKE brings its own metrics-server.
if [ "$FRAUDSTREAM_CLUSTER" = kind ]; then
  echo "==> Installing metrics-server ${METRICS_SERVER_CHART}"
  # kind uses self-signed kubelet certificates that Metrics Server cannot verify.
  # --kubelet-insecure-tls lets Metrics Server connect to the kubelet anyway.
  # I download the Helm chart directly from GitHub instead of using a Helm repo.
  # This avoids problems with other Helm repos configured on the machine.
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
# KEDA scales ordinary Deployments. Knative scales the services it runs on its
# own, so KEDA must never be pointed at a Deployment that Knative created.
curl -sfL "https://github.com/kedacore/keda/releases/download/${KEDA_VERSION}/keda-${KEDA_VERSION#v}.yaml" \
  | with_gke_requests "$HERE/gke/requests/keda.yaml" | kubectl apply --server-side -f -
kubectl -n keda wait --for=condition=Available --timeout=5m deploy --all


echo "==> Installing Knative Serving ${KNATIVE_SERVING_VERSION}"
# Pinned to 1.20 on purpose. Knative's install page uses a newer release, but
# KServe 0.20 only supports Knative 1.19 and 1.20.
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
# Kourier is the gateway that sends requests to Knative services. Its controller
# runs in knative-serving; only the gateway itself runs in kourier-system.
curl -sfL "https://github.com/knative-extensions/net-kourier/releases/download/${KOURIER_VERSION}/kourier.yaml" \
  | sed 's/^  type: LoadBalancer$/  type: NodePort/' \
  | with_gke_requests "$HERE/gke/requests/kourier.yaml" | kubectl apply -f -
kubectl -n knative-serving wait --for=condition=Available --timeout=5m deploy/net-kourier-controller
kubectl -n kourier-system wait --for=condition=Available --timeout=5m deploy/3scale-kourier-gateway

# Knative checks changes to these settings through its webhook, which is ready
# from the step above. Services get addresses like hello.<namespace>.knative.localhost.
kubectl -n knative-serving patch configmap/config-network --type merge \
  -p '{"data":{"ingress-class":"kourier.ingress.networking.knative.dev"}}'
kubectl -n knative-serving patch configmap/config-domain --type merge \
  -p '{"data":{"knative.localhost":""}}'

# The gateway's Service asks for a cloud load balancer, which kind does not have,
# so it would wait for an address forever. Node port 31080 is mapped to port 8081
# on the host by kind-cluster.yaml.
kubectl -n kourier-system patch service/kourier \
  -p '{"spec":{"type":"NodePort","ports":[{"port":80,"nodePort":31080}]}}'


echo "==> Installing KServe ${KSERVE_VERSION}"
# Applied server-side because the file is large: a normal apply stores a copy of
# it in an annotation and would go over the size limit.
KSERVE_URL="https://github.com/kserve/kserve/releases/download/${KSERVE_VERSION}"
# 48 objects in the file expect the kserve namespace, but the file does not
# create it.
kubectl create namespace kserve --dry-run=client -o yaml | kubectl apply -f -

# The file holds both the custom resource definitions and objects that use them,
# so the first pass cannot create everything. It is applied again once the
# definitions exist.
kserve=$(curl -sfL "${KSERVE_URL}/kserve.yaml" | with_gke_requests "$HERE/gke/requests/kserve.yaml")
kubectl apply --server-side --force-conflicts -f - <<<"$kserve" || true
kubectl wait --for=condition=Established --timeout=120s \
  crd/inferenceservices.serving.kserve.io \
  crd/clusterservingruntimes.serving.kserve.io \
  crd/clusterstoragecontainers.serving.kserve.io
# Every controller has to be running before the second pass. The file also
# registers their webhooks, and a webhook whose controller is still starting
# rejects the very objects being applied.
kubectl -n kserve wait --for=condition=Available --timeout=10m deploy --all
kubectl apply --server-side --force-conflicts -f - <<<"$kserve"
kubectl -n kserve wait --for=condition=Available --timeout=10m deploy --all

# The runtimes below are checked by the webhook that the controller serves, so
# they can only be created once it is running.
kubectl apply --server-side --force-conflicts -f "${KSERVE_URL}/kserve-cluster-resources.yaml"

# The MLflow runtime is published for Intel machines only. Left switched on it
# could be picked for a model and then fail with an unreadable image error.
kubectl patch clusterservingruntime kserve-mlserver --type merge -p '{"spec":{"disabled":true}}'

# KServe assumes Istio in several settings. These point it at Kourier instead,
# and at the domain Knative was given.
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
