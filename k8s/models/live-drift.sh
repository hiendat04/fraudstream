#!/usr/bin/env bash
# Connect the KServe request logger to an Alibi detector through Knative Eventing.
set -euo pipefail
reference=${1:?Provide a training reference .npz file}
reference="$(cd "$(dirname "$reference")" && pwd)/$(basename "$reference")"
test -s "$reference"
cd "$(dirname "$0")/../.."
. k8s/cluster.sh
kubectl() { command kubectl --context "$CONTEXT" "$@"; }

namespace=kserve-models
kubectl get crd brokers.eventing.knative.dev triggers.eventing.knative.dev >/dev/null
kubectl -n "$namespace" wait inferenceservice/fraud-detection --for=condition=Ready --timeout=90s

# update images tag with changes
tag=$(cat k8s/Dockerfile.alibi-drift monitoring/src/fraudstream_monitoring/live_drift.py | git hash-object --stdin)
repository=${IMAGE_REGISTRY:-dev.local}
detector_image="$repository/fraudstream-alibi-drift:${tag:0:16}"
set --
if [ "$FRAUDSTREAM_CLUSTER" = gke ]; then
  set -- --platform linux/amd64
fi
docker build "$@" -f k8s/Dockerfile.alibi-drift -t "$detector_image" monitoring/src
./cicd/ship_image.sh "$detector_image"
if [ "$FRAUDSTREAM_CLUSTER" = gke ]; then
  docker manifest inspect "$detector_image" >/dev/null
fi

reference_hash=$(git hash-object "$reference")
reference_config="alibi-reference-${reference_hash:0:16}"
kubectl -n "$namespace" create configmap "$reference_config" --from-file="reference.npz=$reference" \
  --dry-run=client -o yaml | kubectl apply --server-side -f -
sed -e "s|ALIBI_IMAGE|$detector_image|" -e "s|ALIBI_REFERENCE\$|$reference_config|" \
  k8s/models/live-drift.yaml | kubectl apply -f -
kubectl -n "$namespace" wait ksvc/alibi-drift broker/live-drift trigger/alibi-drift \
  --for=condition=Ready --timeout=180s

broker_url=$(kubectl -n "$namespace" get broker live-drift -o jsonpath='{.status.address.url}')
: "${broker_url:?The Broker did not publish an address}"
kubectl -n "$namespace" patch inferenceservice fraud-detection --type=merge \
  -p "{\"spec\":{\"predictor\":{\"logger\":{\"mode\":\"request\",\"url\":\"$broker_url\"}}}}"
predictor=ksvc/fraud-detection-predictor
kubectl -n "$namespace" wait "$predictor" \
  --for=jsonpath='{.spec.template.metadata.annotations.internal\.serving\.kserve\.io/logger-sink-url}'="$broker_url" \
  --timeout=90s
generation=$(kubectl -n "$namespace" get "$predictor" -o jsonpath='{.metadata.generation}')
kubectl -n "$namespace" wait "$predictor" --for=jsonpath='{.status.observedGeneration}'="$generation" --timeout=300s
kubectl -n "$namespace" wait "$predictor" --for=condition=Ready --timeout=300s
kubectl -n "$namespace" wait inferenceservice/fraud-detection --for=condition=Ready --timeout=300s
