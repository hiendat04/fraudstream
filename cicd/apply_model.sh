#!/usr/bin/env bash
# Apply k8s/models/fraud-detection.yaml, wait for KServe and print the traffic split.
# Used by both the deploy stage and the rollout job.
# Image tag is model-<version>-<code>: the MLflow model packed onto the last serving-code commit.
set -euo pipefail
cd "$(dirname "$0")/.."
. k8s/cluster.sh
MLFLOW_TRACKING_URI=${MLFLOW_TRACKING_URI:-http://mlflow:5000}
manifest=k8s/models/fraud-detection.yaml

# The tag follows the serving code only, so a manifest-only commit adds no revision.
SERVING_TAG=$(git log -1 --format=%h -- serving/src k8s/Dockerfile.serving k8s/Dockerfile.model)
version=$(sed -n 's#^ *image: .*fraudstream-serving:model-\([0-9][0-9]*\)$#\1#p' "$manifest")
[ -n "$version" ] || { echo "$manifest must name its model as fraudstream-serving:model-<version>" >&2; exit 1; }
# dev.local is kind's prefix: never pulled from a registry.
registry=${IMAGE_REGISTRY:-dev.local}
serving_code_image="$registry/fraudstream-serving:$SERVING_TAG"
image="$registry/fraudstream-serving:model-$version-$SERVING_TAG"

# A rollout step only changes the share, so the image usually exists.
shipped() {
  if [ "$FRAUDSTREAM_CLUSTER" = kind ]; then
    docker exec fraudstream-control-plane crictl inspecti "$1"
  else
    docker manifest inspect "$1"
  fi
}
if ! shipped "$image" >/dev/null 2>&1; then
  docker image inspect "$serving_code_image" >/dev/null 2>&1 \
    || docker build -f k8s/Dockerfile.serving -t "$serving_code_image" .
  packaged=$(mktemp -d)
  trap 'rm -rf "$packaged"' EXIT
  # Download via the MLflow server: its direct links say minio:9000, which only resolves in Compose.
  (cd serving && MLFLOW_ENABLE_PROXY_MULTIPART_DOWNLOAD=false PYTHONPATH=src uv run python -m fraudstream_serving.fetch \
    "models:/fraud-detection/$version" "$packaged" --tracking-uri "$MLFLOW_TRACKING_URI")
  docker build -f k8s/Dockerfile.model --build-arg BASE="$serving_code_image" -t "$image" "$packaged"
  ./cicd/ship_image.sh "$image"
fi
sed "s#dev\.local/fraudstream-serving:model-$version\$#$image#" "$manifest" | kubectl apply -f -

# Wait for KServe to route the share to the latest revision, then for Ready.
# Not --for=condition=Ready alone: KServe skips recording an unchanged generation, so it would hang.
want=$(sed -n 's/^ *canaryTrafficPercent: *\([0-9]*\).*/\1/p' "$manifest")
want=${want:-100}
for i in $(seq 60); do
  got=$(kubectl -n kserve-models get inferenceservice fraud-detection \
    -o jsonpath='{.status.components.predictor.traffic[?(@.latestRevision==true)].percent}')
  [ "$got" = "$want" ] && break
  [ "$i" = 60 ] && { echo "the latest revision has ${got:-no}% of traffic after 5 minutes, the manifest says $want%" >&2; exit 1; }
  sleep 5
done
kubectl -n kserve-models wait --for=jsonpath='{.status.conditions[?(@.type=="Ready")].status}'=True \
  inferenceservice/fraud-detection --timeout=5m
kubectl -n kserve-models get inferenceservice fraud-detection \
  -o jsonpath='{range .status.components.predictor.traffic[*]}{.revisionName} {.percent}% {.tag}{"\n"}{end}'

# No canary: this version serves everything, so point `production` at it. Safe to repeat.
if [ "$want" = 100 ]; then
  curl -sf -X POST "$MLFLOW_TRACKING_URI/api/2.0/mlflow/registered-models/alias" \
    -H 'Content-Type: application/json' \
    -d "{\"name\": \"fraud-detection\", \"alias\": \"production\", \"version\": \"$version\"}" >/dev/null
  echo "MLflow: fraud-detection@production -> version $version"
fi
