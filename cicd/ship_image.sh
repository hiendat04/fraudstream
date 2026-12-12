#!/usr/bin/env bash
# Load a local image into kind or push it to Artifact Registry.
set -euo pipefail
cd "$(dirname "$0")/.."
. k8s/cluster.sh
built=$1

if [ "$FRAUDSTREAM_CLUSTER" = kind ]; then
  kind load docker-image "$built" --name fraudstream
  exit 0
fi

remote=$(image "${built#"$IMAGE_REGISTRY/"}")
[ "$remote" = "$built" ] || docker tag "$built" "$remote"
(
  set +x
  if ! token=$(curl -sf --max-time 3 -H 'Metadata-Flavor: Google' \
    http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token \
    | sed -nE 's/.*"access_token"[[:space:]]*:[[:space:]]*"([^"]+)".*/\1/p') || [ -z "$token" ]; then
    token=$(gcloud auth print-access-token)
  fi
  : "${token:?Artifact Registry access token is empty}"
  printf '%s\n' "$token" | docker login -u oauth2accesstoken --password-stdin "https://${IMAGE_REGISTRY%%/*}" >/dev/null
)
docker push "$remote"
