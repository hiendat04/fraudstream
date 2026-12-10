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
curl -sf -H 'Metadata-Flavor: Google' \
  http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token \
  | sed -E 's/.*"access_token":"([^"]+)".*/\1/' \
  | docker login -u oauth2accesstoken --password-stdin "https://${IMAGE_REGISTRY%%/*}" >/dev/null
docker push "$remote"
