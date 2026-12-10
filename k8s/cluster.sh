# Share cluster settings with Bash scripts and Jenkins POSIX sh steps.
FRAUDSTREAM_CLUSTER=${FRAUDSTREAM_CLUSTER:-kind}
case "$FRAUDSTREAM_CLUSTER" in
  kind)
    CONTEXT=kind-fraudstream
    DOMAIN=fraudstream.localhost
    IMAGE_REGISTRY=
    ;;
  gke)
    CONTEXT=fraudstream-gke
    DOMAIN=${FRAUDSTREAM_DOMAIN:?FRAUDSTREAM_DOMAIN is not set: the gateway address as <ip>.sslip.io}
    IMAGE_REGISTRY=${FRAUDSTREAM_IMAGE_REGISTRY:?FRAUDSTREAM_IMAGE_REGISTRY is not set: the Artifact Registry repository URL}
    ;;
  *)
    echo "FRAUDSTREAM_CLUSTER must be kind or gke, not $FRAUDSTREAM_CLUSTER" >&2
    return 1 2>/dev/null || exit 1
    ;;
esac
export FRAUDSTREAM_CLUSTER CONTEXT DOMAIN IMAGE_REGISTRY

render() { sed "s/fraudstream\.localhost/$DOMAIN/g" "$1"; }

image() { echo "${IMAGE_REGISTRY:+$IMAGE_REGISTRY/}$1"; }

on_gke() { if [ "$FRAUDSTREAM_CLUSTER" = gke ]; then echo "$@"; fi; }

with_gke_requests() {
  if [ "$FRAUDSTREAM_CLUSTER" != gke ]; then cat; return; fi
  _patched=$(mktemp -d)
  cat > "$_patched/manifest.yaml"
  cp "$1" "$_patched/requests.yaml"
  printf 'resources:\n- manifest.yaml\npatches:\n- path: requests.yaml\n' > "$_patched/kustomization.yaml"
  kubectl kustomize "$_patched" && rm -rf "$_patched"
}
