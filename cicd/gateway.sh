# Sourced by scripts that call an API through the gateway.
# gateway_curl: curl that trusts the local CA and always connects to NGINX, so the cert is checked against the real host.
#   GATEWAY_ADDRESS  where NGINX listens: the kind node from Jenkins, 127.0.0.1 locally, the gateway IP on gke
#   GATEWAY_CA       the local CA cert; read from the cluster when unset
. k8s/cluster.sh
if [ "$FRAUDSTREAM_CLUSTER" = gke ]; then
  gateway_address=${GATEWAY_ADDRESS:-${DOMAIN%.sslip.io}}
else
  gateway_address=${GATEWAY_ADDRESS:-fraudstream-control-plane}
fi
gateway_ca=${GATEWAY_CA:-}
if [ -z "$gateway_ca" ]; then
  gateway_ca=$(mktemp)
  kubectl -n cert-manager get secret local-ca -o jsonpath='{.data.ca\.crt}' | base64 -d > "$gateway_ca"
fi

gateway_curl() {
  curl --connect-to "::$gateway_address:" --cacert "$gateway_ca" "$@"
}
