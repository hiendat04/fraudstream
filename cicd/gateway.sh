# Use the configured gateway address and CA while verifying the requested host.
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
