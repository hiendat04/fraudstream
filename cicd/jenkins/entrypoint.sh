#!/usr/bin/env bash
# Trust Vault's CA, then start Jenkins as usual.
# Jenkins reads its credentials from Vault over HTTPS, and Vault's cert comes from its own CA.
set -euo pipefail
truststore=/var/jenkins_home/cacerts
cp "$JAVA_HOME/lib/security/cacerts" "$truststore"
keytool -importcert -noprompt -keystore "$truststore" -storepass changeit \
  -alias fraudstream-vault -file /run/vault-ca.crt >/dev/null
exec /usr/bin/tini -- /usr/local/bin/jenkins.sh "$@"
