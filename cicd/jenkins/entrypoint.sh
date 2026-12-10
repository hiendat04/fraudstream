#!/usr/bin/env bash
# Trust Vault's CA before Jenkins requests credentials over HTTPS.
set -euo pipefail
truststore=/var/jenkins_home/cacerts
cp "$JAVA_HOME/lib/security/cacerts" "$truststore"
keytool -importcert -noprompt -keystore "$truststore" -storepass changeit \
  -alias fraudstream-vault -file /run/vault-ca.crt >/dev/null
exec /usr/bin/tini -- /usr/local/bin/jenkins.sh "$@"
