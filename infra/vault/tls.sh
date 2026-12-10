#!/usr/bin/env bash
# Issue Vault's own CA and certificate because it starts before cert-manager.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p tls
cd tls
CA_USAGE="keyUsage=critical,keyCertSign,cRLSign"

if [ -f ca.crt ] && ! openssl x509 -in ca.crt -noout -ext keyUsage 2>/dev/null | grep -q "Certificate Sign"; then
  openssl req -x509 -new -key ca.key -days 3650 -subj "/CN=FraudStream Vault CA" -addext "$CA_USAGE" -out ca.crt 2>/dev/null
  echo "re-issued: infra/vault/tls/ca.crt, with key usage"
fi
[ ! -f vault.crt ] || { echo "kept: infra/vault/tls/vault.crt exists"; exit 0; }

umask 077

openssl req -x509 -newkey rsa:4096 -nodes -days 3650 -subj "/CN=FraudStream Vault CA" -addext "$CA_USAGE" \
  -keyout ca.key -out ca.crt 2>/dev/null

openssl req -newkey rsa:2048 -nodes -subj "/CN=vault" -keyout vault.key -out vault.csr 2>/dev/null

openssl x509 -req -in vault.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 730 -out vault.crt \
  -extfile <(printf 'subjectAltName=DNS:vault,DNS:fraudstream-vault,DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n') 2>/dev/null

rm -f vault.csr ca.srl
chmod 644 ca.crt vault.crt
echo "made: infra/vault/tls/ca.crt and vault.crt"
