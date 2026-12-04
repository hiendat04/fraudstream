path "secret/data/platform/minio" {
  capabilities = ["read"]
}

path "secret/data/platform/gateway" {
  capabilities = ["read"]
}

path "secret/data/ci/github" {
  capabilities = ["read"]
}

path "secret/data/ci/github-webhook" {
  capabilities = ["read"]
}
