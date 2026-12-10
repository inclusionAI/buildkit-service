#!/usr/bin/env bash
# Conformance check for tag-only unlink in a disposable unauthenticated registry.
set -euo pipefail
registry=${REGISTRY_TEST_URL:?set REGISTRY_TEST_URL to a disposable registry}
repo="$registry/v2/lifecycle-test/run-$(date +%s)-$$/manifests"
media=application/vnd.oci.image.index.v1+json
index='{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}'
put() { curl -fsS -X PUT -H "Content-Type: $media" --data-binary "$index" "$repo/$1"; }
get() { curl -fsS -H "Accept: $media" "$repo/$1"; }
for tag in durable-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1-oci final; do
    put "$tag"
done
digest=sha256:$(printf '%s' "$index" | openssl dgst -sha256 | awk '{print $NF}')
attempt=durable-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1-oci
[[ $(get "$attempt") == "$index" && $(get final) == "$index" ]]
curl -fsS -X DELETE "$repo/$attempt"
[[ $(curl -sS -o /dev/null -w '%{http_code}' "$repo/$attempt") == 404 ]]
[[ $(get final) == "$index" && $(get "$digest") == "$index" ]]
