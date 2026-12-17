#!/usr/bin/env bash
# Runs the examples of the Rust client guide (documentation/) against
# the server the guide itself starts in "Starting a Server": the image
# and version index.adoc names, a user admin with the password
# password, and a distributed cache named demo created through REST.
# The commands below are those of the guide, with the container
# detached; keep the two in step.
#
# guide_connecting only compiles: its examples connect to hosts and
# certificates that do not exist here.
#
# Usage:
#   ci/guide/run-examples.sh

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
source ci/lib.sh

attribute() {
  sed -n "s/^:$1: *//p" documentation/index.adoc
}
IMAGE="$(attribute server_image):$(attribute server_version)"

rm_containers infinispan
docker run -d --name infinispan -p 11222:11222 \
  -e USER="admin" -e PASS="password" \
  "$IMAGE"
trap 'docker rm -f infinispan >/dev/null 2>&1 || true' EXIT
wait_for_infinispan infinispan

curl --fail --silent --show-error --digest -u admin:password -X POST \
  -H "Content-Type: application/json" \
  -d '{"distributed-cache":{"mode":"SYNC"}}' \
  http://127.0.0.1:11222/rest/v2/caches/demo

for example in guide_getting_started guide_cache_operations guide_features guide_protostream guide_queries; do
  echo "== $example"
  cargo run --quiet -p hotrod-protocol --example "$example"
done
