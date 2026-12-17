#!/usr/bin/env bash
# Stops the servers started by setup.sh. Leaves generated/ in place so a
# repeated run does not need to regenerate the CA and keystore; pass
# --clean to remove it too.

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ../lib.sh

rm_containers infinispan-tls-test infinispan-tls-external-test

if [ "${1:-}" = "--clean" ]; then
  rm -rf generated
fi
