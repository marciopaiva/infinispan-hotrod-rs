#!/usr/bin/env bash
# Starts a real Infinispan server with TLS enabled, for the tls_* tests in
# hotrod-protocol/tests/live_server.rs. Also runs as the tls-test job in
# ci.yml on every push to main and every PR (issue #83); run it by hand
# the same way for local iteration, then run teardown.sh.
#
# A second server, on port 21223, offers only SASL EXTERNAL: it knows its
# users by the client certificates in its trust store
# (docs/adr/0047-scram-sha-256-and-external.md).
#
# Usage:
#   ci/infinispan-tls/setup.sh
#   cargo test --test live_server tls_ -- --ignored
#   ci/infinispan-tls/teardown.sh

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ../lib.sh

mkdir -p generated
cd generated

if [ ! -f ca-cert.pem ]; then
  openssl genrsa -out ca-key.pem 2048
  openssl req -x509 -new -nodes -key ca-key.pem -sha256 -days 3650 \
    -out ca-cert.pem -subj "/CN=hotrod-test-ca"
fi

if [ ! -f keystore.p12 ]; then
  openssl genrsa -out server-key.pem 2048
  openssl req -new -key server-key.pem -out server.csr -subj "/CN=localhost"
  printf 'subjectAltName = DNS:localhost,IP:127.0.0.1\n' > server-ext.cnf
  openssl x509 -req -in server.csr -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial \
    -out server-cert.pem -days 3650 -sha256 -extfile server-ext.cnf
  openssl pkcs12 -export -in server-cert.pem -inkey server-key.pem \
    -certfile ca-cert.pem -name server -out keystore.p12 -passout pass:secret123
  chmod 644 keystore.p12
fi

# Two client certificates from the same CA. Only `client` goes into the
# trust store of the EXTERNAL server, so `stranger` must be refused.
if [ ! -f truststore.p12 ]; then
  printf 'extendedKeyUsage = clientAuth\n' > client-ext.cnf
  for name in client stranger; do
    openssl genrsa -out "$name-key.pem" 2048
    openssl req -new -key "$name-key.pem" -out "$name.csr" -subj "/CN=$name"
    openssl x509 -req -in "$name.csr" -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial \
      -out "$name-cert.pem" -days 3650 -sha256 -extfile client-ext.cnf
  done
  keytool -importcert -noprompt -alias client -file client-cert.pem \
    -keystore truststore.tmp -storetype PKCS12 -storepass secret123
  chmod 644 truststore.tmp
  mv truststore.tmp truststore.p12
fi

cd ..

rm_containers infinispan-tls-test infinispan-tls-external-test
docker run -d --name infinispan-tls-test \
  -p 21222:11222 \
  -e USER=unused \
  -e PASS=unused-but-required \
  -v "$PWD/infinispan.xml:/opt/infinispan/server/conf/infinispan.xml:ro" \
  -v "$PWD/users.properties:/opt/infinispan/server/conf/users.properties:ro" \
  -v "$PWD/groups.properties:/opt/infinispan/server/conf/groups.properties:ro" \
  -v "$PWD/generated/keystore.p12:/opt/infinispan/server/conf/keystore.p12:ro" \
  infinispan/server:15.1

docker run -d --name infinispan-tls-external-test \
  -p 21223:11222 \
  -e USER=unused \
  -e PASS=unused-but-required \
  -v "$PWD/infinispan-external.xml:/opt/infinispan/server/conf/infinispan.xml:ro" \
  -v "$PWD/generated/keystore.p12:/opt/infinispan/server/conf/keystore.p12:ro" \
  -v "$PWD/generated/truststore.p12:/opt/infinispan/server/conf/truststore.p12:ro" \
  infinispan/server:15.1

wait_for_infinispan infinispan-tls-test
wait_for_infinispan infinispan-tls-external-test
echo "Infinispan is up on 127.0.0.1:21222, CA cert at $PWD/generated/ca-cert.pem"
echo "Infinispan with SASL EXTERNAL is up on 127.0.0.1:21223"
