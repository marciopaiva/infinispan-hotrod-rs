#!/usr/bin/env bash
# Round trip with the Java client (docs/adr/0043-protostream-interop.md):
# Java writes, this crate reads and queries what Java wrote, this crate
# writes, Java reads and queries what this crate wrote. Each step fails
# the run on any mismatch.
#
# Expects a server from ci/infinispan/setup.sh on INFINISPAN_ADDR, and
# Java 17 and Maven on PATH.
set -euo pipefail

cd "$(dirname "$0")/../.."
addr="${INFINISPAN_ADDR:-127.0.0.1:11222}"
java_harness() {
  mvn -q -B -f ci/interop/java/pom.xml exec:java -Dexec.args="$1 $addr"
}

echo "== Build the Java harness"
mvn -q -B -f ci/interop/java/pom.xml compile
echo "== Java writes"
java_harness write
echo "== Rust reads what Java wrote"
cargo test --test live_server -- --ignored --exact interop_reads_and_queries_what_the_java_client_wrote
echo "== Rust writes"
cargo test --test live_server -- --ignored --exact interop_writes_what_the_java_client_reads
echo "== Java reads what Rust wrote"
java_harness read
