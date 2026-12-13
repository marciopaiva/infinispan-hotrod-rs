#!/usr/bin/env bash
# Round trip with the Java client (docs/adr/0043-protostream-interop.md):
# Java writes, this crate reads and queries what Java wrote, this crate
# writes, Java reads and queries what this crate wrote. Each step fails
# the run on any mismatch.
#
# Then, when PHP_EXTENSION names a built extension (libinfinispan.so),
# the same with the PHP extension and google/protobuf (ADR 0044).
#
# Expects a server from ci/infinispan/setup.sh on INFINISPAN_ADDR, and
# Java 17 and Maven on PATH; for PHP, php and composer too.
set -euo pipefail

cd "$(dirname "$0")/../.."
addr="${INFINISPAN_ADDR:-127.0.0.1:11222}"
java_harness() {
  mvn -q -B -f ci/interop/java/pom.xml exec:java -Dexec.args="$1 $addr ${2:-}"
}

echo "== Build the Java harness"
# The CI cache keeps every plugin this script runs (its key covers this
# file), so a run with a warm cache needs no network: Maven Central
# answers GitHub's runners with HTTP 429 at times. Maven retries a
# request on its own; -ntp rather than -q keeps the cause in the log.
mvn -B -ntp -f ci/interop/java/pom.xml compile
echo "== Java writes"
java_harness write
echo "== Rust reads what Java wrote"
cargo test --test live_server -- --ignored --exact interop_reads_and_queries_what_the_java_client_wrote
echo "== Rust writes"
cargo test --test live_server -- --ignored --exact interop_writes_what_the_java_client_reads
echo "== Java reads what Rust wrote"
java_harness read

if [ -n "${PHP_EXTENSION:-}" ]; then
  php_harness() {
    php -d extension="$PHP_EXTENSION" ci/interop/php/interop.php "$1"
  }
  echo "== Install google/protobuf"
  composer install -q --no-interaction -d ci/interop/php
  echo "== PHP reads what Java wrote"
  php_harness read
  echo "== PHP writes"
  php_harness write
  echo "== Java reads what PHP wrote"
  java_harness read php
fi
