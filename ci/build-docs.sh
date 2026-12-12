#!/bin/sh
# Builds the user guide in documentation/ into target/docs/index.html,
# with the stylesheet and script of the table of contents next to it,
# as the Go and .NET clients do (ADR 0039). Any Asciidoctor warning,
# such as a broken include or reference, fails the build.
#
# With --zip, it also builds the API reference into target/docs/api and
# packages both as target/docs.zip, which each release attaches.
#
# Usage: ci/build-docs.sh [--zip]
set -eu

root="$(cd "$(dirname "$0")/.." && pwd)"
out="$root/target/docs"

rm -rf "$out"
mkdir -p "$out"
asciidoctor --failure-level WARN -o "$out/index.html" "$root/documentation/index.adoc"
cp -r "$root/documentation/css" "$root/documentation/js" "$out/"

if [ "${1:-}" = "--zip" ]; then
    cargo doc --manifest-path "$root/Cargo.toml" -p hotrod-protocol --no-deps
    mkdir -p "$out/api"
    cp -r "$root/target/doc/." "$out/api/"
    rm -f "$root/target/docs.zip"
    (cd "$out" && zip -qr "$root/target/docs.zip" .)
    echo "Documentation packaged in $root/target/docs.zip"
else
    echo "Documentation built in $out"
fi
