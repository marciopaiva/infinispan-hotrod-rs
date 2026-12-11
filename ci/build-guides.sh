#!/bin/sh
# Builds the AsciiDoc guides under documentation/ into HTML, failing on
# any warning: a broken include, a missing attribute or a bad cross
# reference fails the build instead of shipping (ADR 0039). The output
# keeps the titles/<guide>/ layout, so the links in index.adoc work.
#
# Usage: ci/build-guides.sh [output directory, default target/guides]
set -eu

out="${1:-target/guides}"
docs="$(dirname "$0")/../documentation"

asciidoctor --failure-level WARN -D "$out" "$docs/index.adoc"
for dir in "$docs"/titles/*/; do
    guide="$(basename "$dir")"
    asciidoctor --failure-level WARN -D "$out/titles/$guide" "$dir/$guide.adoc"
done
echo "Guides built in $out"
