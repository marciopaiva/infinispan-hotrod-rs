#!/bin/sh
# Builds the extension inside an official `php` Docker image, checks that
# PHP loads it, and packages it the way PIE's pre-packaged-binary method
# looks for it (docs/adr/0031-php-extension-design.md, decision 6):
#
#   dist/php_infinispan-{version}_php{X.Y}-{arch}-linux-{libc}-nts.zip
#
# with infinispan.so at the root of the archive.
#
# Run from the repository root, as root, in a php:X.Y-cli-bookworm (glibc)
# or php:X.Y-cli-alpine (musl) container.
set -eu

if command -v apk >/dev/null 2>&1; then
    libc=musl
    apk add --no-cache curl build-base clang-dev zip >/dev/null
    # A cdylib cannot link the C runtime statically on musl. libgcc, which
    # Rust needs for unwinding (and on arm64 for atomics), is linked in
    # statically instead: a plain php:alpine image has no libgcc_s.so.1.
    export RUSTFLAGS="-C target-feature=-crt-static -C link-arg=-static-libgcc"
else
    libc=glibc
    apt-get update -qq
    apt-get install -y -qq --no-install-recommends curl ca-certificates build-essential clang libclang-dev zip >/dev/null
fi

curl -sSf https://sh.rustup.rs | sh -s -- -y -q --profile minimal --default-toolchain stable
. "$HOME/.cargo/env"

cargo build -p infinispan --release

so=target/release/libinfinispan.so
php -d "extension=$PWD/$so" -r '
    if (!class_exists("Infinispan\\Client")) { fwrite(STDERR, "extension did not load\n"); exit(1); }
    try {
        new Infinispan\Client(["servers" => "127.0.0.1:1", "timeout" => 1]);
        exit(1);
    } catch (Infinispan\ConnectionException $e) {
        echo "loaded, PHP ", PHP_VERSION, ", ", PHP_OS, "\n";
    }
'

version=$(sed -n 's/^version = "\(.*\)"/\1/p' php-ext/Cargo.toml | head -n1)
php_version=$(php -r 'echo PHP_MAJOR_VERSION, ".", PHP_MINOR_VERSION;')
case "$(uname -m)" in
    x86_64) arch=x86_64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
if php -r 'exit(PHP_ZTS ? 0 : 1);'; then
    echo "thread-safe PHP builds are not supported yet" >&2
    exit 1
fi

name="php_infinispan-${version}_php${php_version}-${arch}-linux-${libc}-nts.zip"
mkdir -p dist work
cp "$so" work/infinispan.so
strip work/infinispan.so 2>/dev/null || true
(cd work && zip -q "../dist/$name" infinispan.so)
rm -rf work
echo "built dist/$name ($(du -h "dist/$name" | cut -f1))"
