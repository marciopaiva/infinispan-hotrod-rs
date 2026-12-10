#!/bin/sh
# Builds the extension, checks that PHP loads it, and packages it the
# way PIE's pre-packaged-binary method looks for it
# (docs/adr/0031-php-extension-design.md, decision 6):
#
#   dist/php_infinispan-{version}_php{X.Y}-{arch}-{os}-{libc}-{nts|zts}.zip
#
# with infinispan.so at the root of the archive. The PHP it runs with
# decides the last part: a thread-safe build gets -zts (ADR 0034).
#
# On Linux, run it from the repository root, as root, in a
# php:X.Y-cli-bookworm or php:X.Y-zts-bookworm (glibc) container, or the
# -alpine (musl) ones. On macOS (ADR 0035), run it from the repository
# root with PHP, its headers and Rust already installed.
set -eu

os=linux
so=target/release/libinfinispan.so
strip_flags=
if [ "$(uname -s)" = Darwin ]; then
    # PIE calls the macOS C library bsdlibc. The deployment target lets
    # the binary load on macOS 12 and newer, not only on the build
    # machine's version. A plain strip would drop the global symbols
    # PHP looks up; -x drops only the local ones.
    os=darwin
    libc=bsdlibc
    so=target/release/libinfinispan.dylib
    strip_flags=-x
    export MACOSX_DEPLOYMENT_TARGET=12.0
elif command -v apk >/dev/null 2>&1; then
    libc=musl
    apk add --no-cache curl build-base clang-dev zip >/dev/null
    # A cdylib cannot link the C runtime statically on musl, so Rust links
    # its unwinder from libgcc_s.so.1, which a plain php:alpine image does
    # not have. A directory searched first, where libgcc_s.a holds the
    # static unwinder (libgcc_eh.a) and the libgcc helpers it calls (on
    # arm64, the outline atomics), makes that -lgcc_s static.
    static_gcc=/tmp/static-gcc
    mkdir -p "$static_gcc/objects"
    (
        cd "$static_gcc/objects"
        ar x "$(gcc -print-file-name=libgcc.a)"
        ar x "$(gcc -print-file-name=libgcc_eh.a)"
        ar rcs ../libgcc_s.a ./*.o
    )
    export RUSTFLAGS="-C target-feature=-crt-static -L native=$static_gcc"
else
    libc=glibc
    apt-get update -qq
    apt-get install -y -qq --no-install-recommends curl ca-certificates build-essential clang libclang-dev zip >/dev/null
fi

if ! command -v cargo >/dev/null 2>&1; then
    curl -sSf https://sh.rustup.rs | sh -s -- -y -q --profile minimal --default-toolchain stable
    . "$HOME/.cargo/env"
fi

cargo build -p infinispan --release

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
ts=$(php -r 'echo PHP_ZTS ? "zts" : "nts";')

name="php_infinispan-${version}_php${php_version}-${arch}-${os}-${libc}-${ts}.zip"
mkdir -p dist work
cp "$so" work/infinispan.so
strip $strip_flags work/infinispan.so 2>/dev/null || true
(cd work && zip -q "../dist/$name" infinispan.so)
rm -rf work
echo "built dist/$name ($(du -h "dist/$name" | cut -f1))"
