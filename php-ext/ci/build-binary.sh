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
# -alpine (musl) ones. The glibc builds link against glibc 2.28, not the
# image's 2.36, so that they load on RHEL 8 and newer (ADR 0036). On
# macOS (ADR 0035), run it from the repository root with PHP, its
# headers and Rust already installed.
set -eu

# The oldest glibc the Linux binaries load on, and the zig that links
# them against it.
glibc_floor=2.28
zig_version=0.17.1

case "$(uname -m)" in
    x86_64) arch=x86_64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac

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
    apt-get install -y -qq --no-install-recommends curl ca-certificates build-essential clang libclang-dev zip python3-pip >/dev/null
    # Only the links go through zig, which resolves glibc symbols against
    # the versions the floor has. bindgen and the C compiler stay the
    # image's: cargo-zigbuild hands bindgen zig's headers, and this
    # libclang crashes on them. Rust passes an erratum workaround for
    # Cortex-A53 to every arm64 link, which zig's linker does not know,
    # so the wrapper drops it, as cargo-zigbuild does.
    pip3 install -q --break-system-packages "ziglang==$zig_version"
    case $arch in
        x86_64) zig_target=x86_64-linux-gnu triple=X86_64_UNKNOWN_LINUX_GNU ;;
        arm64) zig_target=aarch64-linux-gnu triple=AARCH64_UNKNOWN_LINUX_GNU ;;
    esac
    cat > /usr/local/bin/zig-cc-glibc <<EOF
#!/bin/sh
for arg do
    shift
    [ "\$arg" = -Wl,--fix-cortex-a53-843419 ] || set -- "\$@" "\$arg"
done
exec python3 -m ziglang cc -target $zig_target.$glibc_floor "\$@"
EOF
    chmod +x /usr/local/bin/zig-cc-glibc
    export "CARGO_TARGET_${triple}_LINKER=zig-cc-glibc"
fi

if ! command -v cargo >/dev/null 2>&1; then
    curl -sSf https://sh.rustup.rs | sh -s -- -y -q --profile minimal --default-toolchain stable
    . "$HOME/.cargo/env"
fi

cargo build -p infinispan --release

if [ "$os" = linux ] && [ "$libc" = glibc ]; then
    newest=$(objdump -T "$so" | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -uV | tail -n1)
    if [ "$(printf '%s\n%s\n' "$newest" "$glibc_floor" | sort -V | tail -n1)" != "$glibc_floor" ]; then
        echo "the binary needs glibc $newest, newer than the floor $glibc_floor" >&2
        exit 1
    fi
    echo "newest glibc symbol: $newest (floor $glibc_floor)"
fi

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
ts=$(php -r 'echo PHP_ZTS ? "zts" : "nts";')

name="php_infinispan-${version}_php${php_version}-${arch}-${os}-${libc}-${ts}.zip"
mkdir -p dist work
cp "$so" work/infinispan.so
strip $strip_flags work/infinispan.so 2>/dev/null || true
(cd work && zip -q "../dist/$name" infinispan.so)
rm -rf work
echo "built dist/$name ($(du -h "dist/$name" | cut -f1))"
