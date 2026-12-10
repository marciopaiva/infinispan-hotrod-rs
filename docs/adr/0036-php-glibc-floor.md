# ADR 0036: A lower glibc floor for the Linux binaries

## Status

Proposed. Waiting for the maintainer's decision on decision 1.

## Context

ADR 0031 builds the glibc binaries in the official Debian 12 `php`
images and documents a floor of glibc 2.36. Red Hat Data Grid, which
this project names next to Infinispan, runs mostly on RHEL and its
rebuilds. If the binary does not load there, users have to build it
from source, and PIE cannot do that for this extension (ADR 0031,
decision 6).

A spike on 2026-12-10 measured the current binaries and tried a lower
floor:

* **The real floor today is 2.34, not 2.36.** The 0.6.2 binary
  (PHP 8.4, x86_64, NTS) asks for nothing newer than `GLIBC_2.34`: the
  pthread functions glibc moved into libc in 2.34, `dlsym`, `fstat64`
  (2.33) and `gettid` (2.30). It loads and connects on UBI 9 with Red
  Hat's own PHP 8.2 (glibc 2.34). So RHEL 9 and its rebuilds, Amazon
  Linux 2023 (2.34) and Ubuntu 22.04 (2.35) work today, although the
  README says they do not.
* **What is left out:** RHEL 8 and its rebuilds (2.28), which Red Hat
  supports until 2029 and which ships PHP 8.2 in AppStream, and
  Debian 11 (2.31). On Rocky Linux 8 with PHP 8.4 from Remi, the 0.6.2
  binary fails with "`GLIBC_2.32` not found".
* **A 2.28 build works.** In the same Debian 12 image, plain `cargo
  build` with `zig cc -target x86_64-linux-gnu.2.28` as the linker, and
  nothing else changed, gives a binary whose newest symbol is
  `GLIBC_2.28`. It loads on Debian 12 and on Rocky Linux 8. On Rocky 8
  the whole `.phpt` suite passes against Infinispan 15.1: 20 of 20,
  live tests included. It needs no `libgcc_s`.
* **`cargo-zigbuild` does not work here.** It hands bindgen the zig
  headers, and the image's libclang crashes on them while parsing PHP's
  headers. Using zig only as the linker avoids that: bindgen and the C
  compiler stay those of the image, and only the link resolves symbols
  against glibc 2.28.

PIE names a Linux binary after the libc family only (`linux-glibc`),
not its version, so one binary per PHP version, CPU and thread-safety
mode serves every glibc it loads on. A lower floor changes no asset
name.

## Decisions to make

### 1. How to build for an older glibc

**Recommended: zig as the linker, in the current images.**
`build-binary.sh` installs zig (the `ziglang` package from PyPI, with
its version pinned) on glibc builds, and sets
`CARGO_TARGET_<triple>_LINKER` to a wrapper that runs
`zig cc -target <arch>-linux-gnu.2.28`. Everything else stays as it is:
the official `php` images, their PHP headers, bindgen, and the release
workflow.

* *For:* the smallest change; one more build tool, not a runtime
  dependency; the floor is one number in one script.
* *Against:* the C parts (ext-php-rs's `wrapper.c`, ring) still compile
  against glibc 2.36 headers. A header that inlined something only newer
  glibc has would fail at link time, not at run time, so CI would catch
  it, but it is a new way for a build to break. Zig becomes part of the
  release toolchain.

**Alternative: build in an EL8 image.** Build in AlmaLinux 8 (or the
`manylinux_2_28` image) with PHP's headers from Remi, so compiler,
headers and libc are all 2.28.

* *For:* nothing newer than the target is ever involved.
* *Against:* the PHP headers come from Remi instead of php.net's
  images, ZTS needs Remi's `zts-php-config`, and there are 16 more
  image variants to keep working. Both builds give the same binary
  interface, since PHP's ABI is fixed by its version, thread-safety mode
  and debug flag.

**Alternative: fix the docs only.** Document 2.34, which the binaries
already meet, and leave RHEL 8 to a source build.

### 2. Which floor

**Recommended: 2.28.** It covers RHEL 8, the oldest platform still in
wide use that has PHP 8.2 or newer. Older systems (RHEL 7, Ubuntu
20.04) have no supported PHP 8.2 from their vendors.

### 3. Testing

**Recommended:** the binaries workflow and the infinispan-php Install
workflow add load tests on the platforms the floor exists for:
`rockylinux:8` with PHP from Remi (8.2 to 8.5), and Red Hat's
`ubi9/php-82` and `ubi8/php-82` images. Each loads the packaged binary
and opens a client, as the Debian and Alpine checks do. The live suite
stays on Debian.

### 4. arm64

The spike built x86_64 only. Zig targets `aarch64-linux-gnu.2.28` the
same way. Step 1 of the implementation builds and load-tests it on
`rockylinux:8` for arm64 before the release changes.

## Consequences

If decision 1 is taken as recommended:

* The glibc binaries load on RHEL 8 and 9, their rebuilds, Amazon
  Linux 2023, Debian 11 and 12, and Ubuntu 22.04 and newer. The READMEs
  say glibc 2.28 or newer.
* The release toolchain gains zig, pinned, used only to link the glibc
  builds. musl and macOS builds do not change.
* Whatever the decision, the READMEs stop saying 2.36: the binaries
  already need only 2.34.
