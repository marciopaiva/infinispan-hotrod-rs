# ADR 0035: macOS binaries for the PHP extension

## Status

Accepted. The maintainer approved decisions 1 to 3 as recommended:
arm64 and x86_64, NTS only, and a load test without a server in CI
(#188, part of the plan in #185).

## Context

ADR 0031, decision 5, put Linux first and left macOS "when there is
demand". Many PHP developers work on a Mac, with Homebrew, Herd or
Valet. With no binary, PIE cannot install the extension there: the
extension has no `config.m4`, so PIE cannot build it from source
(ADR 0031, decision 6), and a manual build needs Rust, `clang` and the
PHP headers. Most people will stop before that.

Five facts shape the decisions:

* PIE names a macOS binary
  `php_{ext}-{version}_php{X.Y}-{arch}-darwin-bsdlibc-{nts|zts}.zip`.
  It reports `bsdlibc` when it finds `otool`, which comes with the Xcode
  Command Line Tools. Without them it reports `glibc` and finds no
  binary.
* A PHP extension on macOS leaves PHP's symbols undefined until PHP
  loads it. The linker refuses that unless it gets
  `-undefined dynamic_lookup`. `ext-php-rs` does not pass it for a
  dependent crate; it sets it only in its own `.cargo/config.toml`.
* GitHub retired the `macos-13` runner, the last Intel one with that
  name. Intel builds now run on `macos-15-intel`, which GitHub keeps
  until August 2027. Apple Silicon builds run on `macos-15`; `macos-14`
  is retired too.
* The TLS stack is rustls with ring and the system's root certificates
  through `rustls-native-certs`. All of it works on macOS; no new
  dependency is needed.
* Herd's PHP is a static build. It loads a dynamic extension only if
  that extension was built against the same PHP version, and it cannot
  be installed on a CI runner, so CI cannot test it.

## Decisions

### 1. Architectures

**Decided:** arm64 and x86_64, for PHP 8.2 to 8.5: eight binaries per
release, next to the 32 for Linux.

Every Mac sold since 2023 is Apple Silicon, but Intel Macs are still in
use, and the x86_64 builds cost one row of the build matrix. When
GitHub retires `macos-15-intel`, the x86_64 builds either move to a
cross build on an arm64 runner or stop, and that is recorded here.

*Alternative:* arm64 only. One fewer runner type, and Intel users would
build from source.

### 2. Thread safety

**Decided:** NTS only.

Homebrew, Herd and `shivammathur/setup-php` all ship NTS PHP. FrankenPHP
is the reason for ZTS (ADR 0034), and on a Mac it runs in Docker, which
means Linux, where the ZTS binaries already exist. A ZTS macOS build
waits until someone asks for one.

### 3. Build and test

**Decided:**

* `php-ext/build.rs` passes `-undefined dynamic_lookup` to the linker on
  macOS only. A `.cargo/config.toml` under `php-ext` would not do: cargo
  reads it from the directory it runs in, and the builds run from the
  repository root. Linux builds are unchanged.
* `MACOSX_DEPLOYMENT_TARGET` is set to 12.0 for the release builds, so a
  binary loads on macOS 12 and newer, not only on the runner's version.
* Cargo names the library `libinfinispan.dylib`. The archive holds it as
  `infinispan.so`, the name PHP and PIE use for extensions on every Unix.
* In this repository, the binaries workflow builds the extension on
  each macOS runner, runs the unit tests and the `.phpt` tests that need
  no server, and loads the packaged file. The live tests stay on Linux: the code is the same, and the
  Linux jobs cover behavior. This also avoids running a container on the
  macOS runners, which have no Docker.
* In `marciopaiva/infinispan-php`, the release workflow builds the eight
  binaries with PHP from `shivammathur/setup-php`, the Install workflow
  runs `pie install` on both runners, and `composer.json` adds `darwin`
  to `os-families`.

Herd is documented as expected to work and not tested in CI, until
someone confirms it on a real Mac.

## Consequences

* `pie install marciopaiva/infinispan-php` works on a Mac with the Xcode
  Command Line Tools, for PHP 8.2 to 8.5 from Homebrew or `setup-php`.
  The README says the Command Line Tools are required.
* Each release builds 40 binaries instead of 32, and the release takes
  macOS runner time, which costs more than Linux time on private
  repositories. Both repositories are public, so it is free here.
* A change that breaks the macOS build shows up in this repository's CI,
  before a release.
* Windows stays out of scope (ADR 0031).
