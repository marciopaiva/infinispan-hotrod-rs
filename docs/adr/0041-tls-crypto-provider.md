# ADR 0041: aws-lc-rs as the TLS crypto provider

## Status

Proposed on 2026-12-12.

## Context

ADR 0004 chose `rustls` for TLS, to avoid linking a system library
such as OpenSSL. `rustls` does its cryptography through a provider, and
this crate has used `ring` since TLS support landed (#46), with the
`ring` features of `rustls` and `tokio-rustls`.

`rustls` has since moved away from `ring`:

* 0.23.48 deprecated `rustls::crypto::ring::default_provider`, because
  `ring` has no post-quantum key exchange.
* 0.23.49 deprecated `ClientConfig::builder` and the other builders
  that look up a process-wide default provider. #237 passed the
  provider explicitly, and allowed the `ring` deprecation in one
  function, `tls::crypto_provider`, until this decision.
* The default features of `rustls` are now `aws_lc_rs` and
  `prefer-post-quantum`. With them, a client offers the
  X25519MLKEM768 hybrid key exchange first and falls back to X25519
  when the server does not take it.

`aws-lc-rs` wraps AWS-LC, a C and assembly library that `aws-lc-sys`
builds from source. `ring` also builds C and assembly, from BoringSSL,
so both need a C compiler and neither needs a system library. AWS-LC is
a larger build.

Draft PR #241 switched to `aws-lc-rs` and ran the whole CI on it:

* Every job passed: the Rust tests, the TLS live tests against real
  servers, the MSRV job (Rust 1.88), and the 40 builds of the PHP
  extension, including the glibc ones linked with `zig` against glibc
  2.28 (ADR 0036), musl, arm64 and macOS. No job needed `cmake`.
* The build times of the PHP binaries stayed within the usual spread
  between runs.
* The stripped extension on x86_64 glibc grew from 5.6 MB to 7.7 MB.

The post-quantum key exchange needs the server to offer the hybrid
group too. The JDK adds it in JDK 27 (JEP 527). The `infinispan/server`
images run JDK 21 (15.1) and JDK 25 (16.0 and 16.3), so against them
the client negotiates X25519 with either provider.

### Alternatives

Surveyed on crates.io and in the rustls documentation on 2026-12-12:

| Provider | Builds | Post-quantum | State |
| --- | --- | --- | --- |
| `ring` (today) | C and assembly, bundled | no | security-only maintenance by the rustls team since 2025 (RUSTSEC-2025-0007 was withdrawn for that reason); `rustls` 0.24 moves it to its own crate, `rustls-ring` |
| `aws-lc-rs` | C and assembly, bundled | yes | the `rustls` default; maintained by AWS; moves to `rustls-aws-lc-rs` in 0.24 |
| `rustls-graviola` | Rust and assembly only, no C | yes, X25519MLKEM768 | by the author of `rustls`, 0.4.6; its README asks for caution, as the project is new; x86_64 and aarch64 only, with CPU features such as AVX2, ADX and BMI2 required; needs Rust 1.89 |
| `rustls-rustcrypto` | pure Rust | no stable release | 0.1.0-pre.0, labelled experimental |
| `rustls-openssl`, `rustls-symcrypt`, `rustls-mbedcrypto-provider`, `boring-rustls-provider` | link OpenSSL, SymCrypt, Mbed TLS or BoringSSL | varies | each brings a C library of its own, the dependency ADR 0004 chose `rustls` to avoid |

`ring` could stay: it is maintained for security fixes and `rustls`
keeps a provider for it. But it gets no new algorithms, and the
deprecation signals where `rustls` is going.

`rustls-graviola` is the closest fit to the reason ADR 0004 picked
`rustls`, since it needs no C at all, and it has the hybrid key
exchange. It is too young to be the only provider of a client that
ships prebuilt binaries for servers whose CPUs nobody here controls:
its README lists ADX and BMI2, among others, as required on x86_64,
which an older machine or virtual CPU may not offer. It also raises
the minimum Rust version. It is
worth revisiting once it is mature.

## Decision

1. **Use `aws-lc-rs`, with `prefer-post-quantum`.** `rustls` gets the
   features `aws_lc_rs`, `prefer-post-quantum`, `std`, `tls12` and
   `logging`; `tokio-rustls` gets `aws_lc_rs` and `tls12`.
   `tls::crypto_provider` returns `rustls::crypto::aws_lc_rs::default_provider()`
   and the `#[allow(deprecated)]` goes. A server on JDK 27 or later
   then gets the hybrid key exchange without a client release.

2. **No cargo feature to choose the provider.** A choice would add a
   public feature, and two configurations for CI to build and test,
   for a library whose users do not pick TLS internals today. The Java
   client takes its provider from the JVM without asking either.

3. **No FIPS mode for now.** `aws-lc-rs` makes one possible, through a
   FIPS-validated build of AWS-LC. It needs its own build requirements
   and nobody has asked for it. It can come later as a feature,
   through its own decision.

4. **Released as `hotrod-protocol` 0.11.0 and extension 0.7.2.** The
   public API does not change, but the crate builds a different C
   library, which can matter on a platform AWS-LC does not support;
   a minor version makes that visible. The PHP API does not change, so
   the extension takes a patch version, and the framework packages,
   which accept `^0.7`, need no release.

## Consequences

* The extension binaries grow by about 2 MB each.
* A platform that `aws-lc-sys` cannot build for without `cmake` or
  NASM, such as some less common targets, needs those tools. Every
  target this project builds was checked in #241.
* The crate description, "Pure Rust client", still holds: it is about
  the protocol client, not wrapping a C or C++ Hot Rod client. Both
  providers already compiled C.
* #241 becomes the implementation once this record is accepted.
