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
