# ADR 0029: Minimum Rust version and automated semver checks

## Status

Accepted

## Context

The crate declared no `rust-version`, so nothing told a user which
toolchain it needs, and nothing caught a dependency upgrade that raised
it. The 0.8.2 upgrade to `sha2` 0.11 did exactly that: the crate has
needed Rust 1.88 since then, without saying so.

ADR 0027 lists what counts as a breaking change to the public API, but
only review enforces it. A removed re-export or a changed signature can
slip into a patch release unnoticed.

## Decision

**Minimum Rust version.** `hotrod-protocol` declares `rust-version =
"1.88"`, the highest value among its dependencies (`sha2` 0.11). A CI
job installs that toolchain, resolves dependencies with Cargo's
MSRV-aware fallback resolver, and builds the library. The job covers
the library only: tests, `fuzz/` and `bench/` may use newer Rust.

The minimum may rise in any release, patch releases included, when a
dependency or a language feature needs it. It never rises past the
stable Rust released six months before, and every rise is listed in
the CHANGELOG. This matches what Tokio and most of the ecosystem do. A
user on an older toolchain keeps getting a release that builds, since
Cargo's resolver skips versions whose `rust-version` it cannot meet.

**Semver checks.** A CI job runs `cargo-semver-checks` against the
latest release on crates.io. It fails when the public API breaks while
`Cargo.toml` still asks for a patch release. A deliberate break goes
through the Propose step of ADR 0027 and bumps the minor version, which
the tool then accepts.

## Consequences

* The tool checks the API's shape only: removed items, changed
  signatures, new enum variants on exhaustive enums, and the like. A
  change of behavior behind an unchanged signature still needs review.
* An MSRV rise is a CHANGELOG entry and a change to the CI job's
  toolchain, in the same commit as the `rust-version` change.
* Neither job adds a dependency to the crate.
