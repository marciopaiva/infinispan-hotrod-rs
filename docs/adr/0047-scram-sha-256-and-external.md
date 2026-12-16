# ADR 0047: SASL SCRAM-SHA-256 and EXTERNAL

## Status

Accepted on 2026-12-16.

## Context

The protocol documentation being rewritten upstream
(infinispan/infinispan#18847) says that clients should implement at
least two SASL mechanisms: SCRAM-SHA-256 and EXTERNAL. This crate has
neither. It has PLAIN, SCRAM-SHA-512, DIGEST-SHA-256 and OAUTHBEARER
(ADR 0002).

The gap has a practical cost in two cases:

* A server whose mechanism list names only SCRAM-SHA-256, which is the
  Java client's default, refuses this client.
* A server with a trust store realm offers only EXTERNAL. This client
  can present a TLS client certificate (`TlsConfig::client_identity`),
  but it cannot then authenticate with it.

What the two mechanisms do was checked against Infinispan 15.1 and 16.3:

* The stock server image offers SCRAM-SHA-512, SCRAM-SHA-384 and
  SCRAM-SHA-256, in that order, on both versions.
* EXTERNAL is one round. The client sends `Auth` with the mechanism name
  and an empty response, and the server answers with the exchange
  complete and no challenge. Operations work from then on.
* Sending the certificate's own name as the authorization identity is
  refused with `ELY05014`.
* A missing or untrusted client certificate fails in the TLS handshake,
  before any SASL message.

## Decision

**SCRAM-SHA-256.** `scram.rs` keeps one state machine and takes the hash
as a private parameter. The nonce check, the iteration ceiling and the
check of the server's signature apply to both hashes. The `sha2` crate
already provides SHA-256, so no dependency is added.

**EXTERNAL.** A new single-round mechanism with an empty response. It
takes no authorization identity: the server takes the user from the
certificate.

**API.** One method per mechanism, as ADR 0002 decided:

| | SCRAM-SHA-256 | EXTERNAL |
| --- | --- | --- |
| `ClientBuilder` | `scram_sha256(username, password)` | `external()` |
| `HotRodClient` | `authenticate_scram_sha256` | `authenticate_external` |
| One cluster (ADR 0021) | `authenticate_scram_sha256_for_cluster` | `authenticate_external_for_cluster` |
| `HotRodConnection` | `authenticate_scram_sha256` | `authenticate_external` |
| `sasl_mechanism` in a URI | `SCRAM-SHA-256` | `EXTERNAL` |

**The default does not change.** A URI with a user name and no mechanism
still uses SCRAM-SHA-512. It is the stronger of the two and the first one
the server offers, and changing it could lock out a client whose server
lists only SCRAM-SHA-512.

**No automatic choice.** The client uses the mechanism it was told to use
and fails if the server does not offer it. Falling back to another one
would let whoever controls the server's list pick the weakest.

**EXTERNAL without a client certificate fails early.** The builder and
`HotRodClient` return `Error::InvalidTlsMaterial` when the TLS settings
have no `client_identity`, instead of a server error that does not name
the cause. In a URI, EXTERNAL needs `hotrods`, `client_cert` and
`client_key`, and refuses a user name or a token.

**PHP.** The extension passes a URI to this crate's parser, so both
mechanisms work in a URI as soon as it is built with the new release. The
`sasl_mechanism` option also accepts `SCRAM-SHA-256`. EXTERNAL is only
available through the URI for now: `tls.cert_file` and `tls.key_file`
could carry the certificate, but accepting EXTERNAL without `username`
and `password` changes the rules of the options array, which is a
separate decision.

**Tests.** SCRAM-SHA-256 gets the RFC 7677 test vector and a live test on
the single node fixture. EXTERNAL gets a second server in
`ci/infinispan-tls` with a trust store realm, and `tls_` tests for a
trusted certificate and for one the server does not trust.

## Alternatives considered

* **A hash parameter on `scram`.** It would break the existing signature
  for a choice most callers never make.
* **SCRAM-SHA-256 as the default, like the Java client.** Closer to Java,
  but weaker, and a change in behavior for current users.
* **SCRAM-SHA-384 as well.** The server supports it, but nothing requires
  it and no one has asked for it. The private hash parameter makes it a
  small change later.

## Consequences

* The change is additive under ADR 0027, so it can ship in a patch
  release.
* GSSAPI stays deferred, as in ADR 0002.
* The README feature matrix and the security and connecting guides list
  the two mechanisms.
