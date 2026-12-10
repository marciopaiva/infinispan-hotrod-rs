# Security policy

This policy covers every package built from this repository and its
companions: the `hotrod-protocol` crate, the `infinispan` PHP extension
and its PIE package, `infinispan-psr`, `infinispan-laravel`,
`infinispan-symfony` and `laravel-rust-infinispan`.

## Reporting a vulnerability

Report it privately through GitHub:
[Report a vulnerability](https://github.com/marciopaiva/infinispan-hotrod-rs/security/advisories/new).
Please do not open a public issue for it.

Include what is affected, how to reproduce it, and the versions you
used: the crate or extension version, PHP version if it applies, and
the Infinispan server version. You will get an answer within a week.
A fix goes out as a patch release of every affected package, with a
GitHub security advisory that credits you unless you prefer otherwise.

## Supported versions

The project is pre-1.0. Fixes go into the latest release of each
package only; there are no backports to older minor versions.

## Scope

Of most interest: anything that lets a server or a man in the middle
crash the client, make it allocate without bound or read past a frame;
mistakes in TLS or SASL handling that weaken authentication; and
credentials that leak into logs, errors or `Debug` output. A
vulnerability in the Infinispan server itself belongs to the
[Infinispan project](https://github.com/infinispan/infinispan/security).
