# ADR 0037: Connecting with a `hotrod://` URI

## Status

Accepted on 2026-12-10, with each recommendation taken (#225).

## Context

The Java, Go and .NET clients can be set up from one string:

```
hotrod[s]://[user[:password]@]host[:port][,host[:port]...][?key=value&...]
```

`hotrods` turns TLS on, the port defaults to 11222, and hosts are
separated by commas. A URI fits where a single string is all there is:
an environment variable, a secret, a container's configuration. Issue
#225 asks for the same here.

The two clients differ in what the query may hold:

* Java's `HotRodURI` turns every `key=value` into the property
  `infinispan.client.hotrod.<key>`, so any of the Java client's
  properties is accepted, `sasl_mechanism`, `socket_timeout` and
  `trust_store_file_name` among them.
* Go accepts a closed list and fails on any other key: `connect_timeout`
  and `socket_timeout` (milliseconds), `tcp_no_delay`, `tcp_keep_alive`,
  `trust_store_file_name` or `trust_ca`, `key_store_file_name` or
  `client_cert`, `key_store_password` or `client_key`, `sni_host_name`
  or `sni_host`, `ssl_hostname_validation` or `verify_hostname`,
  `sasl_mechanism` and `token`. It percent-decodes the user name and
  password, and takes IPv6 addresses in brackets.

Today `hotrod-protocol` is set up with `ClientBuilder` (ADR 0030):
servers, a `TlsConfig`, one timeout for connecting and for each
operation, `max_retries`, and one of `plain`, `scram`, `digest` and
`oauthbearer`. The PHP extension takes an array of options with the
same content and rejects keys it does not know. ADR 0004 rules out any
way to turn certificate verification off.

A URI carries the password, so how it is parsed and how it shows up in
errors and logs falls under the rule that credential handling is
decided before it is built.

## Decision

### 1. Rust: `ClientBuilder::from_uri`

```rust
let client = ClientBuilder::from_uri("hotrod://app:secret@cache-1:11222,cache-2")?
    .connect()
    .await?;
```

`from_uri(&str) -> Result<ClientBuilder>` returns a builder, not a
client, so anything the URI cannot say (a `TlsConfig` built in memory,
for example) can still be set before `connect`. Parsing fails with
`Error::InvalidUri`, a new variant whose message names what is wrong
without the password.

### 2. PHP: a `uri` option

```php
new Infinispan\Client(['uri' => getenv('INFINISPAN_URI'), 'timeout' => 2]);
```

`uri` may sit next to the other options, which add what the URI
leaves out: the password, for example, so it stays out of the URI. A
setting given both ways throws `ValueError`, as every invalid option
does, so which value wins is never a question. A URI always names the
servers and decides TLS, so `servers` and `tls` always clash with it;
the credential options clash when the URI has credentials, and
`timeout` and `max_retries` when its query sets them. The Laravel and Symfony packages do not change until someone
asks for an `INFINISPAN_URI` there.

### 3. Syntax

The parser is written by hand. The `url` crate does not accept several
comma-separated hosts in one authority, and nothing else needs a
dependency.

* The scheme is `hotrod` or `hotrods`, in any case.
* The user name and password are percent-decoded, so a password may
  hold `@`, `:` or `,` as `%40`, `%3A` or `%2C`. A user name without a
  password is an error, as it is in the PHP options.
* At least one host. A host is a name, an IPv4 address or an IPv6
  address in brackets; the port defaults to 11222.
* The query is `key=value` pairs joined by `&`, values percent-decoded.
  A key given twice is an error.
* No path and no fragment.

### 4. Query keys

A closed list, as in Go, with the Java and Go names as synonyms. Any
other key is an error that names it, rather than being ignored: a
setting that silently does nothing is worse than one that fails. The
cost is that a URI written for the Java client with a key this client
has no use for, such as `tcp_no_delay`, has to drop it.

| Key | Sets |
| --- | --- |
| `sasl_mechanism` | `PLAIN`, `SCRAM-SHA-512`, `DIGEST-SHA-256` or `OAUTHBEARER`. With a user name and no mechanism, SCRAM-SHA-512, the server's default. |
| `token` | The OAUTHBEARER token. Requires that mechanism, or implies it when no mechanism is given. |
| `socket_timeout`, `connect_timeout` | The timeout, in milliseconds. This client has one timeout for both, so giving both with different values is an error. |
| `max_retries` | `max_retries`. |
| `sni_host_name`, `sni_host` | `TlsConfig::server_name`. Without it, the first host's name. |
| `trust_store_file_name`, `trust_ca` | A PEM file with the CA certificates to trust. Without it, the operating system's trust store. Java key stores are not read. |
| `client_cert`, `client_key` | A PEM certificate chain and its private key, for mutual TLS. Both or neither. |
| `verify_hostname`, `ssl_hostname_validation` | Only `true` is accepted. `false` is an error, by ADR 0004. |

TLS keys with the `hotrod` scheme are an error, since they would do
nothing.

### 5. Credentials

* The password never reaches `Debug`, `Display`, an error message or a
  log. An error that quotes the URI shows the password as `***`.
* `ClientBuilder`'s `Debug` already prints only the mechanism; that
  holds for a builder made from a URI.
* `from_uri` reads the files a URI names (`trust_ca`, `client_cert`,
  `client_key`) when it parses, so a missing file fails there with
  `Error::Io` naming the path, not later inside `connect`. The extension
  reads them as it reads `tls.ca_file` and friends today: when the
  client is created, with the same errors.

### 6. Tests

* Unit tests for the parser: each part of the syntax, every key and its
  synonyms, each error, and that no error text contains the password.
* A live test in the single-node job connecting with
  `hotrod://user:password@host:port`, and one in the TLS job with
  `hotrods://...?trust_ca=...`.
* A live `.phpt` for the `uri` option, and phpt cases for the clashes
  with the other options.

## Consequences

* One string sets up a client in Rust and in PHP, in the format the
  other Infinispan clients use.
* `ClientBuilder` gains `from_uri` and `Error` gains `InvalidUri`.
  Both are additions, not breaking changes under ADR 0027.
* The PHP extension gains one option, `uri`.
* A URI copied from a Java configuration fails on keys this client does
  not use, with an error naming the key.
* No new dependency.
