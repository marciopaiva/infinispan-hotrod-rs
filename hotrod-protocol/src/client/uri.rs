//! `hotrod://` and `hotrods://` URIs, the one-string setup the Java, Go
//! and .NET clients accept (`docs/adr/0037-hotrod-uri.md`).
//!
//! The parser is written by hand: the `url` crate rejects an authority
//! with several comma-separated hosts, which is the point of the format.
//! No error built here quotes the URI or the password, so a URI read
//! from a secret cannot leak through an error message or a log line.

use std::path::Path;
use std::time::Duration;

use super::ClientBuilder;
use crate::error::{Error, Result};
use crate::tls::TlsConfig;
use crate::topology::ClientIntelligence;

/// The Hot Rod port a host without one gets.
const DEFAULT_PORT: u16 = 11222;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mechanism {
    Plain,
    Scram,
    ScramSha256,
    External,
    Digest,
    OAuthBearer,
}

/// Everything a URI says, before any file it names is read.
#[derive(Default, PartialEq, Eq)]
struct ParsedUri {
    tls: bool,
    /// `host:port`, with IPv6 addresses kept in brackets, ready for
    /// `ClientBuilder::server`.
    servers: Vec<String>,
    /// The first host without its port or brackets: the default name the
    /// server certificate is checked against.
    first_host: String,
    username: Option<String>,
    password: Option<String>,
    mechanism: Option<Mechanism>,
    token: Option<String>,
    timeout: Option<Duration>,
    max_retries: Option<usize>,
    intelligence: Option<ClientIntelligence>,
    server_name: Option<String>,
    trust_ca: Option<String>,
    client_cert: Option<String>,
    client_key: Option<String>,
}

/// Shows the settings but never the password or the token.
impl std::fmt::Debug for ParsedUri {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ParsedUri")
            .field("tls", &self.tls)
            .field("servers", &self.servers)
            .field("username", &self.username)
            .field("mechanism", &self.mechanism)
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .field("intelligence", &self.intelligence)
            .field("server_name", &self.server_name)
            .field("trust_ca", &self.trust_ca)
            .field("client_cert", &self.client_cert)
            .field("client_key", &self.client_key)
            .finish_non_exhaustive()
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidUri(message.into())
}

impl ClientBuilder {
    /// Starts a builder from a `hotrod://` or `hotrods://` URI, the format
    /// the Java, Go and .NET clients share, so one string from an
    /// environment variable or a secret is enough to set up a client:
    ///
    /// ```text
    /// hotrod[s]://[user:password@]host[:port][,host[:port]...][?key=value&...]
    /// ```
    ///
    /// `hotrods` connects over TLS. A port defaults to 11222, and IPv6
    /// addresses go in brackets. The user name and password are
    /// percent-decoded, so a password holding `@` writes it as `%40`.
    /// With a user name and no `sasl_mechanism`, the client
    /// authenticates with SCRAM-SHA-512.
    ///
    /// The query accepts these keys, with the Java and Go names as
    /// synonyms; any other key is an error:
    ///
    /// | Key | Meaning |
    /// | --- | --- |
    /// | `sasl_mechanism` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `DIGEST-SHA-256`, `OAUTHBEARER` or `EXTERNAL`, which needs `client_cert` |
    /// | `token` | the OAUTHBEARER token, given instead of a user name |
    /// | `socket_timeout`, `connect_timeout` | the timeout, in milliseconds |
    /// | `max_retries` | how often a failed operation is retried |
    /// | `client_intelligence` | `BASIC` or `HASH_DISTRIBUTION_AWARE`, see `ClientBuilder::client_intelligence` |
    /// | `sni_host_name`, `sni_host` | the name the certificate must carry; default the first host |
    /// | `trust_store_file_name`, `trust_ca` | a PEM file of CA certificates; default the OS trust store |
    /// | `client_cert`, `client_key` | PEM files for mutual TLS, both or neither |
    /// | `verify_hostname`, `ssl_hostname_validation` | only `true`: verification cannot be turned off |
    ///
    /// The files a URI names are read here, so a missing one fails now
    /// rather than inside `connect`. The builder that comes back can
    /// still be changed before it connects.
    ///
    /// Fails with `Error::InvalidUri` when the URI is malformed, and with
    /// `Error::Io` when a file it names cannot be read. Neither error
    /// quotes the password.
    ///
    /// ```no_run
    /// # async fn example() -> hotrod_protocol::Result<()> {
    /// use hotrod_protocol::ClientBuilder;
    ///
    /// let client = ClientBuilder::from_uri("hotrod://app:secret@cache-1,cache-2:11322")?
    ///     .connect()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn from_uri(uri: &str) -> Result<Self> {
        let parsed = parse(uri)?;
        let mut builder = super::HotRodClient::builder().servers(parsed.servers);
        if let Some(timeout) = parsed.timeout {
            builder = builder.timeout(timeout);
        }
        if let Some(max_retries) = parsed.max_retries {
            builder = builder.max_retries(max_retries);
        }
        if let Some(intelligence) = parsed.intelligence {
            builder = builder.client_intelligence(intelligence);
        }
        builder = match (
            parsed.mechanism,
            parsed.username,
            parsed.password,
            parsed.token,
        ) {
            (None, None, None, None) => builder,
            (Some(Mechanism::OAuthBearer), None, None, Some(token)) => builder.oauthbearer(token),
            (Some(Mechanism::Plain), Some(user), Some(password), None) => {
                builder.plain(user, password)
            }
            (Some(Mechanism::Scram), Some(user), Some(password), None) => {
                builder.scram(user, password)
            }
            (Some(Mechanism::ScramSha256), Some(user), Some(password), None) => {
                builder.scram_sha256(user, password)
            }
            (Some(Mechanism::External), None, None, None) => builder.external(),
            (Some(Mechanism::Digest), Some(user), Some(password), None) => {
                builder.digest(user, password)
            }
            // `parse` rejects every other combination.
            _ => return Err(invalid("inconsistent credentials")),
        };
        if parsed.tls {
            builder = builder.tls(TlsConfig {
                server_name: parsed.server_name.unwrap_or(parsed.first_host),
                ca_certificate: parsed.trust_ca.as_deref().map(read).transpose()?,
                client_identity: match (parsed.client_cert, parsed.client_key) {
                    (Some(cert), Some(key)) => Some((read(&cert)?, read(&key)?)),
                    _ => None,
                },
            });
        }
        Ok(builder)
    }
}

/// Reads a file a URI names, with its path in the error.
fn read(path: &str) -> Result<Vec<u8>> {
    std::fs::read(Path::new(path)).map_err(|err| {
        Error::Io(std::io::Error::new(
            err.kind(),
            format!("cannot read `{path}`, named in the Hot Rod URI: {err}"),
        ))
    })
}

fn parse(uri: &str) -> Result<ParsedUri> {
    let mut parsed = ParsedUri::default();

    let (scheme, rest) = uri
        .split_once("://")
        .ok_or_else(|| invalid("a Hot Rod URI starts with hotrod:// or hotrods://"))?;
    parsed.tls = match scheme.to_ascii_lowercase().as_str() {
        "hotrod" => false,
        "hotrods" => true,
        _ => return Err(invalid("the scheme must be hotrod or hotrods")),
    };
    if rest.contains('#') {
        return Err(invalid("a Hot Rod URI has no fragment"));
    }

    let (before_query, query) = match rest.split_once('?') {
        Some((before, query)) => (before, Some(query)),
        None => (rest, None),
    };
    let authority = match before_query.split_once('/') {
        Some((authority, "")) => authority,
        Some(_) => return Err(invalid("a Hot Rod URI has no path")),
        None => before_query,
    };

    let hosts = match authority.rsplit_once('@') {
        Some((userinfo, hosts)) => {
            let (user, password) = userinfo
                .split_once(':')
                .ok_or_else(|| invalid("a user name needs a password after a colon"))?;
            let user = decode(user, "the user name")?;
            if user.is_empty() {
                return Err(invalid("the user name is empty"));
            }
            parsed.username = Some(user);
            parsed.password = Some(decode(password, "the password")?);
            hosts
        }
        None => authority,
    };

    for host in hosts.split(',') {
        let (name, server) = host_and_port(host)?;
        if parsed.servers.is_empty() {
            parsed.first_host = name;
        }
        parsed.servers.push(server);
    }

    if let Some(query) = query {
        let mut seen: Vec<String> = Vec::new();
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair
                .split_once('=')
                .ok_or_else(|| invalid(format!("query parameter `{pair}` has no value")))?;
            let key = decode(key, "a query key")?;
            let canonical = canonical_key(&key)
                .ok_or_else(|| invalid(format!("unknown query parameter `{key}`")))?;
            if seen
                .iter()
                .any(|other| canonical_key(other) == Some(canonical))
            {
                return Err(invalid(format!("query parameter `{key}` is given twice")));
            }
            let value = decode(value, "a query value")?;
            apply(&mut parsed, canonical, &key, value)?;
            seen.push(key);
        }
    }

    check(&mut parsed)?;
    Ok(parsed)
}

/// Maps a key and its synonyms to one name, or `None` for a key this
/// client does not accept.
fn canonical_key(key: &str) -> Option<&'static str> {
    Some(match key {
        "sasl_mechanism" => "sasl_mechanism",
        "token" => "token",
        "socket_timeout" => "socket_timeout",
        "connect_timeout" => "connect_timeout",
        "max_retries" => "max_retries",
        "client_intelligence" => "client_intelligence",
        "sni_host_name" | "sni_host" => "sni_host",
        "trust_store_file_name" | "trust_ca" => "trust_ca",
        "client_cert" => "client_cert",
        "client_key" => "client_key",
        "verify_hostname" | "ssl_hostname_validation" => "verify_hostname",
        _ => return None,
    })
}

fn apply(parsed: &mut ParsedUri, canonical: &str, key: &str, value: String) -> Result<()> {
    match canonical {
        "sasl_mechanism" => {
            parsed.mechanism = Some(match value.to_ascii_uppercase().as_str() {
                "PLAIN" => Mechanism::Plain,
                "SCRAM-SHA-512" => Mechanism::Scram,
                "SCRAM-SHA-256" => Mechanism::ScramSha256,
                "EXTERNAL" => Mechanism::External,
                "DIGEST-SHA-256" => Mechanism::Digest,
                "OAUTHBEARER" => Mechanism::OAuthBearer,
                _ => {
                    return Err(invalid(format!(
                        "sasl_mechanism `{value}` is not one of PLAIN, SCRAM-SHA-256, \
                         SCRAM-SHA-512, DIGEST-SHA-256, OAUTHBEARER and EXTERNAL"
                    )))
                }
            });
        }
        "token" => {
            if value.is_empty() {
                return Err(invalid("the token is empty"));
            }
            parsed.token = Some(value);
        }
        "socket_timeout" | "connect_timeout" => {
            let millis: u64 = value
                .parse()
                .ok()
                .filter(|millis| *millis > 0)
                .ok_or_else(|| {
                    invalid(format!(
                        "{key} `{value}` is not a positive number of milliseconds"
                    ))
                })?;
            let timeout = Duration::from_millis(millis);
            // This client has one timeout for connecting and for each
            // operation, so the two keys must agree when both are given.
            if parsed.timeout.is_some_and(|other| other != timeout) {
                return Err(invalid(
                    "socket_timeout and connect_timeout differ, and this client has one timeout",
                ));
            }
            parsed.timeout = Some(timeout);
        }
        "max_retries" => {
            parsed.max_retries =
                Some(value.parse().map_err(|_| {
                    invalid(format!("max_retries `{value}` is not a whole number"))
                })?);
        }
        "client_intelligence" => {
            parsed.intelligence = Some(match value.to_ascii_uppercase().as_str() {
                "BASIC" => ClientIntelligence::Basic,
                "HASH_DISTRIBUTION_AWARE" => ClientIntelligence::HashDistributionAware,
                "TOPOLOGY_AWARE" => {
                    return Err(invalid(
                        "client_intelligence TOPOLOGY_AWARE is not supported: use BASIC or \
                         HASH_DISTRIBUTION_AWARE",
                    ))
                }
                _ => {
                    return Err(invalid(format!(
                        "client_intelligence `{value}` is not one of BASIC and \
                         HASH_DISTRIBUTION_AWARE"
                    )))
                }
            });
        }
        "sni_host" => parsed.server_name = Some(value),
        "trust_ca" => parsed.trust_ca = Some(value),
        "client_cert" => parsed.client_cert = Some(value),
        "client_key" => parsed.client_key = Some(value),
        "verify_hostname" => match value.to_ascii_lowercase().as_str() {
            "true" => {}
            "false" => {
                return Err(invalid(format!(
                    "{key}=false is not supported: certificate verification cannot be turned off"
                )))
            }
            _ => return Err(invalid(format!("{key} `{value}` is not true"))),
        },
        _ => unreachable!("canonical_key only returns the names matched above"),
    }
    Ok(())
}

/// The rules that need the whole URI: credentials that fit together and
/// TLS settings only on `hotrods`.
fn check(parsed: &mut ParsedUri) -> Result<()> {
    match (&parsed.username, &parsed.token, parsed.mechanism) {
        (None, None, Some(Mechanism::External)) => {
            if parsed.client_cert.is_none() {
                return Err(invalid(
                    "EXTERNAL needs a client certificate: give client_cert and client_key",
                ));
            }
        }
        (_, _, Some(Mechanism::External)) => {
            return Err(invalid(
                "EXTERNAL takes its user from the client certificate, not a user name or a token",
            ));
        }
        (Some(_), Some(_), _) => {
            return Err(invalid("give a user name or a token, not both"));
        }
        (Some(_), None, Some(Mechanism::OAuthBearer)) => {
            return Err(invalid("OAUTHBEARER takes a token, not a user name"));
        }
        (Some(_), None, None) => parsed.mechanism = Some(Mechanism::Scram),
        (None, Some(_), None | Some(Mechanism::OAuthBearer)) => {
            parsed.mechanism = Some(Mechanism::OAuthBearer);
        }
        (None, Some(_), Some(_)) => {
            return Err(invalid("a token is only used with OAUTHBEARER"));
        }
        (None, None, Some(Mechanism::OAuthBearer)) => {
            return Err(invalid("OAUTHBEARER needs a token"));
        }
        (None, None, Some(_)) => {
            return Err(invalid("sasl_mechanism needs a user name and password"));
        }
        (Some(_), None, Some(_)) | (None, None, None) => {}
    }

    let tls_settings = parsed.server_name.is_some()
        || parsed.trust_ca.is_some()
        || parsed.client_cert.is_some()
        || parsed.client_key.is_some();
    if tls_settings && !parsed.tls {
        return Err(invalid(
            "TLS settings need the hotrods scheme; hotrod connects without TLS",
        ));
    }
    if parsed.client_cert.is_some() != parsed.client_key.is_some() {
        return Err(invalid("client_cert and client_key go together"));
    }
    Ok(())
}

/// Splits one host of the authority into its bare name and the
/// `host:port` string the builder resolves.
fn host_and_port(host: &str) -> Result<(String, String)> {
    if host.is_empty() {
        return Err(invalid(
            "a Hot Rod URI needs at least one host, and no empty ones",
        ));
    }
    let (name, port, bracketed) = if let Some(rest) = host.strip_prefix('[') {
        let (address, after) = rest
            .split_once(']')
            .ok_or_else(|| invalid(format!("IPv6 address in `{host}` has no closing bracket")))?;
        let port = match after {
            "" => None,
            after => Some(after.strip_prefix(':').ok_or_else(|| {
                invalid(format!(
                    "unexpected text after the IPv6 address in `{host}`"
                ))
            })?),
        };
        (address, port, true)
    } else {
        match host.split_once(':') {
            Some((_, port)) if port.contains(':') => {
                return Err(invalid(format!(
                    "`{host}` has more than one colon; put an IPv6 address in brackets"
                )))
            }
            Some((name, port)) => (name, Some(port), false),
            None => (host, None, false),
        }
    };
    if name.is_empty() {
        return Err(invalid(format!("`{host}` has no host name")));
    }
    let port = match port {
        None => DEFAULT_PORT,
        Some(port) => port
            .parse::<u16>()
            .ok()
            .filter(|port| *port > 0)
            .ok_or_else(|| invalid(format!("`{port}` in `{host}` is not a port")))?,
    };
    let server = if bracketed {
        format!("[{name}]:{port}")
    } else {
        format!("{name}:{port}")
    };
    Ok((name.to_owned(), server))
}

/// Percent-decodes one part of the URI. `what` names the part in the
/// error, so a malformed password is reported without being shown.
fn decode(part: &str, what: &str) -> Result<String> {
    let bytes = part.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let value = bytes
                .get(index + 1..index + 3)
                .and_then(|hex| std::str::from_utf8(hex).ok())
                .and_then(|hex| u8::from_str_radix(hex, 16).ok())
                .ok_or_else(|| invalid(format!("{what} has a malformed percent escape")))?;
            out.push(value);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).map_err(|_| invalid(format!("{what} is not valid UTF-8 once decoded")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(uri: &str) -> String {
        match parse(uri) {
            Err(Error::InvalidUri(message)) => message,
            other => panic!("expected InvalidUri for {uri}, got {other:?}"),
        }
    }

    #[test]
    fn parses_hosts_with_and_without_ports() {
        let parsed = parse("hotrod://cache-1,cache-2:11322,10.0.0.3").unwrap();
        assert!(!parsed.tls);
        assert_eq!(
            parsed.servers,
            ["cache-1:11222", "cache-2:11322", "10.0.0.3:11222"]
        );
        assert_eq!(parsed.first_host, "cache-1");
        assert_eq!(parsed.username, None);
        assert_eq!(parsed.mechanism, None);
    }

    #[test]
    fn parses_ipv6_in_brackets() {
        let parsed = parse("hotrods://[::1],[fe80::1]:11322").unwrap();
        assert!(parsed.tls);
        assert_eq!(parsed.servers, ["[::1]:11222", "[fe80::1]:11322"]);
        assert_eq!(parsed.first_host, "::1");
    }

    #[test]
    fn scheme_is_case_insensitive_and_a_trailing_slash_is_fine() {
        assert!(parse("HotRodS://cache/").unwrap().tls);
    }

    #[test]
    fn credentials_are_percent_decoded_and_default_to_scram() {
        let parsed = parse("hotrod://app%40corp:p%40ss%3Aw%2Cd@cache").unwrap();
        assert_eq!(parsed.username.as_deref(), Some("app@corp"));
        assert_eq!(parsed.password.as_deref(), Some("p@ss:w,d"));
        assert_eq!(parsed.mechanism, Some(Mechanism::Scram));
    }

    #[test]
    fn an_unencoded_at_in_the_password_still_splits_at_the_last_one() {
        let parsed = parse("hotrod://app:p@ss@cache").unwrap();
        assert_eq!(parsed.password.as_deref(), Some("p@ss"));
        assert_eq!(parsed.servers, ["cache:11222"]);
    }

    #[test]
    fn reads_every_key_and_its_synonyms() {
        let parsed = parse(
            "hotrods://app:secret@cache?sasl_mechanism=digest-sha-256&socket_timeout=2500\
             &connect_timeout=2500&max_retries=4&sni_host=grid.example.com&trust_ca=/ca.pem\
             &client_cert=/c.pem&client_key=/k.pem&verify_hostname=true\
             &client_intelligence=basic",
        )
        .unwrap();
        assert_eq!(parsed.intelligence, Some(ClientIntelligence::Basic));
        assert_eq!(parsed.mechanism, Some(Mechanism::Digest));
        assert_eq!(parsed.timeout, Some(Duration::from_millis(2500)));
        assert_eq!(parsed.max_retries, Some(4));
        assert_eq!(parsed.server_name.as_deref(), Some("grid.example.com"));
        assert_eq!(parsed.trust_ca.as_deref(), Some("/ca.pem"));
        assert_eq!(parsed.client_cert.as_deref(), Some("/c.pem"));
        assert_eq!(parsed.client_key.as_deref(), Some("/k.pem"));

        let java = parse(
            "hotrods://cache?sni_host_name=a&trust_store_file_name=/ca.pem\
             &ssl_hostname_validation=TRUE",
        )
        .unwrap();
        assert_eq!(java.server_name.as_deref(), Some("a"));
        assert_eq!(java.trust_ca.as_deref(), Some("/ca.pem"));
    }

    #[test]
    fn a_token_alone_means_oauthbearer() {
        let parsed = parse("hotrod://cache?token=abc%2Bdef").unwrap();
        assert_eq!(parsed.mechanism, Some(Mechanism::OAuthBearer));
        assert_eq!(parsed.token.as_deref(), Some("abc+def"));
        let explicit = parse("hotrod://cache?sasl_mechanism=OAUTHBEARER&token=t").unwrap();
        assert_eq!(explicit.mechanism, Some(Mechanism::OAuthBearer));
    }

    #[test]
    fn reads_scram_sha_256_and_external() {
        let scram = parse("hotrod://a:b@cache?sasl_mechanism=scram-sha-256").unwrap();
        assert_eq!(scram.mechanism, Some(Mechanism::ScramSha256));
        let external =
            parse("hotrods://cache?sasl_mechanism=EXTERNAL&client_cert=/c.pem&client_key=/k.pem")
                .unwrap();
        assert_eq!(external.mechanism, Some(Mechanism::External));
        assert_eq!(external.username, None);
    }

    #[test]
    fn rejects_malformed_uris() {
        for (uri, needle) in [
            ("cache:11222", "starts with"),
            ("http://cache", "scheme"),
            ("hotrod://", "at least one host"),
            ("hotrod://a,,b", "no empty ones"),
            ("hotrod://cache/path", "no path"),
            ("hotrod://cache#x", "fragment"),
            ("hotrod://cache:0", "not a port"),
            ("hotrod://cache:99999", "not a port"),
            ("hotrod://cache:x", "not a port"),
            ("hotrod://::1", "more than one colon"),
            ("hotrod://[::1", "closing bracket"),
            ("hotrod://[::1]x", "after the IPv6"),
            ("hotrod://:11222", "no host name"),
            ("hotrod://app@cache", "needs a password"),
            ("hotrod://:secret@cache", "user name is empty"),
            (
                "hotrod://cache?tcp_no_delay=true",
                "unknown query parameter `tcp_no_delay`",
            ),
            ("hotrod://cache?max_retries", "has no value"),
            ("hotrod://cache?max_retries=x", "whole number"),
            (
                "hotrod://cache?client_intelligence=TOPOLOGY_AWARE",
                "not supported",
            ),
            ("hotrod://cache?client_intelligence=smart", "not one of"),
            ("hotrod://cache?socket_timeout=0", "positive number"),
            (
                "hotrod://cache?socket_timeout=1&connect_timeout=2",
                "one timeout",
            ),
            ("hotrod://cache?sni_host=a&sni_host_name=b", "given twice"),
            ("hotrod://cache?sasl_mechanism=GSSAPI", "is not one of"),
            ("hotrod://cache?sasl_mechanism=PLAIN", "needs a user name"),
            ("hotrod://cache?sasl_mechanism=OAUTHBEARER", "needs a token"),
            (
                "hotrods://cache?sasl_mechanism=EXTERNAL",
                "needs a client certificate",
            ),
            (
                "hotrod://cache?sasl_mechanism=EXTERNAL&client_cert=/c&client_key=/k",
                "hotrods scheme",
            ),
            (
                "hotrods://cache?sasl_mechanism=EXTERNAL&client_cert=/c.pem",
                "go together",
            ),
            (
                "hotrods://a:b@cache?sasl_mechanism=EXTERNAL&client_cert=/c&client_key=/k",
                "not a user name",
            ),
            (
                "hotrods://cache?token=t&sasl_mechanism=EXTERNAL&client_cert=/c&client_key=/k",
                "or a token",
            ),
            ("hotrod://cache?token=", "token is empty"),
            ("hotrod://a:b@cache?token=t", "not both"),
            (
                "hotrod://a:b@cache?sasl_mechanism=OAUTHBEARER",
                "takes a token",
            ),
            (
                "hotrod://cache?token=t&sasl_mechanism=PLAIN",
                "only used with OAUTHBEARER",
            ),
            ("hotrod://cache?trust_ca=/ca.pem", "hotrods scheme"),
            ("hotrods://cache?client_cert=/c.pem", "go together"),
            (
                "hotrods://cache?verify_hostname=false",
                "cannot be turned off",
            ),
            ("hotrods://cache?verify_hostname=maybe", "is not true"),
            ("hotrod://a:b%zz@cache", "malformed percent escape"),
            ("hotrod://a:b%ff@cache", "not valid UTF-8"),
        ] {
            let message = error(uri);
            assert!(
                message.contains(needle),
                "{uri}: expected `{needle}` in `{message}`"
            );
        }
    }

    #[test]
    fn no_error_or_debug_output_shows_the_password_or_token() {
        for uri in [
            "hotrod://app:S3cr3tPw@cache?tcp_no_delay=1",
            "hotrod://app:S3cr3tPw@cache:x",
            "hotrod://app:S3cr3tPw%zz@cache",
            "hotrod://app:S3cr3tPw@cache?token=S3cr3tPw",
            "hotrods://app:S3cr3tPw@cache?verify_hostname=false",
        ] {
            let message = error(uri);
            assert!(!message.contains("S3cr3tPw"), "{uri} leaked: {message}");
        }
        let parsed = parse("hotrod://app:S3cr3tPw@cache").unwrap();
        assert!(!format!("{parsed:?}").contains("S3cr3tPw"));
        let token = parse("hotrod://cache?token=S3cr3tPw").unwrap();
        assert!(!format!("{token:?}").contains("S3cr3tPw"));
    }

    #[test]
    fn builder_from_uri_carries_the_settings() {
        let builder = ClientBuilder::from_uri(
            "hotrod://app:pw@cache-1,cache-2?socket_timeout=1500&max_retries=2",
        )
        .unwrap();
        let debug = format!("{builder:?}");
        assert!(debug.contains("cache-1:11222"), "{debug}");
        assert!(debug.contains("cache-2:11222"), "{debug}");
        assert!(debug.contains("1.5s"), "{debug}");
        assert!(debug.contains("Some(2)"), "{debug}");
        assert!(debug.contains("SCRAM-SHA-512"), "{debug}");
        assert!(!debug.contains("pw\""), "{debug}");
    }

    #[test]
    fn builder_from_uri_reads_the_tls_files_now() {
        let dir = std::env::temp_dir().join(format!("hotrod-uri-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ca = dir.join("ca.pem");
        std::fs::write(&ca, b"not really a certificate").unwrap();

        let uri = format!("hotrods://cache?trust_ca={}", ca.display());
        let builder = ClientBuilder::from_uri(&uri).unwrap();
        let debug = format!("{builder:?}");
        assert!(debug.contains("server_name: \"cache\""), "{debug}");

        let missing = format!(
            "hotrods://cache?trust_ca={}",
            dir.join("absent.pem").display()
        );
        match ClientBuilder::from_uri(&missing) {
            Err(Error::Io(err)) => assert!(err.to_string().contains("absent.pem"), "{err}"),
            other => panic!("expected an Io error, got {other:?}"),
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
