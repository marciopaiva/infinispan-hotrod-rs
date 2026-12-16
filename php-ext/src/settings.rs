//! The options array a PHP `Infinispan\Client` is built from.

use std::hash::{Hash, Hasher};
use std::time::Duration;

use ext_php_rs::exception::PhpResult;
use ext_php_rs::types::{ZendHashTable, Zval};
use hotrod_protocol::{ClientBuilder, ClientIntelligence, HotRodClient, TlsConfig};

use crate::errors::invalid;

/// Everything that decides which persistent client a `Client` uses. Two
/// `Client` objects with equal settings share one connection pool in a
/// process. It holds the password, since a process that forks must be
/// able to reconnect, so it has no `Debug` and is never logged.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Settings {
    /// Set when the client comes from a `hotrod://` URI (ADR 0037); its
    /// builder then supplies the servers, and TLS and credentials when
    /// the URI has them.
    pub(crate) uri: Option<UriSource>,
    pub(crate) servers: Vec<String>,
    pub(crate) auth: Option<Auth>,
    pub(crate) tls: Option<Tls>,
    /// `None` when the URI sets the timeout itself.
    pub(crate) timeout_millis: Option<u64>,
    pub(crate) max_retries: Option<usize>,
    /// Alternate clusters to fail over to, by name, each with its seed
    /// servers as `host:port`.
    pub(crate) clusters: Vec<(String, Vec<String>)>,
    /// `None` keeps the client's default; `Some(None)` disables
    /// quarantining a failed server.
    pub(crate) server_failure_timeout_millis: Option<Option<u64>>,
    /// `None` keeps the client's default, or the URI's
    /// `client_intelligence` (ADR 0042).
    pub(crate) intelligence: Option<ClientIntelligence>,
}

/// A `uri` option, parsed once into a builder: the files it names are
/// read then, so a reconnect after a fork does not depend on them, as
/// with `Tls`. Two sources are the same client when their URIs are equal.
#[derive(Clone)]
pub(crate) struct UriSource {
    uri: String,
    builder: ClientBuilder,
}

impl PartialEq for UriSource {
    fn eq(&self, other: &Self) -> bool {
        self.uri == other.uri
    }
}

impl Eq for UriSource {}

impl Hash for UriSource {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.uri.hash(state);
    }
}

/// The keys of a URI's query, as written. Only used to tell whether the
/// URI already sets something an option would set too; `from_uri` has
/// validated the URI by the time this runs.
fn uri_query_keys(uri: &str) -> Vec<&str> {
    let query = uri.split_once('?').map_or("", |(_, query)| query);
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| pair.split_once('=').map_or(pair, |(key, _)| key))
        .collect()
}

/// Whether a URI carries credentials: a user name before the hosts, or a
/// `token` or `sasl_mechanism` key.
fn uri_has_credentials(uri: &str) -> bool {
    let rest = uri.split_once("://").map_or("", |(_, rest)| rest);
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    authority.contains('@')
        || uri_query_keys(uri)
            .iter()
            .any(|key| matches!(*key, "token" | "sasl_mechanism"))
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Auth {
    Password {
        mechanism: Mechanism,
        username: String,
        password: String,
    },
    /// SASL OAUTHBEARER with a token from an OAuth 2.0 provider.
    OAuthBearer { token: String },
    /// SASL EXTERNAL: the client certificate is the identity (ADR 0047).
    External,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) enum Mechanism {
    Plain,
    ScramSha256,
    ScramSha512,
    DigestSha256,
}

/// TLS settings, with file contents already read, so a reconnect after a
/// fork does not depend on the files still being there.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Tls {
    pub(crate) server_name: String,
    pub(crate) ca_certificate: Option<Vec<u8>>,
    pub(crate) client_identity: Option<(Vec<u8>, Vec<u8>)>,
}

const KNOWN: &[&str] = &[
    "uri",
    "servers",
    "username",
    "password",
    "sasl_mechanism",
    "tls",
    "timeout",
    "max_retries",
    "oauth_token",
    "clusters",
    "server_failure_timeout",
    "intelligence",
];
const KNOWN_TLS: &[&str] = &["server_name", "ca_file", "cert_file", "key_file"];

pub(crate) fn parse_mechanism(name: &str) -> Option<Mechanism> {
    match name.to_ascii_uppercase().as_str() {
        "PLAIN" => Some(Mechanism::Plain),
        "SCRAM-SHA-256" => Some(Mechanism::ScramSha256),
        "SCRAM-SHA-512" => Some(Mechanism::ScramSha512),
        "DIGEST-SHA-256" => Some(Mechanism::DigestSha256),
        _ => None,
    }
}

/// The host part of `host:port`, without the brackets of an IPv6 literal.
pub(crate) fn host(server: &str) -> &str {
    let host = server.rsplit_once(':').map_or(server, |(host, _)| host);
    host.trim_start_matches('[').trim_end_matches(']')
}

impl Settings {
    pub(crate) fn from_options(options: &ZendHashTable) -> PhpResult<Self> {
        reject_unknown(options, KNOWN, "")?;

        let uri = match optional_string(options, "uri")? {
            None => None,
            Some(uri) => {
                let builder = ClientBuilder::from_uri(&uri)
                    .map_err(|err| invalid(format!("option `uri`: {err}")))?;
                Some(UriSource { uri, builder })
            }
        };
        // A setting may come from the URI or from an option, never from
        // both, so which one wins is never a question (ADR 0037).
        if let Some(UriSource { uri, .. }) = &uri {
            let keys = uri_query_keys(uri);
            let given = |option: &str| options.get(option).is_some_and(|value| !value.is_null());
            let clash = |option: &str, why: &str| {
                invalid(format!(
                    "option `{option}` cannot be combined with `uri`, which {why}"
                ))
            };
            if given("servers") {
                return Err(clash("servers", "names the servers"));
            }
            if given("tls") {
                return Err(clash("tls", "decides TLS with its scheme"));
            }
            if uri_has_credentials(uri) {
                for option in ["username", "password", "sasl_mechanism", "oauth_token"] {
                    if given(option) {
                        return Err(clash(option, "carries credentials"));
                    }
                }
            }
            if given("timeout")
                && keys
                    .iter()
                    .any(|key| matches!(*key, "socket_timeout" | "connect_timeout"))
            {
                return Err(clash("timeout", "sets the timeout"));
            }
            if given("max_retries") && keys.contains(&"max_retries") {
                return Err(clash("max_retries", "sets max_retries"));
            }
            if given("intelligence") && keys.contains(&"client_intelligence") {
                return Err(clash("intelligence", "sets client_intelligence"));
            }
        }

        let servers = match (&uri, options.get("servers")) {
            (Some(_), _) => Vec::new(),
            (None, None) => vec!["127.0.0.1:11222".to_owned()],
            (None, Some(value)) => strings(value, "servers")?,
        };
        if uri.is_none() && servers.is_empty() {
            return Err(invalid("option `servers` must name at least one server"));
        }

        let username = optional_string(options, "username")?;
        let password = optional_string(options, "password")?;
        let oauth_token = optional_string(options, "oauth_token")?;
        let sasl_mechanism = optional_string(options, "sasl_mechanism")?;
        let external = sasl_mechanism
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case("EXTERNAL"));
        let auth = match (username, password) {
            (None, None) if external && oauth_token.is_none() => Some(Auth::External),
            _ if external => {
                return Err(invalid(
                    "option `sasl_mechanism`: EXTERNAL takes the user from the client certificate, so it cannot be combined with `username`, `password` or `oauth_token`",
                ))
            }
            (None, None) => oauth_token.map(|token| Auth::OAuthBearer { token }),
            _ if oauth_token.is_some() => {
                return Err(invalid(
                    "option `oauth_token` cannot be combined with `username` and `password`",
                ))
            }
            (Some(username), Some(password)) => {
                let mechanism = match sasl_mechanism {
                    None => Mechanism::ScramSha512,
                    Some(name) => parse_mechanism(&name).ok_or_else(|| {
                        invalid(format!(
                            "option `sasl_mechanism`: `{name}` is not one of PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, DIGEST-SHA-256 or EXTERNAL"
                        ))
                    })?,
                };
                Some(Auth::Password {
                    mechanism,
                    username,
                    password,
                })
            }
            _ => {
                return Err(invalid(
                    "options `username` and `password` must be given together",
                ))
            }
        };

        let tls = match options.get("tls") {
            None => None,
            Some(value) if value.is_false() || value.is_null() => None,
            Some(value) if value.is_true() => Some(Tls {
                server_name: host(&servers[0]).to_owned(),
                ca_certificate: None,
                client_identity: None,
            }),
            Some(value) => match value.array() {
                Some(tls) => Some(parse_tls(tls, &servers[0])?),
                None => return Err(invalid("option `tls` must be a bool or an array")),
            },
        };

        let has_client_certificate = tls
            .as_ref()
            .is_some_and(|tls| tls.client_identity.is_some())
            || uri
                .as_ref()
                .is_some_and(|source| uri_query_keys(&source.uri).contains(&"client_cert"));
        if auth == Some(Auth::External) && !has_client_certificate {
            return Err(invalid(
                "option `sasl_mechanism`: EXTERNAL needs a client certificate: give `tls.cert_file` and `tls.key_file`",
            ));
        }

        let uri_sets_timeout = uri.as_ref().is_some_and(|source| {
            uri_query_keys(&source.uri)
                .iter()
                .any(|key| matches!(*key, "socket_timeout" | "connect_timeout"))
        });
        let timeout = match options.get("timeout") {
            None if uri_sets_timeout => None,
            None => Some(5.0),
            Some(value) => Some(
                value
                    .double()
                    .or_else(|| value.long().map(|n| n as f64))
                    .filter(|seconds| seconds.is_finite() && *seconds > 0.0)
                    .ok_or_else(|| {
                        invalid("option `timeout` must be a positive number of seconds")
                    })?,
            ),
        };

        let max_retries = match options.get("max_retries") {
            None => None,
            Some(value) => Some(
                value
                    .long()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| invalid("option `max_retries` must be a non-negative int"))?,
            ),
        };

        let clusters = match options.get("clusters") {
            None => Vec::new(),
            Some(value) => {
                let list = value.array().ok_or_else(|| {
                    invalid("option `clusters` must be an array from a cluster name to its servers")
                })?;
                let mut clusters = Vec::new();
                for (name, servers) in list {
                    let name = name.to_string();
                    let servers = strings(servers, &format!("clusters.{name}"))?;
                    if servers.is_empty() {
                        return Err(invalid(format!(
                            "option `clusters.{name}` must name at least one server"
                        )));
                    }
                    clusters.push((name, servers));
                }
                clusters
            }
        };

        let server_failure_timeout_millis = match options.get("server_failure_timeout") {
            None => None,
            Some(value) => Some(
                value
                    .double()
                    .or_else(|| value.long().map(|n| n as f64))
                    .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
                    .map(|seconds| (seconds > 0.0).then(|| (seconds * 1000.0).ceil() as u64))
                    .ok_or_else(|| {
                        invalid("option `server_failure_timeout` must be 0 or a positive number of seconds")
                    })?,
            ),
        };

        let intelligence = match optional_string(options, "intelligence")? {
            None => None,
            Some(name) => Some(match name.to_ascii_lowercase().as_str() {
                "basic" => ClientIntelligence::Basic,
                "hash_distribution_aware" => ClientIntelligence::HashDistributionAware,
                _ => {
                    return Err(invalid(format!(
                        "option `intelligence`: `{name}` is not one of basic or hash_distribution_aware"
                    )))
                }
            }),
        };

        Ok(Self {
            uri,
            servers,
            auth,
            tls,
            timeout_millis: timeout.map(|seconds| (seconds * 1000.0).ceil() as u64),
            max_retries,
            clusters,
            server_failure_timeout_millis,
            intelligence,
        })
    }

    pub(crate) async fn connect(&self) -> hotrod_protocol::Result<HotRodClient> {
        let mut builder = match &self.uri {
            Some(source) => source.builder.clone(),
            None => HotRodClient::builder().servers(self.servers.iter().cloned()),
        };
        if let Some(timeout) = self.timeout_millis {
            builder = builder.timeout(Duration::from_millis(timeout));
        }
        if let Some(max_retries) = self.max_retries {
            builder = builder.max_retries(max_retries);
        }
        if let Some(intelligence) = self.intelligence {
            builder = builder.client_intelligence(intelligence);
        }
        if let Some(tls) = &self.tls {
            builder = builder.tls(TlsConfig {
                server_name: tls.server_name.clone(),
                ca_certificate: tls.ca_certificate.clone(),
                client_identity: tls.client_identity.clone(),
            });
        }
        builder = match &self.auth {
            None => builder,
            Some(Auth::External) => builder.external(),
            Some(Auth::OAuthBearer { token }) => builder.oauthbearer(token.clone()),
            Some(Auth::Password {
                mechanism,
                username,
                password,
            }) => {
                let (user, pass) = (username.clone(), password.clone());
                match mechanism {
                    Mechanism::Plain => builder.plain(user, pass),
                    Mechanism::ScramSha256 => builder.scram_sha256(user, pass),
                    Mechanism::ScramSha512 => builder.scram(user, pass),
                    Mechanism::DigestSha256 => builder.digest(user, pass),
                }
            }
        };
        let client = builder.connect().await?;

        if let Some(timeout) = self.server_failure_timeout_millis {
            client.set_server_failure_timeout(timeout.map(Duration::from_millis));
        }
        for (name, servers) in &self.clusters {
            let mut addresses = Vec::new();
            for server in servers {
                addresses.extend(tokio::net::lookup_host(server.as_str()).await?);
            }
            client.add_cluster(name.clone(), addresses)?;
        }
        Ok(client)
    }
}

fn parse_tls(tls: &ZendHashTable, first_server: &str) -> PhpResult<Tls> {
    reject_unknown(tls, KNOWN_TLS, "tls.")?;
    let read = |key: &str| -> PhpResult<Option<Vec<u8>>> {
        match optional_string(tls, key)? {
            None => Ok(None),
            Some(path) => std::fs::read(&path)
                .map(Some)
                .map_err(|err| invalid(format!("option `tls.{key}`: cannot read `{path}`: {err}"))),
        }
    };
    let client_identity = match (read("cert_file")?, read("key_file")?) {
        (None, None) => None,
        (Some(cert), Some(key)) => Some((cert, key)),
        _ => {
            return Err(invalid(
                "options `tls.cert_file` and `tls.key_file` must be given together",
            ))
        }
    };
    Ok(Tls {
        server_name: optional_string(tls, "server_name")?
            .unwrap_or_else(|| host(first_server).to_owned()),
        ca_certificate: read("ca_file")?,
        client_identity,
    })
}

fn reject_unknown(options: &ZendHashTable, known: &[&str], prefix: &str) -> PhpResult<()> {
    for (key, _) in options {
        let key = key.to_string();
        if !known.contains(&key.as_str()) {
            return Err(invalid(format!("unknown option `{prefix}{key}`")));
        }
    }
    Ok(())
}

fn optional_string(options: &ZendHashTable, key: &str) -> PhpResult<Option<String>> {
    match options.get(key) {
        None => Ok(None),
        Some(value) if value.is_null() => Ok(None),
        Some(value) => value
            .string()
            .filter(|_| value.is_string())
            .map(Some)
            .ok_or_else(|| invalid(format!("option `{key}` must be a string"))),
    }
}

/// A string, or a list of strings.
fn strings(value: &Zval, key: &str) -> PhpResult<Vec<String>> {
    if value.is_string() {
        return Ok(value.string().into_iter().collect());
    }
    let list = value.array().ok_or_else(|| {
        invalid(format!(
            "option `{key}` must be a string or a list of strings"
        ))
    })?;
    list.values()
        .map(|item| {
            item.string()
                .filter(|_| item.is_string())
                .ok_or_else(|| invalid(format!("option `{key}` must contain only strings")))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mechanism_names_ignore_case() {
        assert_eq!(parse_mechanism("plain"), Some(Mechanism::Plain));
        assert_eq!(
            parse_mechanism("Scram-Sha-512"),
            Some(Mechanism::ScramSha512)
        );
        assert_eq!(
            parse_mechanism("scram-sha-256"),
            Some(Mechanism::ScramSha256)
        );
        assert_eq!(
            parse_mechanism("DIGEST-SHA-256"),
            Some(Mechanism::DigestSha256)
        );
        assert_eq!(parse_mechanism("GSSAPI"), None);
    }

    #[test]
    fn reads_the_query_keys_and_credentials_of_a_uri() {
        assert_eq!(
            uri_query_keys("hotrod://h?socket_timeout=1&max_retries=2&"),
            ["socket_timeout", "max_retries"]
        );
        assert!(uri_query_keys("hotrod://h").is_empty());
        assert!(uri_has_credentials("hotrod://u:p@h"));
        assert!(uri_has_credentials("hotrod://h?token=t"));
        assert!(uri_has_credentials("hotrod://h?sasl_mechanism=PLAIN"));
        assert!(!uri_has_credentials("hotrod://h,i:11322?max_retries=1"));
        assert!(!uri_has_credentials("hotrods://h/?trust_ca=/a@b.pem"));
    }

    #[test]
    fn host_drops_the_port_and_brackets() {
        assert_eq!(host("cache.example.com:11222"), "cache.example.com");
        assert_eq!(host("[::1]:11222"), "::1");
        assert_eq!(host("cache"), "cache");
    }
}
