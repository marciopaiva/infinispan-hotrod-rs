//! `ClientBuilder`: one place to set up a `HotRodClient` before it
//! connects (`docs/adr/0030-client-builder.md`).

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::lookup_host;

use super::{AuthMethod, HotRodClient};
use crate::connection::DEFAULT_TIMEOUT;
use crate::error::{Error, Result};
use crate::tls::TlsConfig;
use crate::topology::ClientIntelligence;

/// Collects a client's settings and connects with all of them applied,
/// authentication included, so no caller ever holds a client that is
/// connected but not yet authenticated or still on default limits.
///
/// It also resolves host names, which `HotRodClient::connect` leaves to
/// the caller. Everything here can still be done step by step with
/// `connect` and the `set_*` and `authenticate_*` methods; the builder
/// adds no behavior of its own beyond the order it applies them in.
///
/// ```no_run
/// # async fn example() -> hotrod_protocol::Result<()> {
/// use std::time::Duration;
/// use hotrod_protocol::HotRodClient;
///
/// let client = HotRodClient::builder()
///     .servers(["cache-1.example.com:11222", "cache-2.example.com:11222"])
///     .timeout(Duration::from_secs(5))
///     .scram("app", "secret")
///     .connect()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
#[must_use = "a builder does nothing until `connect` is called"]
pub struct ClientBuilder {
    servers: Vec<String>,
    tls: Option<TlsConfig>,
    timeout: Duration,
    max_retries: Option<usize>,
    auth: Option<AuthMethod>,
    intelligence: ClientIntelligence,
}

impl HotRodClient {
    /// Starts a [`ClientBuilder`], the way to set up a client in one
    /// expression instead of a `connect` call followed by setters.
    pub fn builder() -> ClientBuilder {
        ClientBuilder {
            servers: Vec::new(),
            tls: None,
            timeout: DEFAULT_TIMEOUT,
            max_retries: None,
            auth: None,
            intelligence: ClientIntelligence::default(),
        }
    }
}

impl ClientBuilder {
    /// Adds a seed server as `host:port`, where `host` is a name or an IP
    /// address (IPv6 in brackets). A name may resolve to several
    /// addresses; each becomes a seed. The client learns the rest of a
    /// cluster from whichever seed answers first.
    pub fn server(mut self, server: impl Into<String>) -> Self {
        self.servers.push(server.into());
        self
    }

    /// Adds several seed servers, as [`server`](Self::server) does for one.
    pub fn servers<I>(mut self, servers: I) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        self.servers.extend(servers.into_iter().map(Into::into));
        self
    }

    /// Connects over TLS, with the same rules as
    /// `HotRodClient::connect_tls`.
    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Bounds connecting and every operation, as
    /// `HotRodClient::connect_with_timeout` does. Defaults to
    /// `DEFAULT_TIMEOUT`.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets what the servers tell this client about the cluster
    /// (`docs/adr/0042-client-intelligence.md`). The default,
    /// `HashDistributionAware`, sends each key straight to the node that
    /// owns it. `Basic` uses only the servers given here, which forward
    /// each request to its owner: one more network hop, but the right
    /// choice when the addresses the servers announce cannot be reached,
    /// such as a server in a container under Docker Desktop, Podman
    /// rootless or WSL.
    pub fn client_intelligence(mut self, intelligence: ClientIntelligence) -> Self {
        self.intelligence = intelligence;
        self
    }

    /// How many times a failed operation is retried on another node, as
    /// `HotRodClient::set_max_retries` sets it.
    pub fn max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    /// Authenticates with SASL PLAIN and no authorization identity. Call
    /// `HotRodClient::authenticate_plain` after connecting to pass one.
    /// PLAIN sends the password as it is, so use it only with TLS.
    pub fn plain(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Some(AuthMethod::Plain {
            authzid: String::new(),
            authcid: username.into(),
            password: password.into(),
        });
        self
    }

    /// Authenticates with SASL SCRAM-SHA-512, the server's default.
    pub fn scram(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Some(AuthMethod::Scram {
            authcid: username.into(),
            password: password.into(),
        });
        self
    }

    /// Authenticates with SASL SCRAM-SHA-256, for a server that does not
    /// offer SCRAM-SHA-512. Prefer [`scram`](Self::scram) when it does.
    pub fn scram_sha256(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.auth = Some(AuthMethod::ScramSha256 {
            authcid: username.into(),
            password: password.into(),
        });
        self
    }

    /// Authenticates with SASL EXTERNAL: the server takes the user from
    /// the client certificate in [`tls`](Self::tls)'s `client_identity`.
    /// `connect` fails with `Error::InvalidTlsMaterial` without one.
    pub fn external(mut self) -> Self {
        self.auth = Some(AuthMethod::External);
        self
    }

    /// Authenticates with SASL DIGEST-SHA-256.
    pub fn digest(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Some(AuthMethod::Digest {
            authcid: username.into(),
            password: password.into(),
        });
        self
    }

    /// Authenticates with SASL OAUTHBEARER and no authorization identity.
    /// Call `HotRodClient::authenticate_oauthbearer` after connecting to
    /// pass one.
    pub fn oauthbearer(mut self, token: impl Into<String>) -> Self {
        self.auth = Some(AuthMethod::OAuthBearer {
            authzid: String::new(),
            token: token.into(),
        });
        self
    }

    /// Resolves the servers, connects to whichever answers first, applies
    /// the limits, and authenticates if a mechanism was chosen. Nothing
    /// is returned until all of that has succeeded.
    ///
    /// Fails with `Error::Io` when no server was given or a name does not
    /// resolve, and otherwise with whatever `connect` or the SASL
    /// exchange fails with.
    pub async fn connect(self) -> Result<HotRodClient> {
        if let Some(method) = &self.auth {
            method.check_tls(self.tls.as_ref())?;
        }
        let seeds = resolve(&self.servers).await?;
        let client =
            HotRodClient::connect_with(&seeds, self.timeout, self.tls, self.intelligence).await?;
        if let Some(max_retries) = self.max_retries {
            client.set_max_retries(max_retries);
        }
        if let Some(method) = self.auth {
            client.authenticate_with(method).await?;
        }
        Ok(client)
    }
}

/// Prints the settings but not the credentials: only the mechanism's
/// name. `TlsConfig` redacts its own key material.
impl std::fmt::Debug for ClientBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mechanism = self.auth.as_ref().map(|method| match method {
            AuthMethod::Plain { .. } => "PLAIN",
            AuthMethod::Scram { .. } => "SCRAM-SHA-512",
            AuthMethod::ScramSha256 { .. } => "SCRAM-SHA-256",
            AuthMethod::External => "EXTERNAL",
            AuthMethod::Digest { .. } => "DIGEST-SHA-256",
            AuthMethod::OAuthBearer { .. } => "OAUTHBEARER",
        });
        formatter
            .debug_struct("ClientBuilder")
            .field("servers", &self.servers)
            .field("tls", &self.tls)
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .field("intelligence", &self.intelligence)
            .field("auth", &mechanism)
            .finish()
    }
}

/// Every address each server resolves to, in the order given, without
/// duplicates.
async fn resolve(servers: &[String]) -> Result<Vec<SocketAddr>> {
    if servers.is_empty() {
        return Err(Error::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "no Hot Rod server was given to the builder",
        )));
    }
    let mut seeds: Vec<SocketAddr> = Vec::new();
    for server in servers {
        let addrs = lookup_host(server.as_str()).await.map_err(|err| {
            Error::Io(io::Error::new(
                err.kind(),
                format!("Hot Rod server `{server}` does not resolve: {err}"),
            ))
        })?;
        for addr in addrs {
            if !seeds.contains(&addr) {
                seeds.push(addr);
            }
        }
    }
    Ok(seeds)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::net::TcpListener;

    use super::*;
    use crate::client::tests::serve_plain_auth;

    #[tokio::test]
    async fn connects_applies_limits_and_authenticates_before_returning() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            // `connect`'s reachability probe: a bare TCP connect.
            let (_probe, _) = listener.accept().await.unwrap();
            let (mut auth, _) = listener.accept().await.unwrap();
            serve_plain_auth(&mut auth, b"\0user\0pass").await;
        });

        let client = HotRodClient::builder()
            .server(addr.to_string())
            .timeout(Duration::from_secs(5))
            .max_retries(7)
            .plain("user", "pass")
            .connect()
            .await
            .expect("the builder should connect and authenticate");

        assert_eq!(client.timeout(), Duration::from_secs(5));
        assert_eq!(client.max_retries(), 7);
        // The SASL exchange has already run by the time `connect` returns.
        server.await.unwrap();
    }

    #[tokio::test]
    async fn resolves_host_names() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (_probe, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        HotRodClient::builder()
            .server(format!("localhost:{port}"))
            .connect()
            .await
            .expect("localhost should resolve and connect");
    }

    #[tokio::test]
    async fn fails_without_a_server() {
        match HotRodClient::builder().connect().await {
            Err(Error::Io(err)) => assert_eq!(err.kind(), io::ErrorKind::InvalidInput),
            other => panic!("expected Error::Io, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn names_the_server_that_does_not_resolve() {
        match HotRodClient::builder()
            .server("no-such-host.invalid:11222")
            .connect()
            .await
        {
            Err(Error::Io(err)) => {
                assert!(err.to_string().contains("no-such-host.invalid"), "{err}")
            }
            other => panic!("expected Error::Io, got {other:?}"),
        }
    }

    /// No server is listening: the missing certificate is reported before
    /// the builder dials or even resolves one.
    #[tokio::test]
    async fn external_without_a_client_certificate_fails_before_dialing() {
        let tls = TlsConfig {
            server_name: "cache".to_string(),
            ca_certificate: None,
            client_identity: None,
        };
        let plain = HotRodClient::builder().server("no-such-host.invalid:11222");
        for builder in [plain.clone(), plain.tls(tls)] {
            match builder.external().connect().await {
                Err(Error::InvalidTlsMaterial(message)) => {
                    assert!(message.contains("client_identity"), "{message}")
                }
                other => panic!("expected InvalidTlsMaterial, got {other:?}"),
            }
        }
    }

    #[test]
    fn debug_never_prints_credentials() {
        let builder = HotRodClient::builder()
            .server("cache:11222")
            .scram("app", "s3cr3t-value");
        let printed = format!("{builder:?}");
        assert!(printed.contains("SCRAM-SHA-512"), "{printed}");
        assert!(!printed.contains("s3cr3t-value"), "{printed}");
        assert!(!printed.contains("app"), "{printed}");
    }

    /// The intelligence the builder is given is the one every pooled
    /// connection sends: `Basic` is byte 1, so the server sends no
    /// topology and the client keeps to the servers it was given.
    #[tokio::test]
    async fn basic_intelligence_is_sent_on_every_pooled_connection() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        use crate::client::tests::response_header;
        use crate::varint::{read_vint, read_vlong};
        use crate::wire::read_array;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            // `connect`'s reachability probe: a bare TCP connect.
            let (_probe, _) = listener.accept().await.unwrap();
            let (mut stream, _) = listener.accept().await.unwrap();
            assert_eq!(stream.read_u8().await.unwrap(), 0xA0);
            let id = read_vlong(&mut stream).await.unwrap();
            let _version = stream.read_u8().await.unwrap();
            assert_eq!(stream.read_u8().await.unwrap(), 0x03, "expected a Get");
            let _cache_name = read_array(&mut stream).await.unwrap();
            let _flags = read_vint(&mut stream).await.unwrap();
            assert_eq!(stream.read_u8().await.unwrap(), 1, "expected BASIC");
            let _topology_id = read_vint(&mut stream).await.unwrap();
            crate::wire::skip_media_type(&mut stream).await.unwrap();
            crate::wire::skip_media_type(&mut stream).await.unwrap();
            let _additional_params = read_vint(&mut stream).await.unwrap();
            let _key = read_array(&mut stream).await.unwrap();
            // A miss: status 0x02.
            stream
                .write_all(&response_header(id, 0x04, 0x02))
                .await
                .unwrap();
        });

        let client = HotRodClient::builder()
            .server(addr.to_string())
            .client_intelligence(ClientIntelligence::Basic)
            .timeout(Duration::from_secs(5))
            .connect()
            .await
            .expect("connect");
        assert_eq!(client.cache("my-cache").get(b"key").await.unwrap(), None);

        server.await.unwrap();
    }
}
