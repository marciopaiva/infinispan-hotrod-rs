//! Integration test against a real Infinispan server.
//!
//! Ignored by default so `cargo test` stays offline. Run explicitly with
//! `cargo test --test live_server -- --ignored --skip cluster_ --skip tls_`
//! against a server configured like `ci/infinispan/infinispan.xml` (PLAIN
//! SASL, a `default` cache), started with `ci/infinispan/setup.sh` and
//! torn down with `ci/infinispan/teardown.sh`. Wired into CI as the
//! `live-test` job in `.github/workflows/ci.yml` on every push to `main`
//! and every PR; the release workflow runs the same selection again
//! against a server it starts itself, as a release-time confidence check
//! rather than the only place it runs. This same put/get/remove sequence
//! is what caught the ERROR_RESPONSE opcode bug during manual testing,
//! which byte buffers built in unit tests could not.
//!
//! Connection details come from environment variables so the test can also
//! be pointed at a local server, with defaults matching the CI fixture.
//!
//! The `tls_*` tests need a separate, TLS-enabled server instead, started
//! with `ci/infinispan-tls/setup.sh` (which also generates the throwaway CA
//! and keystore it uses) and torn down with `ci/infinispan-tls/teardown.sh`.
//! Runs as the `tls-test` job in `.github/workflows/ci.yml` on every push
//! to `main` and every PR (issue #83); run the same two scripts by hand
//! for local iteration. The release workflow explicitly skips these
//! (`--skip tls_`): its single-node fixture is plain TCP, not TLS. Besides
//! the basic put/get/remove roundtrip and certificate rejection, a couple
//! of `tls_*` tests cover the two places a second layer opens its own
//! connection rather than going through the one `HotRodConnection`/
//! `HotRodClient` already authenticate over TLS: SASL running inside the
//! TLS tunnel, and the client listener's (#4) own dedicated connection.
//! Every other feature (bulk operations, versioned operations, ...) sits
//! entirely above the transport layer either way, so it is covered once,
//! under plain TCP, rather than duplicated here.
//!
//! The `cluster_*` tests need a two-node cluster instead, started with
//! `ci/infinispan-cluster/setup.sh` and torn down with
//! `ci/infinispan-cluster/teardown.sh`. Also wired into CI (the
//! `cluster-test` job, issue #78): the routing and failover paths it
//! exercises are exactly what regresses silently without a real
//! multi-node run.
//!
//! `clippy::await_holding_lock` is allowed crate-wide below: `LIVE_SERVER_LOCK`
//! is a plain `std::sync::Mutex` held across `.await` on purpose. Each
//! `#[tokio::test]` drives its own single-threaded runtime on its own OS
//! thread, so holding it there blocks that thread, not a cooperative task
//! sharing it with others; that is exactly the serialization the lock is for.

#![allow(clippy::await_holding_lock)]

use std::net::SocketAddr;
use std::sync::Mutex;

use hotrod_protocol::{
    AdminFlag, CacheConfig, CacheEvent, ClientBuilder, ClientIntelligence,
    ContinuousQueryEventKind, CounterConfiguration, CounterType, Error, Expiration, Flags,
    HotRodClient, HotRodConnection, ListenOptions, NearCacheOptions, ProtoStreamMarshaller,
    QueryRow, QueryValue, RemoteCache, Storage, TlsConfig, TypedContinuousQueryEvent,
    TypedContinuousQueryListener, TypedQueryRow, Utf8Marshaller, VersionedResult,
};

/// Larger than any single chunk below, so a roundtrip exercises more
/// than one `GetStreamNext`/`PutStreamNext` call each way.
const STREAMING_CHUNK_SIZE: usize = 1024;

/// Serializes every test in this file against the same live server. Most
/// tests only touch their own keys and would be fine running concurrently,
/// but `clear()` wipes the whole cache, and cargo's default parallel test
/// execution would otherwise let it run at the same time as another test
/// relying on a key it just removed. A poisoned lock (one test panicked
/// while holding it) still lets the next test acquire it, since a plain
/// assertion failure elsewhere is not a reason to fail every other test too.
static LIVE_SERVER_LOCK: Mutex<()> = Mutex::new(());

fn lock_live_server() -> std::sync::MutexGuard<'static, ()> {
    LIVE_SERVER_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

/// The release series of the server under test, from the same
/// `INFINISPAN_VERSION` variable `ci/infinispan/setup.sh` takes, with the
/// same 15.1 default. See `docs/adr/0028-supported-server-versions.md`
/// for which features each series lacks.
fn server_series() -> (u32, u32) {
    let version = env_or("INFINISPAN_VERSION", "15.1");
    let mut parts = version.split('.').map(|part| part.parse().unwrap_or(0));
    (parts.next().unwrap_or(0), parts.next().unwrap_or(0))
}

/// Whether the server under test has a feature `since` that series. A
/// test for a feature the server lacks returns early through this,
/// saying so, instead of failing on something this client cannot change.
fn server_has(feature: &str, since: (u32, u32)) -> bool {
    let series = server_series();
    if series < since {
        eprintln!(
            "skipped: {feature} needs Infinispan {}.{} or newer, the server is {}.{}",
            since.0, since.1, series.0, series.1
        );
        return false;
    }
    true
}

async fn connect() -> HotRodConnection {
    let addr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let mut conn = HotRodConnection::connect(&addr, "").await.expect("connect");
    conn.authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");
    conn
}

/// Same server as `connect`, but as a `HotRodClient`/`RemoteCache` pair
/// instead of a bare `HotRodConnection`: needed for `listen`/`listen_with`,
/// which only exist on `RemoteCache`.
async fn connect_client() -> RemoteCache {
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");
    client.cache("")
}

async fn connect_with_scram() -> HotRodConnection {
    let addr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let mut conn = HotRodConnection::connect(&addr, "").await.expect("connect");
    conn.authenticate_scram(&user, &pass)
        .await
        .expect("authenticate with SCRAM-SHA-512");
    conn
}

/// The builder resolves a host name, connects, applies its limits and
/// authenticates with SCRAM before handing the client back, so the first
/// operation already runs authenticated.
#[tokio::test]
#[ignore]
async fn builder_resolves_connects_and_authenticates_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let client = HotRodClient::builder()
        .server(format!("localhost:{}", addr.port()))
        .timeout(std::time::Duration::from_secs(10))
        .max_retries(5)
        .scram(
            env_or("INFINISPAN_USER", "testuser"),
            env_or("INFINISPAN_PASS", "testpass"),
        )
        .connect()
        .await
        .expect("the builder should connect and authenticate");
    assert_eq!(client.max_retries(), 5);

    let cache = client.cache("");
    cache
        .put(
            b"builder-key",
            b"builder-value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put through a builder-made client");
    assert_eq!(
        cache.get(b"builder-key").await.expect("get").as_deref(),
        Some(&b"builder-value"[..])
    );

    // The query test reads every entry of this cache as Protobuf, so a
    // raw value left behind makes it fail whenever it runs after this one.
    cache
        .remove(b"builder-key")
        .await
        .expect("remove the test entry");
}

/// `ClientBuilder::from_uri` with the settings a `hotrod://` URI carries:
/// a host name, credentials, which default to SCRAM-SHA-512, and the
/// query keys for the timeout and the retries (ADR 0037).
#[tokio::test]
#[ignore]
async fn builder_from_uri_connects_and_authenticates_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let uri = format!(
        "hotrod://{}:{}@localhost:{}?socket_timeout=10000&max_retries=3",
        env_or("INFINISPAN_USER", "testuser"),
        env_or("INFINISPAN_PASS", "testpass"),
        addr.port()
    );
    let client = ClientBuilder::from_uri(&uri)
        .expect("a valid URI")
        .connect()
        .await
        .expect("connect and authenticate from the URI");
    assert_eq!(client.timeout(), std::time::Duration::from_secs(10));
    assert_eq!(client.max_retries(), 3);

    let cache = client.cache("");
    cache
        .put(
            b"uri-key",
            b"uri-value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put through a client made from a URI");
    assert_eq!(
        cache.get(b"uri-key").await.expect("get").as_deref(),
        Some(&b"uri-value"[..])
    );
    cache
        .remove(b"uri-key")
        .await
        .expect("remove the test entry");
}

async fn connect_with_digest() -> HotRodConnection {
    let addr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let mut conn = HotRodConnection::connect(&addr, "").await.expect("connect");
    conn.authenticate_digest(&user, &pass)
        .await
        .expect("authenticate with DIGEST-SHA-256");
    conn
}

/// A CA certificate this client never configures for the TLS test server,
/// used only to prove that `connect_tls` actually rejects a chain it cannot
/// verify. Its own key never touched disk; the cert is a throwaway,
/// generated once and pasted in here.
const UNRELATED_CA_CERTIFICATE: &[u8] = b"-----BEGIN CERTIFICATE-----
MIIDGTCCAgGgAwIBAgIUZB5emrA6SCcK5z6b5Ukr+Ve0Rm4wDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRdW5yZWxhdGVkLXRlc3QtY2EwHhcNMjYwOTMwMTAzNTM1
WhcNMzYwOTI3MTAzNTM1WjAcMRowGAYDVQQDDBF1bnJlbGF0ZWQtdGVzdC1jYTCC
ASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBANo5Zi1FqUvKzHustPXPpN43
YlsI25HdAUK+5ZI6Dl6ZdWho1lZVE/K5LyTCx/SwwM14sJE1By6W6PieOFyEWOOu
S9yf5OQY9k+Mk8Qe78BM5S9apPRaimwPGZmnpISglS43phpEyZAZ50B8Kut9GJVM
/5tPlIAs8Cg7uFiFahli1xdkDZwPd+Mt07YdwWRYqvsXXVd3A8YBrK2Ml3mw5Mad
uU7i919gk2pD0rrUAmBeoudo24ly/KeZujR+5W7eXzPM+kobs7tWr9f/Lj3tWBkM
77//0Fx4easW6owzAmDNRUYa4v24qaRULL0CZAGTE6b/b4+LkSoTtM+8fv59/pUC
AwEAAaNTMFEwHQYDVR0OBBYEFCgsLHQTo2hzYze07VBJEiNgNQSsMB8GA1UdIwQY
MBaAFCgsLHQTo2hzYze07VBJEiNgNQSsMA8GA1UdEwEB/wQFMAMBAf8wDQYJKoZI
hvcNAQELBQADggEBACoPr0xicslhscxFBzd5xWJlZ7KznFpC1v03XWMY+Ty7PPhD
R+Epfu78QiiAiy5PcoU9NUkulznsU3lyX3ujGcJHr49FdPvkNMpWeDzeLzUMfszQ
VJ8pnzToUaOJKOzZki7nC6dRS3IEztW8b7Zzt6RAQ9A6WEC/7ph2Wm8p3laBzpm/
xhLTRCZPhzNq8xhHlhejFSxMIaNRsHCO2B5KWDxW5jSC3OJOJnR33BPHef6dLJ+N
lZk3NhkV6entW8Oes/BPh0j9EFXhd3Ddam2wV6G8RpaP2pQGOssdrGm//w87a3bm
G7ksyDhvKXPeDla1KJ3qp8ohl2FQuQbvuGG5tWw=
-----END CERTIFICATE-----
";

/// Connection details for the TLS-enabled server started by
/// `ci/infinispan-tls/setup.sh`, kept separate from the plain-TCP fixture
/// since the two run on different ports with different certificates.
fn tls_ca_certificate() -> Vec<u8> {
    let path = env_or(
        "INFINISPAN_TLS_CA_CERT",
        "../ci/infinispan-tls/generated/ca-cert.pem",
    );
    std::fs::read(&path).unwrap_or_else(|err| {
        panic!("read CA cert at {path} (run ci/infinispan-tls/setup.sh first): {err}")
    })
}

/// The `TlsConfig` every `connect_tls*` helper below needs, factored out
/// since it is otherwise identical in each one.
fn tls_config() -> TlsConfig {
    TlsConfig {
        server_name: env_or("INFINISPAN_TLS_SERVER_NAME", "localhost"),
        ca_certificate: Some(tls_ca_certificate()),
        client_identity: None,
    }
}

async fn connect_tls() -> HotRodConnection {
    let addr = env_or("INFINISPAN_TLS_ADDR", "127.0.0.1:21222");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let mut conn = HotRodConnection::connect_tls(&addr, "", &tls_config())
        .await
        .expect("connect_tls");
    conn.authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");
    conn
}

/// Same as `connect_tls`, but with SCRAM-SHA-512 instead of PLAIN:
/// confirms SASL negotiation works the same way inside a TLS tunnel as
/// it does over plain TCP (`connect_with_scram`), rather than assuming
/// it because the two layers are independent.
async fn connect_tls_with_scram() -> HotRodConnection {
    let addr = env_or("INFINISPAN_TLS_ADDR", "127.0.0.1:21222");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let mut conn = HotRodConnection::connect_tls(&addr, "", &tls_config())
        .await
        .expect("connect_tls");
    conn.authenticate_scram(&user, &pass)
        .await
        .expect("authenticate with SCRAM-SHA-512 over TLS");
    conn
}

/// Same as `connect_client`, but over TLS: a `HotRodClient`/`RemoteCache`
/// pair instead of a bare `HotRodConnection`, needed for `listen`/
/// `listen_with`, which only exist on `RemoteCache`.
async fn connect_client_tls() -> RemoteCache {
    let addr: SocketAddr = env_or("INFINISPAN_TLS_ADDR", "127.0.0.1:21222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect_tls(&[addr], tls_config())
        .await
        .expect("connect_tls");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");
    client.cache("")
}

/// Seed addresses for a multi-node cluster, needed only by the
/// `cluster_*` tests below: hash-aware routing has nothing to route to
/// on the single-node fixture the other tests in this file use. Point this
/// at a local cluster with a `<distributed-cache>` (see
/// `docs/adr/0003-hash-aware-routing-scope.md`).
fn cluster_seed_addrs() -> Vec<SocketAddr> {
    env_or(
        "INFINISPAN_CLUSTER_ADDRS",
        "127.0.0.1:11222,127.0.0.1:11322",
    )
    .split(',')
    .map(|addr| addr.trim().parse().expect("valid socket address"))
    .collect()
}

fn cluster_cache_name() -> String {
    env_or("INFINISPAN_CLUSTER_CACHE", "distributed")
}

async fn connect_cluster() -> RemoteCache {
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&cluster_seed_addrs())
        .await
        .expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");
    client.cache(cluster_cache_name())
}

#[tokio::test]
#[ignore]
async fn cluster_put_get_remove_roundtrip() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;

    cluster
        .put(
            b"ci-cluster-key",
            b"ci-cluster-value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");

    let value = cluster.get(b"ci-cluster-key").await.expect("get");
    assert_eq!(value, Some(b"ci-cluster-value".to_vec()));

    let removed = cluster.remove(b"ci-cluster-key").await.expect("remove");
    assert!(removed);

    let value = cluster
        .get(b"ci-cluster-key")
        .await
        .expect("get after remove");
    assert_eq!(value, None);
}

/// Distinct keys hash to different segments, so this exercises routing to
/// more than one node's connection rather than always the seed. Whether
/// each request actually lands on the computed primary owner (as opposed to
/// landing correctly only via a server-side redirect) is confirmed manually
/// by watching each node's stats while this test runs, per
/// `docs/adr/0003-hash-aware-routing-scope.md`.
#[tokio::test]
#[ignore]
async fn cluster_routes_many_keys_to_their_owners() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;

    let keys: Vec<Vec<u8>> = (0..50)
        .map(|i| format!("ci-cluster-routing-{i}").into_bytes())
        .collect();

    for key in &keys {
        cluster
            .put(key, b"value", Expiration::Default, Expiration::Default)
            .await
            .unwrap_or_else(|err| panic!("put {key:?}: {err}"));
    }

    for key in &keys {
        let value = cluster
            .get(key)
            .await
            .unwrap_or_else(|err| panic!("get {key:?}: {err}"));
        assert_eq!(value, Some(b"value".to_vec()));
    }

    for key in &keys {
        let removed = cluster
            .remove(key)
            .await
            .unwrap_or_else(|err| panic!("remove {key:?}: {err}"));
        assert!(removed);
    }
}

#[tokio::test]
#[ignore]
async fn put_get_remove_roundtrip() {
    let _guard = lock_live_server();
    let mut conn = connect().await;

    conn.put(
        b"ci-key",
        b"ci-value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let value = conn.get(b"ci-key").await.expect("get");
    assert_eq!(value, Some(b"ci-value".to_vec()));

    let removed = conn.remove(b"ci-key").await.expect("remove");
    assert!(removed);

    let value = conn.get(b"ci-key").await.expect("get after remove");
    assert_eq!(value, None);
}

#[tokio::test]
#[ignore]
async fn scram_authenticated_connection_can_put_get_remove() {
    let _guard = lock_live_server();
    let mut conn = connect_with_scram().await;

    conn.put(
        b"ci-scram-key",
        b"ci-scram-value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let value = conn.get(b"ci-scram-key").await.expect("get");
    assert_eq!(value, Some(b"ci-scram-value".to_vec()));

    let removed = conn.remove(b"ci-scram-key").await.expect("remove");
    assert!(removed);
}

/// SCRAM-SHA-256 from the URI, which goes through the builder, the client
/// and the connection; the wrong password proves that the server checks
/// the proof (ADR 0047).
#[tokio::test]
#[ignore]
async fn scram_sha_256_authenticates_and_rejects_a_wrong_password() {
    let _guard = lock_live_server();
    let addr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let uri = format!("hotrod://{user}:{pass}@{addr}?sasl_mechanism=SCRAM-SHA-256");
    let client = ClientBuilder::from_uri(&uri)
        .expect("a valid URI")
        .connect()
        .await
        .expect("authenticate with SCRAM-SHA-256");
    let cache = client.cache("");
    cache
        .put(
            b"ci-scram-256-key",
            b"value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");
    assert!(cache.remove(b"ci-scram-256-key").await.expect("remove"));

    let mut conn = HotRodConnection::connect(&addr, "").await.expect("connect");
    let wrong = conn.authenticate_scram_sha256(&user, "wrong").await;
    assert!(matches!(wrong, Err(Error::Server { .. })), "{wrong:?}");
}

#[tokio::test]
#[ignore]
async fn digest_authenticated_connection_can_put_get_remove() {
    let _guard = lock_live_server();
    let mut conn = connect_with_digest().await;

    conn.put(
        b"ci-digest-key",
        b"ci-digest-value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let value = conn.get(b"ci-digest-key").await.expect("get");
    assert_eq!(value, Some(b"ci-digest-value".to_vec()));

    let removed = conn.remove(b"ci-digest-key").await.expect("remove");
    assert!(removed);
}

/// Requires the TLS-enabled server from `ci/infinispan-tls/setup.sh`,
/// separate from the plain-TCP fixture the other tests in this file use.
#[tokio::test]
#[ignore]
async fn tls_put_get_remove_roundtrip() {
    let _guard = lock_live_server();
    let mut conn = connect_tls().await;

    conn.put(
        b"ci-tls-key",
        b"ci-tls-value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let value = conn.get(b"ci-tls-key").await.expect("get");
    assert_eq!(value, Some(b"ci-tls-value".to_vec()));

    let removed = conn.remove(b"ci-tls-key").await.expect("remove");
    assert!(removed);

    let value = conn.get(b"ci-tls-key").await.expect("get after remove");
    assert_eq!(value, None);
}

/// Same server as `tls_put_get_remove_roundtrip`, configured with a CA that
/// never signed its certificate: proves `connect_tls` actually verifies the
/// chain instead of accepting any certificate the server happens to present.
#[tokio::test]
#[ignore]
async fn tls_connect_rejects_a_server_certificate_signed_by_an_untrusted_ca() {
    let _guard = lock_live_server();
    let addr = env_or("INFINISPAN_TLS_ADDR", "127.0.0.1:21222");
    let tls = TlsConfig {
        server_name: env_or("INFINISPAN_TLS_SERVER_NAME", "localhost"),
        ca_certificate: Some(UNRELATED_CA_CERTIFICATE.to_vec()),
        client_identity: None,
    };

    let result = HotRodConnection::connect_tls(&addr, "", &tls).await;
    assert!(result.is_err());
}

/// SASL negotiation (SCRAM-SHA-512 here) running inside a TLS tunnel: a
/// real combined deployment configuration, not just the PLAIN/TLS
/// combination `tls_put_get_remove_roundtrip` already covers.
#[tokio::test]
#[ignore]
async fn tls_scram_authenticated_connection_can_put_get_remove() {
    let _guard = lock_live_server();
    let mut conn = connect_tls_with_scram().await;

    conn.put(
        b"ci-tls-scram-key",
        b"value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let value = conn.get(b"ci-tls-scram-key").await.expect("get");
    assert_eq!(value, Some(b"value".to_vec()));

    let removed = conn.remove(b"ci-tls-scram-key").await.expect("remove");
    assert!(removed);
}

/// A URI for the server of `ci/infinispan-tls` that offers only EXTERNAL,
/// with the client certificate `name` from the fixture.
fn tls_external_uri(name: &str) -> String {
    let dir = env_or("INFINISPAN_TLS_CERT_DIR", "../ci/infinispan-tls/generated");
    format!(
        "hotrods://{}?sasl_mechanism=EXTERNAL&sni_host=localhost&trust_ca={dir}/ca-cert.pem\
         &client_cert={dir}/{name}-cert.pem&client_key={dir}/{name}-key.pem",
        env_or("INFINISPAN_TLS_EXTERNAL_ADDR", "127.0.0.1:21223"),
    )
}

/// EXTERNAL: the server takes the user from the client certificate, and
/// every pooled connection authenticates the same way (ADR 0047).
#[tokio::test]
#[ignore]
async fn tls_external_authenticates_with_the_client_certificate() {
    let _guard = lock_live_server();
    let client = ClientBuilder::from_uri(&tls_external_uri("client"))
        .expect("a valid URI")
        .connect()
        .await
        .expect("authenticate with EXTERNAL");
    let cache = client.cache("");
    cache
        .put(
            b"ci-tls-external-key",
            b"value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");
    assert_eq!(
        cache
            .get(b"ci-tls-external-key")
            .await
            .expect("get")
            .as_deref(),
        Some(&b"value"[..])
    );
    cache.remove(b"ci-tls-external-key").await.expect("remove");
}

/// The same CA signed this certificate, but it is not in the server's
/// trust store.
#[tokio::test]
#[ignore]
async fn tls_external_rejects_a_certificate_the_server_does_not_trust() {
    let _guard = lock_live_server();
    let result = ClientBuilder::from_uri(&tls_external_uri("stranger"))
        .expect("a valid URI")
        .connect()
        .await;
    let err = result.expect_err("an untrusted certificate must not authenticate");
    println!("rejected with: {err}");
}

/// `hotrods://` with `trust_ca` and `sni_host`: `from_uri` reads the CA
/// file and checks the server certificate against it and that name
/// (ADR 0037).
#[tokio::test]
#[ignore]
async fn tls_builder_from_uri_connects_over_tls() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_TLS_ADDR", "127.0.0.1:21222")
        .parse()
        .expect("valid socket address");
    let ca = env_or(
        "INFINISPAN_TLS_CA_CERT",
        "../ci/infinispan-tls/generated/ca-cert.pem",
    );
    let uri = format!(
        "hotrods://{}:{}@{}?trust_ca={}&sni_host={}",
        env_or("INFINISPAN_USER", "testuser"),
        env_or("INFINISPAN_PASS", "testpass"),
        addr,
        ca,
        env_or("INFINISPAN_TLS_SERVER_NAME", "localhost"),
    );
    let client = ClientBuilder::from_uri(&uri)
        .expect("a valid URI")
        .connect()
        .await
        .expect("connect over TLS from the URI");

    let cache = client.cache("");
    cache
        .put(
            b"ci-tls-uri-key",
            b"value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");
    assert_eq!(
        cache.get(b"ci-tls-uri-key").await.expect("get").as_deref(),
        Some(&b"value"[..])
    );
    cache.remove(b"ci-tls-uri-key").await.expect("remove");
}

/// Same shape as `listener_receives_created_and_removed_events_in_order`,
/// over TLS instead: `RemoteCache::listen_with` opens its own connection
/// (see `listener.rs`'s module docs), a separate code path from the one
/// `tls_put_get_remove_roundtrip` already exercises, so it is worth
/// confirming directly that it also honors the client's TLS config
/// rather than assuming it from `open_and_authenticate` passing `tls`
/// through uniformly.
#[tokio::test]
#[ignore]
async fn tls_listener_receives_created_and_removed_events_in_order() {
    let _guard = lock_live_server();
    let cache = connect_client_tls().await;
    let mut conn = connect_tls().await;

    conn.remove(b"ci-tls-listener-key").await.expect("cleanup");

    let mut listener = cache.listen().await.expect("listen");

    conn.put(
        b"ci-tls-listener-key",
        b"value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");
    conn.remove(b"ci-tls-listener-key").await.expect("remove");

    match listener.next().await.expect("created event").expect("ok") {
        CacheEvent::Created { key, .. } => assert_eq!(key, b"ci-tls-listener-key"),
        other => panic!("expected Created, got {other:?}"),
    }
    match listener.next().await.expect("removed event").expect("ok") {
        CacheEvent::Removed { key, .. } => assert_eq!(key, b"ci-tls-listener-key"),
        other => panic!("expected Removed, got {other:?}"),
    }

    listener.close().await.expect("close");
}

#[tokio::test]
#[ignore]
async fn put_if_absent_only_stores_when_missing() {
    let _guard = lock_live_server();
    let mut conn = connect().await;
    conn.remove(b"ci-put-if-absent").await.expect("cleanup");

    let stored = conn
        .put_if_absent(
            b"ci-put-if-absent",
            b"first",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put_if_absent");
    assert!(stored);

    let stored_again = conn
        .put_if_absent(
            b"ci-put-if-absent",
            b"second",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put_if_absent again");
    assert!(!stored_again);

    let value = conn.get(b"ci-put-if-absent").await.expect("get");
    assert_eq!(value, Some(b"first".to_vec()));

    conn.remove(b"ci-put-if-absent").await.expect("cleanup");
}

#[tokio::test]
#[ignore]
async fn replace_only_writes_when_key_exists() {
    let _guard = lock_live_server();
    let mut conn = connect().await;
    conn.remove(b"ci-replace").await.expect("cleanup");

    let replaced_missing = conn
        .replace(
            b"ci-replace",
            b"value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("replace on missing key");
    assert!(!replaced_missing);

    conn.put(
        b"ci-replace",
        b"original",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let replaced = conn
        .replace(
            b"ci-replace",
            b"updated",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("replace");
    assert!(replaced);

    let value = conn.get(b"ci-replace").await.expect("get");
    assert_eq!(value, Some(b"updated".to_vec()));

    conn.remove(b"ci-replace").await.expect("cleanup");
}

#[tokio::test]
#[ignore]
async fn versioned_replace_and_remove_detect_staleness() {
    let _guard = lock_live_server();
    let mut conn = connect().await;
    conn.remove(b"ci-versioned").await.expect("cleanup");

    conn.put(
        b"ci-versioned",
        b"v1",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let versioned = conn
        .get_with_version(b"ci-versioned")
        .await
        .expect("get_with_version")
        .expect("entry should exist");
    assert_eq!(versioned.value, b"v1");

    // A write from elsewhere changes the version before the versioned call
    // below runs, so that call must be rejected as stale.
    conn.put(
        b"ci-versioned",
        b"v2",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("concurrent put");

    let stale_replace = conn
        .replace_if_unmodified(
            b"ci-versioned",
            b"v3",
            versioned.version,
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("replace_if_unmodified");
    assert_eq!(stale_replace, VersionedResult::Stale);

    let current = conn
        .get_with_version(b"ci-versioned")
        .await
        .expect("get_with_version")
        .expect("entry should exist");
    assert_eq!(current.value, b"v2");

    let applied_replace = conn
        .replace_if_unmodified(
            b"ci-versioned",
            b"v3",
            current.version,
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("replace_if_unmodified");
    assert_eq!(applied_replace, VersionedResult::Success);

    let value = conn.get(b"ci-versioned").await.expect("get");
    assert_eq!(value, Some(b"v3".to_vec()));

    let final_version = conn
        .get_with_version(b"ci-versioned")
        .await
        .expect("get_with_version")
        .expect("entry should exist");

    let stale_remove = conn
        .remove_if_unmodified(b"ci-versioned", final_version.version.wrapping_add(1))
        .await
        .expect("remove_if_unmodified");
    assert_eq!(stale_remove, VersionedResult::Stale);

    let removed = conn
        .remove_if_unmodified(b"ci-versioned", final_version.version)
        .await
        .expect("remove_if_unmodified");
    assert_eq!(removed, VersionedResult::Success);

    let value = conn.get(b"ci-versioned").await.expect("get after remove");
    assert_eq!(value, None);

    let missing_remove = conn
        .remove_if_unmodified(b"ci-versioned", final_version.version)
        .await
        .expect("remove_if_unmodified on missing key");
    assert_eq!(missing_remove, VersionedResult::NotFound);
}

#[tokio::test]
#[ignore]
async fn contains_key_reflects_presence() {
    let _guard = lock_live_server();
    let mut conn = connect().await;
    conn.remove(b"ci-contains-key").await.expect("cleanup");

    let missing = conn
        .contains_key(b"ci-contains-key")
        .await
        .expect("contains_key on missing key");
    assert!(!missing);

    conn.put(
        b"ci-contains-key",
        b"value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let present = conn
        .contains_key(b"ci-contains-key")
        .await
        .expect("contains_key on existing key");
    assert!(present);

    conn.remove(b"ci-contains-key").await.expect("cleanup");
}

#[tokio::test]
#[ignore]
async fn ping_succeeds_against_a_live_server() {
    let _guard = lock_live_server();
    let mut conn = connect().await;
    conn.ping().await.expect("ping");
}

#[tokio::test]
#[ignore]
async fn stats_returns_node_statistics() {
    let _guard = lock_live_server();
    let mut conn = connect().await;

    let stats = conn.stats().await.expect("stats");
    assert!(
        !stats.is_empty(),
        "a live server should report at least one statistic"
    );
}

#[tokio::test]
#[ignore]
async fn size_and_clear_reflect_cache_contents() {
    let _guard = lock_live_server();
    let mut conn = connect().await;

    conn.put(
        b"ci-size-clear",
        b"value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let size_before = conn.size().await.expect("size");
    assert!(size_before >= 1, "the key just put should be counted");

    conn.clear().await.expect("clear");

    let size_after = conn.size().await.expect("size after clear");
    assert_eq!(size_after, 0);

    let value = conn.get(b"ci-size-clear").await.expect("get after clear");
    assert_eq!(value, None);
}

#[tokio::test]
#[ignore]
async fn get_all_and_put_all_roundtrip() {
    let _guard = lock_live_server();
    let mut conn = connect().await;

    let keys: Vec<Vec<u8>> = (0..5)
        .map(|i| format!("ci-bulk-{i}").into_bytes())
        .collect();
    for key in &keys {
        conn.remove(key).await.expect("cleanup");
    }

    let entries: Vec<(Vec<u8>, Vec<u8>)> = keys
        .iter()
        .map(|key| {
            (
                key.clone(),
                format!("value-for-{}", String::from_utf8_lossy(key)).into_bytes(),
            )
        })
        .collect();

    conn.put_all(entries.clone(), Expiration::Default, Expiration::Default)
        .await
        .expect("put_all");

    let fetched = conn.get_all(keys.clone()).await.expect("get_all");
    assert_eq!(fetched.len(), keys.len());
    for (key, value) in &entries {
        assert_eq!(fetched.get(key), Some(value));
    }

    for key in &keys {
        conn.remove(key).await.expect("cleanup");
    }
}

#[tokio::test]
#[ignore]
async fn typed_cache_put_get_remove_roundtrip_with_utf8_marshaller() {
    let _guard = lock_live_server();
    let cache = connect_client().await;
    let typed = cache.typed(Utf8Marshaller, Utf8Marshaller);

    let key = "ci-typed-key".to_string();
    let value = "valor com acento".to_string();

    typed.remove(&key).await.expect("cleanup");

    typed
        .put(&key, &value, Expiration::Default, Expiration::Default)
        .await
        .expect("put");

    let fetched = typed.get(&key).await.expect("get");
    assert_eq!(fetched, Some(value));

    let removed = typed.remove(&key).await.expect("remove");
    assert!(removed);

    let fetched = typed.get(&key).await.expect("get after remove");
    assert_eq!(fetched, None);
}

#[tokio::test]
#[ignore]
async fn query_round_trips_against_a_real_server_after_registering_a_schema() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    client
        .register_proto_schema(
            "live-server-test.proto",
            "package live_server_test;\nmessage Widget {\n   optional string name = 1;\n}\n",
        )
        .await
        .expect("register schema");

    // No `Widget` was ever stored (and this crate has no Protobuf
    // marshaller of its own to store one with, per
    // docs/adr/0013-remote-query.md): this only exercises the wire
    // round-trip itself (the query envelope's own Protobuf encoding,
    // real against a real server, not just this crate's own fake one)
    // and schema registration, both confirmed empirically to need
    // `application/x-protostream` declared, never that an entry is
    // actually found.
    let result = client
        .cache("")
        .query("FROM live_server_test.Widget")
        .execute()
        .await
        .expect("query should round-trip against a real server");

    assert_eq!(result.rows, Vec::new());
    assert_eq!(result.hit_count, 0);
}

#[tokio::test]
#[ignore]
async fn query_stream_and_execute_statement_round_trip_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    client
        .register_proto_schema(
            "live-server-test.proto",
            "package live_server_test;\nmessage Widget {\n   optional string name = 1;\n}\n",
        )
        .await
        .expect("register schema");

    // Same scope decision as `query_round_trips_against_a_real_server_...`
    // above (no Protobuf marshaller of this crate's own to store a real
    // `Widget` with): this exercises `stream`'s and `execute_statement`'s
    // own repeated `QueryRequest`/`QueryResponse` round trip against a
    // real server (`docs/adr/0024-remote-query-streaming.md`), not that
    // either one finds or affects any entry.
    let cache = client.cache("");
    let mut stream = cache.query("FROM live_server_test.Widget").stream(2);
    let first_row = stream
        .next_row()
        .await
        .expect("stream should round-trip against a real server");
    assert_eq!(first_row, None);
    assert_eq!(stream.hit_count(), 0);

    let affected = cache
        .query("DELETE FROM live_server_test.Widget")
        .execute_statement()
        .await
        .expect("execute_statement should round-trip against a real server");
    assert_eq!(affected, 0);

    // With a named parameter: Infinispan 16 rejected this while the
    // request wrote hitCountAccuracy ahead of the parameters (#196).
    let affected = cache
        .query("DELETE FROM live_server_test.Widget WHERE name = :name")
        .param("name", QueryValue::String("x".to_string()))
        .execute_statement()
        .await
        .expect("a statement with a named parameter should run");
    assert_eq!(affected, 0);
}

/// A minimal cache configuration fragment, confirmed against a real
/// server to need no enclosing `<infinispan>`/`<cache-container>` or
/// `name` attribute (the task's own `name` parameter supplies that):
/// the server rejected both `org.infinispan.DIST_SYNC` and
/// `org.infinispan.LOCAL` as "no such template", so templates appear
/// not to be preregistered on this image without extra configuration.
/// A definition sidesteps that assumption entirely.
const ADMIN_TEST_CACHE_DEFINITION: &str =
    "<distributed-cache><encoding media-type=\"application/octet-stream\"/></distributed-cache>";

#[tokio::test]
#[ignore]
async fn administration_create_cache_names_and_remove_round_trip_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    let cache_name = "ci-admin-test-cache";

    // Best-effort cleanup from a previous run that may have failed
    // partway through: removing a cache that does not exist is not
    // confirmed to be an error either way (the research for
    // docs/adr/0014-remote-administration.md found no documented or
    // tested behavior for it), so this ignores whatever comes back.
    let _ = client.administration().remove_cache(cache_name).await;

    client
        .administration()
        .with_flags([AdminFlag::Volatile])
        .create_cache(
            cache_name,
            CacheConfig::Definition(ADMIN_TEST_CACHE_DEFINITION.to_string()),
        )
        .await
        .expect("create_cache should succeed against a real server");

    let names = client
        .administration()
        .cache_names()
        .await
        .expect("cache_names should succeed");
    assert!(
        names.contains(&cache_name.to_string()),
        "expected {cache_name:?} in {names:?}"
    );

    // get_or_create_cache must not fail just because the cache
    // already exists.
    client
        .administration()
        .get_or_create_cache(
            cache_name,
            CacheConfig::Definition(ADMIN_TEST_CACHE_DEFINITION.to_string()),
        )
        .await
        .expect("get_or_create_cache should succeed on an existing cache");

    client
        .administration()
        .remove_cache(cache_name)
        .await
        .expect("remove_cache should succeed against a real server");

    let names = client
        .administration()
        .cache_names()
        .await
        .expect("cache_names should succeed after removal");
    assert!(
        !names.contains(&cache_name.to_string()),
        "expected {cache_name:?} to be gone from {names:?}"
    );
}

/// Moves an alias that one cache's configuration already declares to
/// another cache. Unlike assigning a new alias, this works on every server
/// series since 15.1, and is what the server's own `HotRodAdmin#testAlias`
/// covers.
#[tokio::test]
#[ignore]
async fn assign_alias_moves_an_existing_alias_to_another_cache() {
    if !server_has("the assignAlias task", (15, 1)) {
        return;
    }
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain(
            "",
            &env_or("INFINISPAN_USER", "testuser"),
            &env_or("INFINISPAN_PASS", "testpass"),
        )
        .await
        .expect("authenticate");
    let admin = client.administration();
    let (first, second, alias) = (
        "ci-alias-move-first",
        "ci-alias-move-second",
        "ci-alias-move",
    );

    // Best-effort cleanup from a previous run that failed partway.
    let _ = admin.remove_cache(first).await;
    let _ = admin.remove_cache(second).await;

    let definition = |aliases: &str| {
        format!(
            "<distributed-cache{aliases}><encoding media-type=\"application/octet-stream\"/></distributed-cache>"
        )
    };
    admin
        .create_cache(
            first,
            CacheConfig::Definition(definition(&format!(" aliases=\"{alias}\""))),
        )
        .await
        .expect("create the cache that declares the alias");
    admin
        .create_cache(second, CacheConfig::Definition(definition("")))
        .await
        .expect("create the cache the alias moves to");

    let put = |cache: &'static str, value: &'static [u8]| {
        let cache = client.cache(cache);
        async move {
            cache
                .put(b"key", value, Expiration::Default, Expiration::Default)
                .await
                .expect("put");
        }
    };
    put(first, b"first").await;
    put(second, b"second").await;

    let through_alias = client.cache(alias);
    assert_eq!(
        through_alias.get(b"key").await.expect("get").as_deref(),
        Some(&b"first"[..])
    );

    admin
        .assign_alias(alias, second)
        .await
        .expect("moving an existing alias should succeed");
    assert_eq!(
        through_alias.get(b"key").await.expect("get").as_deref(),
        Some(&b"second"[..]),
        "the alias should now point at the second cache"
    );

    let _ = admin.remove_cache(first).await;
    let _ = admin.remove_cache(second).await;
}

#[tokio::test]
#[ignore]
async fn administration_additional_tasks_round_trip_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    let cache_name = "ci-admin-extra-test-cache";
    let alias_name = "ci-admin-extra-test-alias";
    let template_name = "ci-admin-extra-test-template";
    let from_template_name = "ci-admin-extra-test-from-template";

    // Best-effort cleanup from a previous run that may have failed
    // partway through, same rationale as the administration test above.
    let _ = client
        .administration()
        .remove_cache(from_template_name)
        .await;
    let _ = client.administration().remove_template(template_name).await;
    let _ = client.administration().remove_cache(cache_name).await;

    client
        .administration()
        .create_cache(
            cache_name,
            CacheConfig::Definition(ADMIN_TEST_CACHE_DEFINITION.to_string()),
        )
        .await
        .expect("create_cache should succeed");

    client
        .administration()
        .update_configuration_attribute(cache_name, "clustering.remote-timeout", "30000")
        .await
        .expect("update_configuration_attribute should succeed against a real server");

    // The assignAlias task first appears in 15.1. From 15.2.6 on, the
    // server rejects an alias no cache has yet (ISPN000436), a regression
    // from its fix for upstream issue #15190; see ADR 0028. The 15.2 image
    // is the newest 15.2 patch, so this part runs against 15.1 only.
    // Reassigning an existing alias still works everywhere, and is
    // covered by the next test.
    if server_has("the assignAlias task", (15, 1)) && server_series() < (15, 2) {
        client
            .administration()
            .assign_alias(alias_name, cache_name)
            .await
            .expect("assign_alias should succeed against a real server");

        // A write through the alias must be visible under the original
        // cache name: this confirms the alias actually points at the same
        // cache, not just that the task returned without error.
        client
            .cache(alias_name)
            .put(
                b"alias-key",
                b"alias-value",
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("put through the alias should succeed");
        let value = client
            .cache(cache_name)
            .get(b"alias-key")
            .await
            .expect("get should succeed")
            .expect("value written through the alias should be visible under the real cache name");
        assert_eq!(value, b"alias-value".to_vec());
    } else if server_series() >= (15, 2) {
        eprintln!("skipped: assigning a new alias, which Infinispan 15.2.6 and newer reject");
    }

    client
        .administration()
        .create_template(template_name, Some(ADMIN_TEST_CACHE_DEFINITION))
        .await
        .expect("create_template should succeed against a real server");

    client
        .administration()
        .create_cache(
            from_template_name,
            CacheConfig::Template(template_name.to_string()),
        )
        .await
        .expect("create_cache from the just-created template should succeed");

    client
        .administration()
        .remove_cache(from_template_name)
        .await
        .expect("remove_cache should succeed");

    client
        .administration()
        .remove_template(template_name)
        .await
        .expect("remove_template should succeed against a real server");

    client
        .administration()
        .remove_cache(cache_name)
        .await
        .expect("remove_cache should succeed");
}

/// Schema for `administration_reindex_and_update_index_schema_round_trip_against_a_real_server`:
/// `@@cache@reindex`/`@@cache@updateindexschema` both require a cache
/// actually configured with indexing, confirmed empirically (both tasks
/// fail against a plain cache with a server error naming the missing
/// index), which `ADMIN_TEST_CACHE_DEFINITION` above deliberately is not,
/// to keep that test's scope to the four tasks that do not need one.
const ADMIN_INDEXED_SCHEMA: &str = "package live_server_admin_test;\n/** @Indexed */\nmessage IndexedWidget {\n   /** @Basic */\n   optional string name = 1;\n}\n";

const ADMIN_INDEXED_CACHE_DEFINITION: &str = "<distributed-cache><encoding media-type=\"application/x-protostream\"/><indexing><indexed-entities><indexed-entity>live_server_admin_test.IndexedWidget</indexed-entity></indexed-entities></indexing></distributed-cache>";

#[tokio::test]
#[ignore]
async fn administration_reindex_and_update_index_schema_round_trip_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    client
        .register_proto_schema("live-server-admin-test.proto", ADMIN_INDEXED_SCHEMA)
        .await
        .expect("register schema");

    let cache_name = "ci-admin-indexed-test-cache";
    let _ = client.administration().remove_cache(cache_name).await;
    client
        .administration()
        .create_cache(
            cache_name,
            CacheConfig::Definition(ADMIN_INDEXED_CACHE_DEFINITION.to_string()),
        )
        .await
        .expect("create_cache with indexing should succeed");

    client
        .administration()
        .reindex_cache(cache_name)
        .await
        .expect("reindex_cache should succeed against a real indexed cache");

    client
        .administration()
        .update_index_schema(cache_name)
        .await
        .expect("update_index_schema should succeed against a real indexed cache");

    client
        .administration()
        .remove_cache(cache_name)
        .await
        .expect("remove_cache should succeed");
}

#[tokio::test]
#[ignore]
async fn strong_counter_round_trips_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    let counters = client.counters();
    let counter_name = "ci-strong-counter";

    // Best-effort cleanup from a previous run that may have failed
    // partway through.
    let _ = counters.strong_counter(counter_name).remove().await;

    let created = counters
        .define(
            counter_name,
            CounterConfiguration {
                counter_type: CounterType::BoundedStrong {
                    lower_bound: 0,
                    upper_bound: 10,
                },
                initial_value: 5,
                storage: Storage::Volatile,
            },
        )
        .await
        .expect("define should succeed against a real server");
    assert!(created, "expected the counter to be created now");
    assert!(
        !counters
            .define(
                counter_name,
                CounterConfiguration {
                    counter_type: CounterType::UnboundedStrong,
                    initial_value: 0,
                    storage: Storage::Volatile,
                },
            )
            .await
            .expect("defining an existing counter should not error"),
        "defining an existing counter should report that it was not created"
    );

    assert!(counters.is_defined(counter_name).await.expect("is_defined"));
    assert!(!counters
        .is_defined("ci-strong-counter-does-not-exist")
        .await
        .expect("is_defined on a missing counter should not error"));

    let config = counters
        .get_configuration(counter_name)
        .await
        .expect("get_configuration")
        .expect("configuration should be present");
    assert_eq!(
        config.counter_type,
        CounterType::BoundedStrong {
            lower_bound: 0,
            upper_bound: 10
        }
    );

    let names = counters.names().await.expect("names");
    assert!(names.contains(&counter_name.to_string()));

    let strong = counters.strong_counter(counter_name);
    assert_eq!(strong.get_value().await.expect("get_value"), 5);
    assert_eq!(strong.increment_and_get().await.expect("increment"), 6);
    assert_eq!(strong.decrement_and_get().await.expect("decrement"), 5);
    assert_eq!(
        strong
            .compare_and_swap(5, 8)
            .await
            .expect("compare_and_swap"),
        5
    );
    assert!(strong.compare_and_set(8, 9).await.expect("compare_and_set"));
    assert!(!strong
        .compare_and_set(8, 9)
        .await
        .expect("compare_and_set should fail: current value is 9, not 8"));
    assert_eq!(strong.get_and_set(2).await.expect("get_and_set"), 9);
    assert_eq!(strong.get_value().await.expect("get_value"), 2);

    // The counter is bounded 0..=10: this pushes it past the upper
    // bound.
    let err = strong
        .add_and_get(100)
        .await
        .expect_err("expected CounterOutOfBounds");
    assert!(matches!(err, Error::CounterOutOfBounds));
    // The update fails, but the server moves the counter to the bound.
    assert_eq!(strong.get_value().await.expect("get_value at bound"), 10);

    strong.reset().await.expect("reset");
    assert_eq!(strong.get_value().await.expect("get_value after reset"), 5);

    // `remove` clears the counter's value but, confirmed against this
    // real server, does not undefine it: it stays defined and the
    // next read sees its configured initial value again, exactly as
    // `StrongCounter::remove`'s doc comment describes.
    strong.remove().await.expect("remove");
    assert!(counters
        .is_defined(counter_name)
        .await
        .expect("is_defined after remove"));
    assert_eq!(strong.get_value().await.expect("get_value after remove"), 5);

    // `Error::CounterNotFound` is reachable only for a name that was
    // genuinely never defined, since nothing in this protocol erases
    // a definition once made.
    let err = counters
        .strong_counter("ci-strong-counter-does-not-exist")
        .get_value()
        .await
        .expect_err("expected CounterNotFound for a name that was never defined");
    assert!(
        matches!(err, Error::CounterNotFound(name) if name == "ci-strong-counter-does-not-exist")
    );
}

#[tokio::test]
#[ignore]
async fn weak_counter_round_trips_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    let counters = client.counters();
    let counter_name = "ci-weak-counter";

    let _ = counters.weak_counter(counter_name).remove().await;

    counters
        .define(
            counter_name,
            CounterConfiguration {
                counter_type: CounterType::Weak {
                    concurrency_level: 16,
                },
                initial_value: 0,
                storage: Storage::Volatile,
            },
        )
        .await
        .expect("define should succeed against a real server");

    let weak = counters.weak_counter(counter_name);
    assert_eq!(weak.get_value().await.expect("get_value"), 0);

    weak.increment().await.expect("increment");
    weak.increment().await.expect("increment");
    weak.decrement().await.expect("decrement");
    assert_eq!(weak.get_value().await.expect("get_value"), 1);

    weak.reset().await.expect("reset");
    assert_eq!(weak.get_value().await.expect("get_value after reset"), 0);

    // Same confirmed behavior as the strong counter test: remove
    // clears the value, it does not undefine the counter.
    weak.remove().await.expect("remove");
    assert!(counters
        .is_defined(counter_name)
        .await
        .expect("is_defined after remove"));
    assert_eq!(weak.get_value().await.expect("get_value after remove"), 0);
}

#[tokio::test]
#[ignore]
async fn multimap_cache_round_trips_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    // Not a special cache type server-side (confirmed against a real
    // server, not just the Java client's source): a multimap cache
    // has to exist like any other named cache before it can be used.
    // Pre-provisioned in ci/infinispan/infinispan.xml, not created
    // here via administration: see that file's own comment for why
    // (a cache created and immediately used mid-test can hit a real,
    // unrelated topology quirk of this single-node server).
    let multimap = client.multimap_cache("multimap-test", true);
    assert!(multimap.supports_duplicates());

    let key = b"ci-multimap-key";

    // Best-effort cleanup from a previous run that may have failed
    // partway through.
    let _ = multimap.remove_key(key).await;

    assert_eq!(
        multimap.get(key).await.expect("get on a missing key"),
        Vec::<Vec<u8>>::new()
    );
    assert_eq!(
        multimap
            .get_with_metadata(key)
            .await
            .expect("get_with_metadata on a missing key"),
        None
    );
    assert!(!multimap
        .contains_key(key)
        .await
        .expect("contains_key on a missing key"));

    multimap
        .put(key, b"one", Expiration::Default, Expiration::Default)
        .await
        .expect("put");
    multimap
        .put(key, b"two", Expiration::Default, Expiration::Default)
        .await
        .expect("put");

    let mut values = multimap.get(key).await.expect("get");
    values.sort();
    assert_eq!(values, vec![b"one".to_vec(), b"two".to_vec()]);

    let entry = multimap
        .get_with_metadata(key)
        .await
        .expect("get_with_metadata")
        .expect("entry should be present");
    let mut entry_values = entry.values;
    entry_values.sort();
    assert_eq!(entry_values, vec![b"one".to_vec(), b"two".to_vec()]);

    assert!(multimap.contains_key(key).await.expect("contains_key"));
    assert!(multimap
        .contains_entry(key, b"one")
        .await
        .expect("contains_entry"));
    assert!(!multimap
        .contains_entry(key, b"three")
        .await
        .expect("contains_entry for a value that was never added"));
    assert!(multimap
        .contains_value(b"two")
        .await
        .expect("contains_value"));
    assert!(!multimap
        .contains_value(b"this-value-was-never-stored")
        .await
        .expect("contains_value for a value that was never added"));

    let size_before = multimap.size().await.expect("size");
    assert!(size_before >= 2);

    let removed = multimap
        .remove_entry(key, b"one")
        .await
        .expect("remove_entry");
    assert!(removed);
    let mut remaining = multimap.get(key).await.expect("get after remove_entry");
    remaining.sort();
    assert_eq!(remaining, vec![b"two".to_vec()]);

    let removed = multimap.remove_key(key).await.expect("remove_key");
    assert!(removed);
    assert_eq!(
        multimap.get(key).await.expect("get after remove_key"),
        Vec::<Vec<u8>>::new()
    );
    assert!(!multimap
        .remove_key(key)
        .await
        .expect("remove_key on an already-removed key"));
}

#[tokio::test]
#[ignore]
async fn transaction_commit_and_rollback_against_a_real_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    // Pre-provisioned as a transactional cache in
    // ci/infinispan/infinispan.xml: there is no opcode to configure
    // transactionality from the client, so an ordinary cache would
    // fail every prepare.
    let cache = client.cache("transactional-test");
    let key = b"ci-transaction-key";
    let _ = cache.remove(key).await;

    // A transaction's own writes are visible to its own later reads
    // without a round trip, and committing actually persists them.
    let mut tx = cache.begin_transaction();
    assert_eq!(tx.get(key).await.expect("get on a missing key"), None);
    tx.put(key, b"one", Expiration::Default, Expiration::Default);
    assert_eq!(
        tx.get(key).await.expect("read-your-own-write"),
        Some(b"one".to_vec())
    );
    tx.commit().await.expect("commit");
    assert_eq!(
        cache.get(key).await.expect("get after commit"),
        Some(b"one".to_vec())
    );

    // rollback() discards local state: nothing it recorded ever
    // reaches the server.
    let mut tx = cache.begin_transaction();
    tx.put(key, b"two", Expiration::Default, Expiration::Default);
    tx.rollback();
    assert_eq!(
        cache.get(key).await.expect("get after rollback"),
        Some(b"one".to_vec()),
        "a rolled-back transaction must not have changed the stored value"
    );

    // Write-skew: two transactions both read the same key, then both
    // try to write it. The one that commits first wins; the second
    // commit must be rejected rather than silently overwrite it.
    let mut tx1 = cache.begin_transaction();
    let mut tx2 = cache.begin_transaction();
    assert_eq!(tx1.get(key).await.expect("tx1 get"), Some(b"one".to_vec()));
    assert_eq!(tx2.get(key).await.expect("tx2 get"), Some(b"one".to_vec()));
    tx1.put(key, b"from-tx1", Expiration::Default, Expiration::Default);
    tx2.put(key, b"from-tx2", Expiration::Default, Expiration::Default);

    tx1.commit().await.expect("tx1 commit should win the race");
    let tx2_result = tx2.commit().await;
    assert!(
        matches!(tx2_result, Err(Error::TransactionRolledBack)),
        "tx2 read a now-stale version, so its commit must be rolled back, got {tx2_result:?}"
    );
    assert_eq!(
        cache.get(key).await.expect("get after the conflict"),
        Some(b"from-tx1".to_vec())
    );

    cache.remove(key).await.expect("cleanup");
}

/// The DR/alternate cluster's address, needed only by the
/// `multicluster_*` tests below: a genuinely independent second
/// server, not another node of the same cluster like
/// `cluster_seed_addrs` points at. See
/// `ci/infinispan-multicluster/setup.sh` for why
/// `ci/infinispan-cluster/`'s fixture would not do: its two nodes
/// share one logical cluster's data, so a failover test against them
/// could pass by accident.
fn multicluster_dr_addr() -> SocketAddr {
    env_or("INFINISPAN_DR_ADDR", "127.0.0.1:11233")
        .parse()
        .expect("valid socket address")
}

/// `switch_to_cluster` moved to a second, real, independent server:
/// confirmed by writing a key before the switch and finding it
/// absent after (the DR server has never seen it, unlike a second
/// node of the same real cluster, which would). Covers the
/// configuration and manual-switch API end to end against real
/// servers; `automatic_cluster_failover_completes_the_operation_on_a_live_alternate`
/// in `remote_cache.rs` already covers the automatic trigger itself
/// against a fake server, where killing a node mid-test is simply a
/// matter of never answering it, not something this live test needs
/// to replicate by actually stopping a container.
#[tokio::test]
#[ignore]
async fn multicluster_switch_to_cluster_moves_traffic_to_an_independent_server() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");
    client
        .add_cluster("dr", vec![multicluster_dr_addr()])
        .expect("add_cluster should succeed");

    let key = b"ci-multicluster-key";
    client
        .cache("")
        .put(
            key,
            b"primary-value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put against the primary cluster");

    assert_eq!(
        client.active_cluster_name(),
        HotRodClient::DEFAULT_CLUSTER_NAME
    );
    client
        .switch_to_cluster("dr")
        .expect("switch_to_cluster should succeed");
    assert_eq!(client.active_cluster_name(), "dr");

    // Authenticating again: switching clusters does not carry over
    // any pooled connection from the old one (there is none yet for
    // this new seed), and the DR server has its own independent SASL
    // realm, even though in this fixture it happens to accept the
    // same credentials.
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate against the dr cluster");

    let on_dr = client
        .cache("")
        .get(key)
        .await
        .expect("get against the dr cluster");
    assert_eq!(
        on_dr, None,
        "the dr cluster must not already have a key only ever written to the primary"
    );

    client
        .cache("")
        .put(key, b"dr-value", Expiration::Default, Expiration::Default)
        .await
        .expect("put against the dr cluster");

    client
        .switch_to_cluster(HotRodClient::DEFAULT_CLUSTER_NAME)
        .expect("switch_to_cluster back to the primary should succeed");
    assert_eq!(
        client.active_cluster_name(),
        HotRodClient::DEFAULT_CLUSTER_NAME
    );

    let back_on_primary = client
        .cache("")
        .get(key)
        .await
        .expect("get against the primary cluster after switching back");
    assert_eq!(
        back_on_primary,
        Some(b"primary-value".to_vec()),
        "the primary cluster's own value should still be there, untouched by the dr write"
    );
}

/// `docs/adr/0019-multicluster-listener-and-pool-cleanup.md`: a real
/// listener, registered against the primary cluster, must stop with a
/// terminal `Error::ListenerClusterSwitched` once `switch_to_cluster`
/// moves this client to the DR server, confirming the fake-server unit
/// test (`listener::tests::next_returns_a_terminal_error_once_the_cluster_generation_changes`)
/// against a real connection to a real, otherwise perfectly healthy
/// server: nothing about the connection itself fails here, only this
/// client's own choice to stop trusting it.
#[tokio::test]
#[ignore]
async fn multicluster_switch_to_cluster_terminates_a_listener_on_the_old_cluster() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");

    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");
    client
        .add_cluster("dr", vec![multicluster_dr_addr()])
        .expect("add_cluster should succeed");

    let mut listener = client
        .cache("")
        .listen()
        .await
        .expect("listen against the primary cluster");

    client
        .switch_to_cluster("dr")
        .expect("switch_to_cluster should succeed");

    let event = tokio::time::timeout(std::time::Duration::from_secs(5), listener.next())
        .await
        .expect("the switch must terminate the listener promptly, not hang");
    assert!(
        matches!(event, Some(Err(Error::ListenerClusterSwitched))),
        "expected a terminal ListenerClusterSwitched error, got {event:?}"
    );

    client
        .switch_to_cluster(HotRodClient::DEFAULT_CLUSTER_NAME)
        .expect("switch_to_cluster back to the primary should succeed");
}

#[tokio::test]
#[ignore]
async fn cluster_contains_key_reflects_presence() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;
    cluster
        .remove(b"ci-cluster-contains-key")
        .await
        .expect("cleanup");

    let missing = cluster
        .contains_key(b"ci-cluster-contains-key")
        .await
        .expect("contains_key on missing key");
    assert!(!missing);

    cluster
        .put(
            b"ci-cluster-contains-key",
            b"value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");

    let present = cluster
        .contains_key(b"ci-cluster-contains-key")
        .await
        .expect("contains_key on existing key");
    assert!(present);

    cluster
        .remove(b"ci-cluster-contains-key")
        .await
        .expect("cleanup");
}

#[tokio::test]
#[ignore]
async fn cluster_ping_succeeds_against_the_seed() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;
    cluster.ping().await.expect("ping");
}

#[tokio::test]
#[ignore]
async fn cluster_stats_returns_node_statistics() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;

    let stats = cluster.stats().await.expect("stats");
    assert!(
        !stats.is_empty(),
        "a live server should report at least one statistic"
    );
}

/// `size`/`clear` on `RemoteCache` always target the seed, but `clear` is
/// still cluster-wide: it wipes the same `distributed` cache
/// `cluster_routes_many_keys_to_their_owners` uses, so this relies on
/// `LIVE_SERVER_LOCK` the same as the non-cluster `size_and_clear` test does.
#[tokio::test]
#[ignore]
async fn cluster_size_and_clear_reflect_cache_contents() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;

    cluster
        .put(
            b"ci-cluster-size-clear",
            b"value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");

    let size_before = cluster.size().await.expect("size");
    assert!(size_before >= 1, "the key just put should be counted");

    cluster.clear().await.expect("clear");

    let size_after = cluster.size().await.expect("size after clear");
    assert_eq!(size_after, 0);

    let value = cluster
        .get(b"ci-cluster-size-clear")
        .await
        .expect("get after clear");
    assert_eq!(value, None);
}

#[tokio::test]
#[ignore]
async fn cluster_get_all_and_put_all_roundtrip() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;

    let keys: Vec<Vec<u8>> = (0..5)
        .map(|i| format!("ci-cluster-bulk-{i}").into_bytes())
        .collect();
    for key in &keys {
        cluster.remove(key).await.expect("cleanup");
    }

    let entries: Vec<(Vec<u8>, Vec<u8>)> = keys
        .iter()
        .map(|key| {
            (
                key.clone(),
                format!("value-for-{}", String::from_utf8_lossy(key)).into_bytes(),
            )
        })
        .collect();

    cluster
        .put_all(entries.clone(), Expiration::Default, Expiration::Default)
        .await
        .expect("put_all");

    let fetched = cluster.get_all(keys.clone()).await.expect("get_all");
    assert_eq!(fetched.len(), keys.len());
    for (key, value) in &entries {
        assert_eq!(fetched.get(key), Some(value));
    }

    for key in &keys {
        cluster.remove(key).await.expect("cleanup");
    }
}

/// `RemoteCache` methods take `&self` specifically so independent
/// operations can run concurrently instead of queuing behind one
/// `&mut self` borrow the way `HotRodCluster` used to force (ADR 0005,
/// #77). This fires `n` concurrent `get`s through one shared `RemoteCache`
/// and times that against the same `n` gets done one at a time: no hard
/// speedup threshold is asserted, since this is a timing comparison on
/// whatever machine happens to run it (`#[ignore]`d, manual-only, like
/// every other `cluster_*` test here), but the two numbers are printed so
/// a human can see a dispatch-serializing regression immediately instead
/// of this test staying silently green. The concurrent run completing at
/// all is the harder assertion: an earlier version of the connection pool
/// deadlocked under exactly this load once concurrency exceeded the
/// pool's per-node connection limit, hanging every excess request until
/// its operation timeout; this test is what first caught that.
#[tokio::test]
#[ignore]
async fn cluster_concurrent_gets_do_not_serialize() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;

    let n = 64;
    let keys: Vec<Vec<u8>> = (0..n)
        .map(|i| format!("ci-cluster-concurrent-{i}").into_bytes())
        .collect();
    for key in &keys {
        cluster
            .put(key, b"v", Expiration::Default, Expiration::Default)
            .await
            .unwrap_or_else(|err| panic!("put {key:?}: {err}"));
    }

    let sequential_start = std::time::Instant::now();
    for key in &keys {
        cluster
            .get(key)
            .await
            .unwrap_or_else(|err| panic!("sequential get {key:?}: {err}"));
    }
    let sequential = sequential_start.elapsed();

    let concurrent_start = std::time::Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for key in keys.clone() {
        let cluster = cluster.clone();
        tasks.spawn(async move { cluster.get(&key).await });
    }
    while let Some(result) = tasks.join_next().await {
        result
            .expect("task should not panic")
            .expect("concurrent get should succeed, not hang until its own timeout");
    }
    let concurrent = concurrent_start.elapsed();

    println!(
        "cluster_concurrent_gets_do_not_serialize: sequential={sequential:?} concurrent={concurrent:?}"
    );

    for key in &keys {
        cluster.remove(key).await.expect("cleanup");
    }
}

/// Registers a listener, then does a put/remove through a separate,
/// ordinary connection, and confirms the created/removed events arrive on
/// the listener in the order the operations actually happened. The single
/// `default` cache from `ci/infinispan/` works fine here: client listeners
/// are not a clustering feature.
/// A listener registered with `include_current_state` first receives a
/// created event for each entry already in the cache. Infinispan 16
/// sends those before it answers the registration, 15 after; this runs
/// on every series, so both orders are covered (#195).
#[tokio::test]
#[ignore]
async fn listener_with_current_state_receives_existing_entries_first() {
    let _guard = lock_live_server();
    let cache = connect_client().await;
    let mut conn = connect().await;

    conn.put(
        b"ci-current-state-key",
        b"before",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put before listening");

    let options = ListenOptions {
        include_current_state: true,
        ..ListenOptions::default()
    };
    let mut listener = cache.listen_with(&options).await.expect("listen");

    // The default cache may hold other tests' entries: look for ours
    // among the current-state events.
    let mut seen = false;
    while let Some(event) = listener
        .next_timeout(std::time::Duration::from_secs(2))
        .await
        .expect("listener still open")
        .expect("event ok")
    {
        if matches!(&event, CacheEvent::Created { key, .. } if key == b"ci-current-state-key") {
            seen = true;
            break;
        }
    }
    assert!(seen, "the existing entry should arrive as a created event");

    conn.remove(b"ci-current-state-key").await.expect("remove");
    loop {
        match listener.next().await.expect("removed event").expect("ok") {
            CacheEvent::Removed { key, .. } if key == b"ci-current-state-key" => break,
            CacheEvent::Created { .. } => continue,
            other => panic!("expected Removed, got {other:?}"),
        }
    }
    listener.close().await.expect("close");
}

#[tokio::test]
#[ignore]
async fn listener_receives_created_and_removed_events_in_order() {
    let _guard = lock_live_server();
    let cache = connect_client().await;
    let mut conn = connect().await;

    conn.remove(b"ci-listener-key").await.expect("cleanup");

    let mut listener = cache.listen().await.expect("listen");

    conn.put(
        b"ci-listener-key",
        b"value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");
    conn.remove(b"ci-listener-key").await.expect("remove");

    match listener.next().await.expect("created event").expect("ok") {
        CacheEvent::Created { key, .. } => assert_eq!(key, b"ci-listener-key"),
        other => panic!("expected Created, got {other:?}"),
    }
    match listener.next().await.expect("removed event").expect("ok") {
        CacheEvent::Removed { key, .. } => assert_eq!(key, b"ci-listener-key"),
        other => panic!("expected Removed, got {other:?}"),
    }

    // Nothing else happens: `next_timeout` gives up and the listener
    // still delivers the next event.
    assert!(matches!(
        listener
            .next_timeout(std::time::Duration::from_millis(200))
            .await,
        Some(Ok(None))
    ));
    conn.put(
        b"ci-listener-key",
        b"again",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put again");
    match listener
        .next_timeout(std::time::Duration::from_secs(10))
        .await
        .expect("open")
        .expect("ok")
    {
        Some(CacheEvent::Created { key, .. }) => assert_eq!(key, b"ci-listener-key"),
        other => panic!("expected Created, got {other:?}"),
    }
    conn.remove(b"ci-listener-key").await.expect("cleanup");

    // The cleanup's event is still unread: `close` must read past it to
    // the server's reply.
    listener
        .close()
        .await
        .expect("close with an event still pending");
}

/// Builds a near cache, reads a key once to populate it, then changes
/// that same key through a separate, ordinary connection (not through
/// the near cache at all), and confirms a later `get` through the near
/// cache eventually sees the new value instead of the one it cached,
/// once the invalidation event for the other connection's write lands.
/// This exercises the asynchronous, listener-driven invalidation path;
/// the fake-server unit tests in `near_cache.rs` already cover the
/// synchronous invalidation `NearCachedCache::put`/`remove` do for the
/// caller's own writes.
#[tokio::test]
#[ignore]
async fn near_cache_sees_a_remote_write_once_its_invalidation_event_lands() {
    let _guard = lock_live_server();
    let cache = connect_client().await;
    let mut conn = connect().await;

    conn.put(
        b"ci-near-cache-key",
        b"first",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put");

    let near = cache
        .near_cache(NearCacheOptions::default())
        .await
        .expect("near_cache");
    assert!(near.is_alive(), "a new near cache's feed should be running");

    assert_eq!(
        near.get(b"ci-near-cache-key").await.expect("get"),
        Some(b"first".to_vec())
    );

    conn.put(
        b"ci-near-cache-key",
        b"second",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put from a separate connection");

    let mut observed = near.get(b"ci-near-cache-key").await.expect("get");
    for _ in 0..100 {
        if observed.as_deref() == Some(b"second".as_slice()) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        observed = near.get(b"ci-near-cache-key").await.expect("get");
    }
    assert_eq!(observed, Some(b"second".to_vec()));

    conn.remove(b"ci-near-cache-key").await.expect("cleanup");
}

/// Writes a value bigger than one chunk via `put_stream`, reads it
/// back via `get_stream` forcing multiple `next_chunk` calls, and
/// confirms the bytes round-trip exactly. Writes in a different chunk
/// size than the stream's own flush threshold on purpose, to prove the
/// client-side buffering logic does not depend on the two lining up.
#[tokio::test]
#[ignore]
async fn streaming_put_and_get_roundtrip_a_value_larger_than_one_chunk() {
    if !server_has("streaming", (15, 1)) {
        return;
    }
    let _guard = lock_live_server();
    let cache = connect_client().await;

    cache.remove(b"ci-streaming-key").await.expect("cleanup");

    let value: Vec<u8> = (0..STREAMING_CHUNK_SIZE * 3 + 17)
        .map(|i| (i % 251) as u8)
        .collect();

    let mut put = cache
        .put_stream(
            b"ci-streaming-key",
            Expiration::Default,
            Expiration::Default,
            STREAMING_CHUNK_SIZE,
        )
        .await
        .expect("put_stream");
    for chunk in value.chunks(513) {
        put.write_chunk(chunk).await.expect("write_chunk");
    }
    put.finish().await.expect("finish");

    let mut get = cache
        .get_stream(b"ci-streaming-key", STREAMING_CHUNK_SIZE as u32)
        .await
        .expect("get_stream")
        .expect("entry exists");

    let mut read_back = Vec::new();
    while let Some(chunk) = get.next_chunk().await.expect("next_chunk") {
        read_back.extend_from_slice(&chunk);
    }

    assert_eq!(read_back, value);

    cache.remove(b"ci-streaming-key").await.expect("cleanup");
}

/// A value that is an exact multiple of the chunk size: the last full
/// chunk is the final one. An earlier version flushed it eagerly and
/// sent an empty final chunk, which the server rejects.
#[tokio::test]
#[ignore]
async fn streaming_put_of_an_exact_multiple_of_the_chunk_size_round_trips() {
    if !server_has("streaming", (15, 1)) {
        return;
    }
    let _guard = lock_live_server();
    let cache = connect_client().await;

    let value: Vec<u8> = (0..STREAMING_CHUNK_SIZE * 3)
        .map(|i| (i % 251) as u8)
        .collect();
    let mut put = cache
        .put_stream(
            b"ci-streaming-exact",
            Expiration::Default,
            Expiration::Default,
            STREAMING_CHUNK_SIZE,
        )
        .await
        .expect("put_stream");
    put.write_chunk(&value).await.expect("write_chunk");
    put.finish().await.expect("finish");

    let mut get = cache
        .get_stream(b"ci-streaming-exact", STREAMING_CHUNK_SIZE as u32)
        .await
        .expect("get_stream")
        .expect("entry exists");
    let mut read_back = Vec::new();
    while let Some(chunk) = get.next_chunk().await.expect("next_chunk") {
        read_back.extend_from_slice(&chunk);
    }
    assert_eq!(read_back, value);

    cache.remove(b"ci-streaming-exact").await.expect("cleanup");
}

/// Drops a `GetStream` mid-transfer, before reading every chunk or
/// calling `close`, against a real server: the live counterpart of
/// `get_stream_dropped_without_finishing_poisons_the_connection`
/// (`streaming.rs`), confirming the same client-side recovery (poison
/// the connection, never reuse it, open a fresh one next time) holds
/// against Infinispan's actual wire responses, not just the
/// simplified ones a fake server returns.
///
/// This cannot, through the Hot Rod protocol, confirm that the server
/// itself frees the abandoned stream any sooner than its own
/// housekeeping would anyway: `docs/adr/0008-streaming.md` already
/// documents that as unverified, and nothing in the protocol exposes
/// a counter this test could check instead. What it does confirm is
/// narrower but still real: a later operation is not stuck waiting
/// on, or corrupted by, the connection the dropped stream left
/// behind.
#[tokio::test]
#[ignore]
async fn get_stream_dropped_mid_transfer_does_not_affect_a_later_operation() {
    if !server_has("streaming", (15, 1)) {
        return;
    }
    let _guard = lock_live_server();
    let cache = connect_client().await;

    cache
        .remove(b"ci-streaming-drop-key")
        .await
        .expect("cleanup");

    // `+ 17`, not an exact multiple of the internal flush size: lands
    // the same way `streaming_put_and_get_roundtrip_a_value_larger_
    // than_one_chunk` above does, avoiding a trailing empty chunk that
    // the server rejects (`RequestParsingException: Retained chunk
    // requires a chunk length greater than 0`).
    let value: Vec<u8> = (0..STREAMING_CHUNK_SIZE * 3 + 17)
        .map(|i| (i % 251) as u8)
        .collect();
    let mut put = cache
        .put_stream(
            b"ci-streaming-drop-key",
            Expiration::Default,
            Expiration::Default,
            STREAMING_CHUNK_SIZE,
        )
        .await
        .expect("put_stream");
    for chunk in value.chunks(513) {
        put.write_chunk(chunk).await.expect("write_chunk");
    }
    put.finish().await.expect("finish");

    let mut get = cache
        .get_stream(b"ci-streaming-drop-key", STREAMING_CHUNK_SIZE as u32)
        .await
        .expect("get_stream")
        .expect("entry exists");
    get.next_chunk()
        .await
        .expect("next_chunk")
        .expect("first chunk");
    drop(get);

    cache
        .ping()
        .await
        .expect("a later operation must not be affected by the dropped stream");

    cache
        .remove(b"ci-streaming-drop-key")
        .await
        .expect("cleanup");
}

/// Puts a known set of entries, then reads the whole cache back through
/// `iter` and confirms every one comes back exactly once. Against a
/// single node, `nodes_and_owned_segments` returns just the seed with no
/// segment filter, so this exercises the no-topology path end to end,
/// including the automatic `IterationEnd` once the cursor runs dry.
#[tokio::test]
#[ignore]
async fn iteration_reads_back_every_entry_put_on_a_single_node() {
    let _guard = lock_live_server();
    let cache = connect_client().await;

    cache.clear().await.expect("clear");

    let mut expected: Vec<(Vec<u8>, Vec<u8>)> = (0..20)
        .map(|i| {
            (
                format!("ci-iter-key-{i}").into_bytes(),
                format!("ci-iter-value-{i}").into_bytes(),
            )
        })
        .collect();
    for (key, value) in &expected {
        cache
            .put(key, value, Expiration::Default, Expiration::Default)
            .await
            .expect("put");
    }

    let mut iter = cache.iter().await.expect("iter");
    let mut seen = Vec::new();
    while let Some(entry) = iter.next_entry().await.expect("next_entry") {
        seen.push((entry.key, entry.value));
    }
    seen.sort();
    expected.sort();
    assert_eq!(seen, expected);

    cache.clear().await.expect("cleanup");
}

/// Drops a `CacheIterator` mid-scan, before it reaches exhaustion or
/// an explicit close, against a real server: the live counterpart of
/// `cache_iterator_dropped_mid_scan_poisons_the_connection`
/// (`iteration.rs`), with the same limitation as the streaming test
/// above (`get_stream_dropped_mid_transfer_does_not_affect_a_later_
/// operation`): this confirms the client recovers cleanly, not that
/// the server released the cursor any sooner than
/// `docs/adr/0009-server-side-iteration.md`'s own five-minute reaper
/// would have anyway, which the Hot Rod protocol gives no way to
/// observe from the client side.
#[tokio::test]
#[ignore]
async fn cache_iterator_dropped_mid_scan_does_not_affect_a_later_operation() {
    let _guard = lock_live_server();
    let cache = connect_client().await;

    cache.clear().await.expect("clear");
    for i in 0..5 {
        cache
            .put(
                format!("ci-iter-drop-key-{i}").as_bytes(),
                format!("ci-iter-drop-value-{i}").as_bytes(),
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("put");
    }

    let mut iter = cache.iter().await.expect("iter");
    iter.next_entry()
        .await
        .expect("next_entry")
        .expect("at least one entry");
    drop(iter);

    cache
        .ping()
        .await
        .expect("a later operation must not be affected by the dropped iterator");

    cache.clear().await.expect("cleanup");
}

/// A counter operation goes through the internal counter cache, whose
/// topology has segments. Iterating the default cache afterwards, which
/// is local in this fixture, must still cover it with no segment filter:
/// with one topology shared by every cache, the server got the counter
/// cache's segments and never answered (#238,
/// `docs/adr/0040-topology-per-cache.md`).
#[tokio::test]
#[ignore]
async fn iteration_after_a_counter_operation_reads_back_every_entry() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");
    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    let cache = client.cache("");
    cache.clear().await.expect("clear");
    let mut expected: Vec<(Vec<u8>, Vec<u8>)> = (0..5)
        .map(|i| {
            (
                format!("ci-topology-key-{i}").into_bytes(),
                format!("ci-topology-value-{i}").into_bytes(),
            )
        })
        .collect();
    for (key, value) in &expected {
        cache
            .put(key, value, Expiration::Default, Expiration::Default)
            .await
            .expect("put");
    }

    let counters = client.counters();
    let counter_name = "ci-topology-counter";
    counters
        .define(
            counter_name,
            CounterConfiguration {
                counter_type: CounterType::UnboundedStrong,
                initial_value: 0,
                storage: Storage::Volatile,
            },
        )
        .await
        .expect("define");

    let mut iter = cache.iter().await.expect("iter");
    let mut seen = Vec::new();
    while let Some(entry) = iter.next_entry().await.expect("next_entry") {
        seen.push((entry.key, entry.value));
    }
    seen.sort();
    expected.sort();
    assert_eq!(seen, expected);

    let _ = counters.strong_counter(counter_name).remove().await;
    cache.clear().await.expect("cleanup");
}

/// With `Basic` intelligence the server sends no topology, so a client
/// reads and writes a distributed cache through the one seed it
/// connected to and never opens a connection to another node
/// (`docs/adr/0042-client-intelligence.md`).
#[tokio::test]
#[ignore]
async fn cluster_basic_intelligence_keeps_to_the_configured_server() {
    let _guard = lock_live_server();
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");
    let seed = cluster_seed_addrs()[0];
    let client = HotRodClient::builder()
        .server(seed.to_string())
        .client_intelligence(ClientIntelligence::Basic)
        .plain(user, pass)
        .connect()
        .await
        .expect("connect");
    let cache = client.cache(cluster_cache_name());

    for i in 0..50 {
        let key = format!("ci-basic-{i}").into_bytes();
        cache
            .put(&key, b"v", Expiration::Default, Expiration::Default)
            .await
            .expect("put");
        assert_eq!(cache.get(&key).await.expect("get"), Some(b"v".to_vec()));
    }
    let mut iter = cache.iter().await.expect("iter");
    let mut seen = 0;
    while let Some(entry) = iter.next_entry().await.expect("next_entry") {
        if entry.key.starts_with(b"ci-basic-") {
            seen += 1;
        }
    }
    assert_eq!(seen, 50);

    let addresses: Vec<_> = client
        .pool_statistics()
        .into_iter()
        .map(|pool| pool.address)
        .collect();
    assert!(
        addresses.iter().all(|addr| *addr == seed),
        "a Basic client connected beyond its seed: {addresses:?}"
    );

    for i in 0..50 {
        let _ = cache.remove(format!("ci-basic-{i}").as_bytes()).await;
    }
}

/// Streams a value through a distributed cache across the cluster.
/// The single-node fixture only has local caches, so this is the one
/// live test of streaming where the client routes by key owner.
#[tokio::test]
#[ignore]
async fn cluster_streaming_round_trips_on_a_distributed_cache() {
    let _guard = lock_live_server();
    let cache = connect_cluster().await;

    let value: Vec<u8> = (0..STREAMING_CHUNK_SIZE * 2 + 5)
        .map(|i| (i % 251) as u8)
        .collect();
    let mut put = cache
        .put_stream(
            b"ci-cluster-streaming",
            Expiration::Default,
            Expiration::Default,
            STREAMING_CHUNK_SIZE,
        )
        .await
        .expect("put_stream");
    put.write_chunk(&value).await.expect("write_chunk");
    put.finish().await.expect("finish");

    let mut get = cache
        .get_stream(b"ci-cluster-streaming", STREAMING_CHUNK_SIZE as u32)
        .await
        .expect("get_stream")
        .expect("entry exists");
    let mut read_back = Vec::new();
    while let Some(chunk) = get.next_chunk().await.expect("next_chunk") {
        read_back.extend_from_slice(&chunk);
    }
    assert_eq!(read_back, value);

    cache
        .remove(b"ci-cluster-streaming")
        .await
        .expect("cleanup");
}

/// Two distributed caches with different segment counts: after an
/// operation on the one with fewer segments, iterating the one with more
/// must still read back every entry. With one topology shared by every
/// cache, the client split the iteration by the segments of the last
/// cache it used, and the entries in the higher segments were missed
/// without an error (#238, `docs/adr/0040-topology-per-cache.md`).
#[tokio::test]
#[ignore]
async fn cluster_iteration_uses_the_topology_of_its_own_cache() {
    let _guard = lock_live_server();
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");
    let client = HotRodClient::connect(&cluster_seed_addrs())
        .await
        .expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");

    let big = client.cache("distributed-512");
    let small = client.cache(cluster_cache_name());
    big.clear().await.expect("clear");

    let mut expected: Vec<(Vec<u8>, Vec<u8>)> = (0..200)
        .map(|i| {
            (
                format!("ci-segments-key-{i}").into_bytes(),
                format!("ci-segments-value-{i}").into_bytes(),
            )
        })
        .collect();
    for (key, value) in &expected {
        big.put(key, value, Expiration::Default, Expiration::Default)
            .await
            .unwrap_or_else(|err| panic!("put {key:?}: {err}"));
    }
    small.get(b"ci-segments-probe").await.expect("get");

    let mut iter = big.iter().await.expect("iter");
    let mut seen = Vec::new();
    while let Some(entry) = iter.next_entry().await.expect("next_entry") {
        seen.push((entry.key, entry.value));
    }
    seen.sort();
    expected.sort();
    assert_eq!(seen.len(), expected.len(), "every entry must be read back");
    assert_eq!(seen, expected);

    big.clear().await.expect("cleanup");
}

/// Same as `iteration_reads_back_every_entry_put_on_a_single_node`, but
/// against the two-node cluster fixture (#78): this is the test that
/// matters most for #53's central design decision, since it is the only
/// one that can prove the sequential per-node fan-out
/// (`docs/adr/0009-server-side-iteration.md`) does not silently drop a
/// segment owned by whichever node is not the seed.
#[tokio::test]
#[ignore]
async fn cluster_iteration_reads_back_every_entry_across_both_nodes() {
    let _guard = lock_live_server();
    let cluster = connect_cluster().await;

    cluster.clear().await.expect("clear");

    let mut expected: Vec<(Vec<u8>, Vec<u8>)> = (0..50)
        .map(|i| {
            (
                format!("ci-cluster-iter-key-{i}").into_bytes(),
                format!("ci-cluster-iter-value-{i}").into_bytes(),
            )
        })
        .collect();
    for (key, value) in &expected {
        cluster
            .put(key, value, Expiration::Default, Expiration::Default)
            .await
            .unwrap_or_else(|err| panic!("put {key:?}: {err}"));
    }

    let mut iter = cluster.iter().await.expect("iter");
    let mut seen = Vec::new();
    while let Some(entry) = iter.next_entry().await.expect("next_entry") {
        seen.push((entry.key, entry.value));
    }
    seen.sort();
    expected.sort();
    assert_eq!(seen, expected);

    cluster.clear().await.expect("cleanup");
}

/// Runs a known sequence of operations and confirms `statistics()`
/// reports plausible numbers back: this crate's own counting, not a
/// comparison against the server's `stats` operation (the two measure
/// different things entirely). `pool_statistics()` and a near cache's
/// `near_cache_statistics()` get the same treatment.
#[tokio::test]
#[ignore]
async fn statistics_reflects_a_real_sequence_of_operations() {
    let _guard = lock_live_server();

    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");
    let client = HotRodClient::connect(&[addr]).await.expect("connect");
    client
        .authenticate_plain("", &user, &pass)
        .await
        .expect("authenticate");
    let cache = client.cache("");

    cache.remove(b"ci-stats-key").await.expect("cleanup");
    cache.reset_statistics();

    cache.get(b"ci-stats-key").await.expect("get (miss)");
    cache
        .put(
            b"ci-stats-key",
            b"value",
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");
    cache.get(b"ci-stats-key").await.expect("get (hit)");
    cache.remove(b"ci-stats-key").await.expect("remove");

    let stats = cache.statistics();
    assert_eq!(stats.remote_hits, 1);
    assert_eq!(stats.remote_misses, 1);
    assert_eq!(stats.remote_stores, 1);
    assert_eq!(stats.remote_removes, 1);

    let near = cache
        .near_cache(NearCacheOptions::default())
        .await
        .expect("near_cache");
    near.put(
        b"ci-near-stats-key",
        b"value",
        Expiration::Default,
        Expiration::Default,
    )
    .await
    .expect("put through the near cache");
    near.get(b"ci-near-stats-key").await.expect("get (miss)");
    near.get(b"ci-near-stats-key").await.expect("get (hit)");

    let near_stats = near.near_cache_statistics();
    assert_eq!(near_stats.hits, 1);
    assert_eq!(near_stats.misses, 1);
    assert_eq!(near_stats.size, 1);

    let pool_stats = client.pool_statistics();
    assert!(
        !pool_stats.is_empty(),
        "at least one pool should exist after the operations above"
    );

    near.remove(b"ci-near-stats-key").await.expect("cleanup");
}

#[tokio::test]
#[ignore]
async fn get_and_put_get_and_replace_and_get_and_remove_return_the_previous_value() {
    let _guard = lock_live_server();
    let cache = connect_client().await.with_flags(Flags::SKIP_CACHE_LOAD);
    let key = b"ci-previous-key";
    cache.remove(key).await.expect("cleanup");
    let d = Expiration::Default;

    assert_eq!(
        cache.get_and_put(key, b"one", d, d).await.expect("put"),
        None
    );
    assert_eq!(
        cache
            .get_and_put(key, b"two", d, d)
            .await
            .expect("put again"),
        Some(b"one".to_vec())
    );
    assert_eq!(
        cache
            .get_and_replace(key, b"three", d, d)
            .await
            .expect("replace"),
        Some(b"two".to_vec())
    );
    assert_eq!(
        cache.get_and_remove(key).await.expect("remove"),
        Some(b"three".to_vec())
    );
    assert_eq!(cache.get_and_remove(key).await.expect("remove again"), None);
    assert_eq!(
        cache
            .get_and_replace(key, b"four", d, d)
            .await
            .expect("replace absent"),
        None
    );
    assert_eq!(cache.get(key).await.expect("get"), None);
}

#[tokio::test]
#[ignore]
async fn skip_listener_notification_hides_a_write_from_a_listener() {
    let _guard = lock_live_server();
    let cache = connect_client().await;
    let quiet = cache.with_flags(Flags::SKIP_LISTENER_NOTIFICATION);
    let (hidden, seen) = (b"ci-flags-hidden", b"ci-flags-seen");
    cache.remove(hidden).await.expect("cleanup");
    cache.remove(seen).await.expect("cleanup");

    let mut listener = cache.listen().await.expect("listen");
    let d = Expiration::Default;
    quiet.put(hidden, b"value", d, d).await.expect("quiet put");
    cache.put(seen, b"value", d, d).await.expect("put");

    // The first event is the plain write's: the flagged one sent none.
    match listener
        .next_timeout(std::time::Duration::from_secs(10))
        .await
        .expect("open")
        .expect("ok")
    {
        Some(CacheEvent::Created { key, .. }) => assert_eq!(key, seen),
        other => panic!("expected Created for the plain write, got {other:?}"),
    }
    listener.close().await.expect("close");
    quiet.remove(hidden).await.expect("cleanup");
    quiet.remove(seen).await.expect("cleanup");
}

// ---------------------------------------------------------------------
// ProtoStream (docs/adr/0043-protostream-interop.md)
// ---------------------------------------------------------------------

/// `interop.Product`, the same message `ci/interop/java` declares.
#[derive(Clone, PartialEq, prost::Message)]
struct InteropProduct {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(int32, optional, tag = "2")]
    price: Option<i32>,
}
hotrod_protocol::proto_message!(InteropProduct, "interop.Product");

/// `interop.Tagged`, with the type id the Java side gives it.
#[derive(Clone, PartialEq, prost::Message)]
struct InteropTagged {
    #[prost(string, optional, tag = "1")]
    label: Option<String>,
}
hotrod_protocol::proto_message!(InteropTagged, "interop.Tagged", id = 100001);

fn interop_product(name: &str, price: i32) -> InteropProduct {
    InteropProduct {
        name: Some(name.to_string()),
        price: Some(price),
    }
}

fn interop_tagged(label: &str) -> InteropTagged {
    InteropTagged {
        label: Some(label.to_string()),
    }
}

/// The schema the Java side generates (`ci/interop/java`), so either
/// side can register it.
const INTEROP_SCHEMA: &str = "syntax = \"proto2\";\npackage interop;\n\n/**\n * @TypeId(100001)\n */\nmessage Tagged {\n   optional string label = 1;\n}\n\nmessage Product {\n   optional string name = 1;\n   optional int32 price = 2 [default = 0];\n}\n";

const PROTOSTREAM_CACHE_CONFIG: &str =
    "<distributed-cache><encoding media-type=\"application/x-protostream\"/></distributed-cache>";

fn strings() -> ProtoStreamMarshaller<String> {
    ProtoStreamMarshaller::new()
}

fn products() -> ProtoStreamMarshaller<InteropProduct> {
    ProtoStreamMarshaller::new()
}

/// Basic intelligence on a single node, which needs no routing; the
/// cluster test routes by hash, which is what it checks.
async fn protostream_client(
    addrs: &[SocketAddr],
    intelligence: ClientIntelligence,
) -> HotRodClient {
    let client = HotRodClient::builder()
        .servers(addrs.iter().map(|addr| addr.to_string()))
        .client_intelligence(intelligence)
        .scram(
            env_or("INFINISPAN_USER", "testuser"),
            env_or("INFINISPAN_PASS", "testpass"),
        )
        .connect()
        .await
        .expect("connect");
    client
        .register_proto_schema("interop.proto", INTEROP_SCHEMA)
        .await
        .expect("register schema");
    client
}

/// One HTTP/1.0 request to the REST API, so no HTTP client is needed:
/// HTTP/1.0 gets a plain body, never a chunked one.
async fn rest(method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn base64(input: &[u8]) -> String {
        const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in input.chunks(3) {
            let b = [
                chunk[0],
                *chunk.get(1).unwrap_or(&0),
                *chunk.get(2).unwrap_or(&0),
            ];
            let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(TABLE[(n >> (18 - 6 * i) & 63) as usize] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    let addr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222");
    let credentials = format!(
        "{}:{}",
        env_or("INFINISPAN_USER", "testuser"),
        env_or("INFINISPAN_PASS", "testpass")
    );
    let mut request = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nAuthorization: Basic {}\r\nContent-Length: {}\r\n",
        base64(credentials.as_bytes()),
        body.len()
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);

    let mut stream = tokio::net::TcpStream::connect(&addr)
        .await
        .expect("REST connect");
    stream
        .write_all(request.as_bytes())
        .await
        .expect("REST write");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.expect("REST read");
    let response = String::from_utf8_lossy(&response).into_owned();
    let status = response
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("an HTTP status");
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

/// Entries written through `ProtoStreamMarshaller` are what the server
/// and every other client expect: a typed query finds them, a projection
/// reads their fields, and the REST API returns them as JSON with their
/// type. The other way round, an entry written as JSON through REST
/// reads back through the marshaller.
#[tokio::test]
#[ignore]
async fn protostream_entries_are_queryable_and_shared_with_rest() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let client = protostream_client(&[addr], ClientIntelligence::Basic).await;
    let name = "protostream-test";
    let _ = client.administration().remove_cache(name).await;
    client
        .administration()
        .create_cache(
            name,
            CacheConfig::Definition(PROTOSTREAM_CACHE_CONFIG.into()),
        )
        .await
        .expect("create a protostream cache");

    let cache = client.cache(name).typed(strings(), products());
    for (key, value) in [
        ("p1", interop_product("pen", 3)),
        ("p2", interop_product("ação 東京", 30)),
        ("p3", interop_product("", 0)),
    ] {
        cache
            .put(
                &key.to_string(),
                &value,
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("put");
    }
    assert_eq!(
        cache.get(&"p2".to_string()).await.expect("get"),
        Some(interop_product("ação 東京", 30))
    );
    let tagged = client
        .cache(name)
        .typed(strings(), ProtoStreamMarshaller::<InteropTagged>::new());
    tagged
        .put(
            &"t1".to_string(),
            &interop_tagged("by-id"),
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put tagged");
    assert_eq!(
        tagged.get(&"t1".to_string()).await.expect("get tagged"),
        Some(interop_tagged("by-id"))
    );

    // A typed query decodes whole entities.
    let result = cache
        .query("FROM interop.Product WHERE price > :min ORDER BY price")
        .param("min", QueryValue::Int32(1))
        .execute()
        .await
        .expect("query");
    assert_eq!(
        result.rows,
        vec![
            TypedQueryRow::Entity(interop_product("pen", 3)),
            TypedQueryRow::Entity(interop_product("ação 東京", 30)),
        ]
    );
    assert_eq!(result.hit_count, 2);

    // A projection reads the fields the server parsed.
    let projected = client
        .cache(name)
        .query("SELECT name, price FROM interop.Product WHERE price = 30")
        .execute()
        .await
        .expect("projection");
    assert_eq!(
        projected.rows,
        vec![QueryRow::Columns(vec![
            QueryValue::String("ação 東京".into()),
            QueryValue::Int32(30)
        ])]
    );

    // REST reads what this client wrote, by the same text key.
    let path = format!("/rest/v2/caches/{name}/p1");
    let json = [
        ("Accept", "application/json"),
        ("Key-Content-Type", "text/plain"),
    ];
    let (status, body) = rest("GET", &path, &json, "").await;
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"_type\":\"interop.Product\""), "{body}");
    assert!(body.contains("\"name\":\"pen\""), "{body}");
    let (status, body) = rest("GET", &format!("/rest/v2/caches/{name}/t1"), &json, "").await;
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"_type\":\"interop.Tagged\""), "{body}");

    // And this client reads what REST wrote as JSON.
    let (status, body) = rest(
        "PUT",
        &format!("/rest/v2/caches/{name}/from-rest"),
        &[
            ("Content-Type", "application/json"),
            ("Key-Content-Type", "text/plain"),
        ],
        "{\"_type\":\"interop.Product\",\"name\":\"from-rest\",\"price\":5}",
    )
    .await;
    assert!(status == 204 || status == 200, "{status} {body}");
    assert_eq!(
        cache.get(&"from-rest".to_string()).await.expect("get"),
        Some(interop_product("from-rest", 5))
    );

    client
        .administration()
        .remove_cache(name)
        .await
        .expect("remove cache");
}

/// Wrapped keys are hashed and routed to their owners like any key,
/// and a query sees entries from every node of a distributed cache.
#[tokio::test]
#[ignore]
async fn cluster_protostream_entries_are_routed_and_queried_across_nodes() {
    let _guard = lock_live_server();
    let seeds = cluster_seed_addrs();
    let client = protostream_client(&seeds, ClientIntelligence::HashDistributionAware).await;
    let name = "protostream-cluster";
    let _ = client.administration().remove_cache(name).await;
    client
        .administration()
        .create_cache(
            name,
            CacheConfig::Definition(PROTOSTREAM_CACHE_CONFIG.into()),
        )
        .await
        .expect("create a protostream cache");

    let by_string = client.cache(name).typed(strings(), products());
    let by_int = client
        .cache(name)
        .typed(ProtoStreamMarshaller::<i32>::new(), products());
    for i in 0..50 {
        by_string
            .put(
                &format!("s{i}"),
                &interop_product(&format!("s{i}"), i),
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("put by string");
        by_int
            .put(
                &i,
                &interop_product(&format!("i{i}"), 100 + i),
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("put by int");
    }

    // Read back through a client that only knows the second node.
    let other = protostream_client(&seeds[1..], ClientIntelligence::HashDistributionAware).await;
    let other_by_string = other.cache(name).typed(strings(), products());
    let other_by_int = other
        .cache(name)
        .typed(ProtoStreamMarshaller::<i32>::new(), products());
    for i in 0..50 {
        assert_eq!(
            other_by_string.get(&format!("s{i}")).await.expect("get"),
            Some(interop_product(&format!("s{i}"), i))
        );
        assert_eq!(
            other_by_int.get(&i).await.expect("get"),
            Some(interop_product(&format!("i{i}"), 100 + i))
        );
    }

    let result = by_string
        .query("FROM interop.Product")
        .max_results(1000)
        .execute()
        .await
        .expect("query");
    assert_eq!(result.rows.len(), 100);
    assert_eq!(result.hit_count, 100);

    client
        .administration()
        .remove_cache(name)
        .await
        .expect("remove cache");
}

/// A schema the server cannot use is stored anyway, and
/// `proto_schema_errors` reports it until it is fixed: a syntax error, a
/// type another file defines, and an import registered only later.
#[tokio::test]
#[ignore]
async fn proto_schema_errors_reports_rejected_files_until_they_are_fixed() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let client = protostream_client(&[addr], ClientIntelligence::Basic).await;
    let files = [
        "schema-errors-good.proto",
        "schema-errors-syntax.proto",
        "schema-errors-twice.proto",
        "schema-errors-imports.proto",
        "schema-errors-imported.proto",
    ];
    let ours = |client: HotRodClient| async move {
        client
            .proto_schema_errors()
            .await
            .expect("read schema errors")
            .into_iter()
            .filter(|error| error.file.starts_with("schema-errors-"))
            .map(|error| (error.file, error.message))
            .collect::<std::collections::BTreeMap<_, _>>()
    };

    let good = "package schemaerrors;\nmessage A { optional string x = 1; }\n";
    client
        .register_proto_schema(files[0], good)
        .await
        .expect("register");
    client
        .register_proto_schema(
            files[1],
            "package schemaerrors2;\nmessage B { optional strin x = 1 }\n",
        )
        .await
        .expect("a schema with a syntax error is stored too");
    client
        .register_proto_schema(files[2], good)
        .await
        .expect("a schema defining a type again is stored too");
    client
        .register_proto_schema(
            files[3],
            "package schemaerrors3;\nimport \"schema-errors-imported.proto\";\n\
             message C { optional schemaerrors4.D d = 1; }\n",
        )
        .await
        .expect("a schema whose import is missing is stored too");

    let errors = ours(client.clone()).await;
    assert_eq!(
        errors.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![files[3], files[1], files[2]],
        "{errors:?}"
    );
    assert!(errors[files[1]].contains("Syntax error"), "{errors:?}");
    assert!(
        errors[files[2]].contains("Duplicate definition"),
        "{errors:?}"
    );
    assert!(errors[files[3]].contains("not found"), "{errors:?}");

    client
        .register_proto_schema(
            files[4],
            "package schemaerrors4;\nmessage D { optional string y = 1; }\n",
        )
        .await
        .expect("register the import");
    client
        .register_proto_schema(
            files[1],
            "package schemaerrors2;\nmessage B { optional string x = 1; }\n",
        )
        .await
        .expect("fix the syntax error");
    let errors = ours(client.clone()).await;
    assert_eq!(
        errors.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![files[2]],
        "{errors:?}"
    );

    let metadata = client.cache("___protobuf_metadata");
    for file in files.iter().rev() {
        metadata
            .remove(&hotrod_protocol::protostream::wrap_scalar(
                &QueryValue::String(file.to_string()),
            ))
            .await
            .expect("remove a schema");
    }
    assert!(ours(client).await.is_empty());
}

/// The next continuous query event, failing the test if none arrives.
async fn next_cq_event(
    events: &mut TypedContinuousQueryListener<
        ProtoStreamMarshaller<String>,
        ProtoStreamMarshaller<InteropProduct>,
    >,
) -> TypedContinuousQueryEvent<String, InteropProduct> {
    events
        .next_timeout(std::time::Duration::from_secs(10))
        .await
        .expect("the listener is open")
        .expect("a continuous query event")
        .expect("an event within 10 seconds")
}

async fn protostream_cache(client: &HotRodClient, name: &str) {
    let _ = client.administration().remove_cache(name).await;
    client
        .administration()
        .create_cache(
            name,
            CacheConfig::Definition(PROTOSTREAM_CACHE_CONFIG.into()),
        )
        .await
        .expect("create a protostream cache");
}

/// ADR 0045: an entry that starts to match sends `Joining`, a change that
/// keeps it matching `Updated`, and a change or a remove that stops the
/// match `Leaving`, with the last value. A write that never matches sends
/// nothing: the first event is the first matching write.
#[tokio::test]
#[ignore]
async fn continuous_query_reports_joining_updated_and_leaving() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let client = protostream_client(&[addr], ClientIntelligence::Basic).await;
    let name = "continuous-query-test";
    protostream_cache(&client, name).await;
    let cache = client.cache(name).typed(strings(), products());
    let mut events = cache
        .continuous_query("FROM interop.Product WHERE price > :min")
        .param("min", QueryValue::Int32(10))
        .listen()
        .await
        .expect("register the continuous query");

    let put = |key: &str, name: &str, price: i32| {
        let cache = cache.clone();
        let (key, value) = (key.to_string(), interop_product(name, price));
        async move {
            cache
                .put(&key, &value, Expiration::Default, Expiration::Default)
                .await
                .expect("put");
        }
    };
    put("cheap", "never matches", 5).await;
    put("b", "dear", 20).await;
    put("b", "dearer", 30).await;
    put("b", "cheap now", 1).await;
    put("c", "removed", 99).await;
    cache.remove(&"c".to_string()).await.expect("remove");

    let expected = [
        (ContinuousQueryEventKind::Joining, "b", "dear", 20),
        (ContinuousQueryEventKind::Updated, "b", "dearer", 30),
        (ContinuousQueryEventKind::Leaving, "b", "dearer", 30),
        (ContinuousQueryEventKind::Joining, "c", "removed", 99),
        (ContinuousQueryEventKind::Leaving, "c", "removed", 99),
    ];
    for (kind, key, name, price) in expected {
        let event = next_cq_event(&mut events).await;
        assert_eq!((event.kind, event.key.as_str()), (kind, key));
        assert_eq!(
            event.row,
            Some(TypedQueryRow::Entity(interop_product(name, price)))
        );
    }
    assert!(
        events
            .next_timeout(std::time::Duration::from_millis(500))
            .await
            .expect("the listener is open")
            .expect("no error")
            .is_none(),
        "no event beyond the expected ones"
    );

    events.close().await.expect("close");
    client
        .administration()
        .remove_cache(name)
        .await
        .expect("remove cache");
}

/// ADR 0045: with `include_current_state`, entries that already match
/// arrive first as `Joining`; a projection sends its columns in place of
/// the value. Checked through the untyped API, which the typed one wraps.
#[tokio::test]
#[ignore]
async fn continuous_query_sends_the_current_state_and_projections() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let client = protostream_client(&[addr], ClientIntelligence::Basic).await;
    let name = "continuous-query-state-test";
    protostream_cache(&client, name).await;
    let cache = client.cache(name).typed(strings(), products());
    cache
        .put(
            &"before".to_string(),
            &interop_product("old", 50),
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");

    let mut events = client
        .cache(name)
        .continuous_query("SELECT name, price FROM interop.Product WHERE price > 10")
        .include_current_state(true)
        .listen()
        .await
        .expect("register the continuous query");
    cache
        .put(
            &"after".to_string(),
            &interop_product("new", 60),
            Expiration::Default,
            Expiration::Default,
        )
        .await
        .expect("put");

    for (key, name, price) in [("before", "old", 50), ("after", "new", 60)] {
        let event = events
            .next_timeout(std::time::Duration::from_secs(10))
            .await
            .expect("the listener is open")
            .expect("a continuous query event")
            .expect("an event within 10 seconds");
        assert_eq!(event.kind, ContinuousQueryEventKind::Joining);
        assert_eq!(
            hotrod_protocol::Marshaller::unmarshall(&strings(), &event.key)
                .expect("a wrapped string key"),
            key
        );
        assert_eq!(
            event.row,
            Some(QueryRow::Columns(vec![
                QueryValue::String(name.into()),
                QueryValue::Int32(price),
            ]))
        );
    }

    events.close().await.expect("close");
    client
        .administration()
        .remove_cache(name)
        .await
        .expect("remove cache");
}

/// ADR 0045: one continuous query sees writes routed to every node of a
/// distributed cache.
#[tokio::test]
#[ignore]
async fn cluster_continuous_query_sees_writes_on_every_node() {
    let _guard = lock_live_server();
    let seeds = cluster_seed_addrs();
    let client = protostream_client(&seeds, ClientIntelligence::HashDistributionAware).await;
    let name = "continuous-query-cluster";
    protostream_cache(&client, name).await;
    let cache = client.cache(name).typed(strings(), products());
    let mut events = cache
        .continuous_query("FROM interop.Product WHERE price >= 0")
        .listen()
        .await
        .expect("register the continuous query");

    let keys: Vec<String> = (0..30).map(|i| format!("k{i}")).collect();
    for (i, key) in keys.iter().enumerate() {
        cache
            .put(
                key,
                &interop_product(key, i as i32),
                Expiration::Default,
                Expiration::Default,
            )
            .await
            .expect("put");
    }

    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < keys.len() {
        let event = next_cq_event(&mut events).await;
        assert_eq!(event.kind, ContinuousQueryEventKind::Joining);
        assert_eq!(
            event.row,
            Some(TypedQueryRow::Entity(interop_product(
                &event.key,
                event.key[1..].parse().expect("a numbered key")
            )))
        );
        seen.insert(event.key);
    }
    assert_eq!(seen, keys.into_iter().collect());

    events.close().await.expect("close");
    client
        .administration()
        .remove_cache(name)
        .await
        .expect("remove cache");
}

/// Run after `ci/interop/java` `write`: reads and queries what the Java
/// client wrote (`Main.JAVA_ENTRIES`).
#[tokio::test]
#[ignore]
async fn interop_reads_and_queries_what_the_java_client_wrote() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let client = protostream_client(&[addr], ClientIntelligence::Basic).await;
    let cache = client.cache("interop");

    assert_eq!(
        cache
            .typed(strings(), products())
            .get(&"java-product".to_string())
            .await
            .expect("get"),
        Some(interop_product("from-java", 11))
    );
    assert_eq!(
        cache
            .typed(ProtoStreamMarshaller::<i32>::new(), products())
            .get(&42)
            .await
            .expect("get by Integer key"),
        Some(interop_product("java-int-key", 12))
    );
    assert_eq!(
        cache
            .typed(ProtoStreamMarshaller::<i64>::new(), products())
            .get(&4_200_000_000)
            .await
            .expect("get by Long key"),
        Some(interop_product("java-long-key", 13))
    );
    assert_eq!(
        cache
            .typed(strings(), ProtoStreamMarshaller::<InteropTagged>::new())
            .get(&"java-tagged".to_string())
            .await
            .expect("get a type written by id"),
        Some(interop_tagged("java-type-id"))
    );
    // The same key as another type is not the same entry.
    assert_eq!(
        cache
            .typed(ProtoStreamMarshaller::<i64>::new(), products())
            .get(&42)
            .await
            .expect("get"),
        None
    );

    let result = cache
        .typed(strings(), products())
        .query("FROM interop.Product WHERE name LIKE 'java-%' OR name = 'from-java' ORDER BY price")
        .execute()
        .await
        .expect("query");
    assert_eq!(
        result.rows,
        vec![
            TypedQueryRow::Entity(interop_product("from-java", 11)),
            TypedQueryRow::Entity(interop_product("java-int-key", 12)),
            TypedQueryRow::Entity(interop_product("java-long-key", 13)),
        ]
    );
}

/// Run before `ci/interop/java` `read`: writes what the Java client
/// reads and queries (`Main.RUST_ENTRIES`).
#[tokio::test]
#[ignore]
async fn interop_writes_what_the_java_client_reads() {
    let _guard = lock_live_server();
    let addr: SocketAddr = env_or("INFINISPAN_ADDR", "127.0.0.1:11222")
        .parse()
        .expect("valid socket address");
    let client = protostream_client(&[addr], ClientIntelligence::Basic).await;
    let cache = client.cache("interop");
    let (d, e) = (Expiration::Default, Expiration::Default);

    cache
        .typed(strings(), products())
        .put(
            &"rust-product".to_string(),
            &interop_product("from-rust", 21),
            d,
            e,
        )
        .await
        .expect("put");
    cache
        .typed(ProtoStreamMarshaller::<i32>::new(), products())
        .put(&43, &interop_product("rust-int-key", 22), d, e)
        .await
        .expect("put by Integer key");
    cache
        .typed(ProtoStreamMarshaller::<i64>::new(), products())
        .put(&4_300_000_000, &interop_product("rust-long-key", 23), d, e)
        .await
        .expect("put by Long key");
    cache
        .typed(strings(), ProtoStreamMarshaller::<InteropTagged>::new())
        .put(
            &"rust-tagged".to_string(),
            &interop_tagged("rust-type-id"),
            d,
            e,
        )
        .await
        .expect("put a type with an id");
}

/// Writes and reads keys in a loop, each read checking the value just
/// written, while `docker <action>` takes the second node of the cluster
/// down, then for a few seconds more. Without retries, one of them
/// fails with the connection closed under it; with them, none does. Returns how many operations ran
/// and every error one of them returned.
///
/// The two-node cluster keeps two owners per segment, so every key
/// stays on the surviving node and no operation has a reason to fail:
/// any error is the client not failing over. Run after every other
/// cluster test, since it leaves the second node down; CI gives each
/// action a fresh cluster (`docs/adr/0011-retry-policy-and-node-health.md`).
async fn load_while_the_second_node_goes_down(action: &str) -> (usize, Vec<String>) {
    let user = env_or("INFINISPAN_USER", "testuser");
    let pass = env_or("INFINISPAN_PASS", "testpass");
    let node = env_or("INFINISPAN_CLUSTER_NODE1", "infinispan-cluster-node1");
    let client = HotRodClient::builder()
        .servers(cluster_seed_addrs().iter().map(SocketAddr::to_string))
        .plain(user, pass)
        .connect()
        .await
        .expect("connect");
    let cache = client.cache(cluster_cache_name());

    // Enough keys that the second node owns many of them as primary.
    let keys: Vec<Vec<u8>> = (0..200)
        .map(|i| format!("ci-node-failure-{action}-{i}").into_bytes())
        .collect();
    for key in &keys {
        cache
            .put(key, b"0", Expiration::Default, Expiration::Default)
            .await
            .expect("put before the node goes down");
    }

    let running = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let load = {
        let cache = cache.clone();
        let keys = keys.clone();
        let running = running.clone();
        tokio::spawn(async move {
            let mut ops = 0;
            let mut errors = Vec::new();
            let mut round = 1u64;
            while running.load(std::sync::atomic::Ordering::SeqCst) {
                let value = round.to_string().into_bytes();
                for key in &keys {
                    let key_name = String::from_utf8_lossy(key).into_owned();
                    if let Err(err) = cache
                        .put(
                            key.as_slice(),
                            value.as_slice(),
                            Expiration::Default,
                            Expiration::Default,
                        )
                        .await
                    {
                        errors.push(format!("put {key_name}: {err}"));
                        continue;
                    }
                    let read: hotrod_protocol::Result<Option<Vec<u8>>> =
                        cache.get(key.as_slice()).await;
                    match read {
                        Ok(Some(read)) if read == value => {}
                        Ok(other) => errors.push(format!(
                            "get {key_name}: expected round {round}, read {:?}",
                            other.map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
                        )),
                        Err(err) => errors.push(format!("get {key_name}: {err}")),
                    }
                    ops += 2;
                }
                round += 1;
            }
            (ops, errors)
        })
    };

    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    // On the blocking pool, so the load keeps running while docker waits
    // for the node to stop.
    let command = (action.to_string(), node.clone());
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new("docker")
            .args([command.0.as_str(), command.1.as_str()])
            .stdout(std::process::Stdio::null())
            .status()
    })
    .await
    .expect("the docker task panicked")
    .expect("run docker");
    assert!(status.success(), "docker {action} {node} failed");
    // Long enough for the cluster to notice and for the client to have
    // tried the node again after its quarantine.
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    running.store(false, std::sync::atomic::Ordering::SeqCst);
    load.await.expect("the load task panicked")
}

/// A rolling restart: the node shuts down cleanly, leaves the cluster,
/// and may answer `0x88` (stopping) while it does.
#[tokio::test]
#[ignore]
async fn cluster_node_failure_on_a_clean_stop_keeps_every_operation_working() {
    let _guard = lock_live_server();
    let (ops, errors) = load_while_the_second_node_goes_down("stop").await;
    assert!(ops > 0, "no operation ran");
    assert!(
        errors.is_empty(),
        "{} of {ops} operations failed: {errors:#?}",
        errors.len()
    );
}

/// A crash: the node disappears without a word, and the client learns
/// it from its own connections.
#[tokio::test]
#[ignore]
async fn cluster_node_failure_on_a_crash_keeps_every_operation_working() {
    let _guard = lock_live_server();
    let (ops, errors) = load_while_the_second_node_goes_down("kill").await;
    assert!(ops > 0, "no operation ran");
    assert!(
        errors.is_empty(),
        "{} of {ops} operations failed: {errors:#?}",
        errors.len()
    );
}
