//! Connection examples for the Rust client guide
//! (`documentation/`). Each function is one example;
//! the program only checks that they compile.

use std::net::SocketAddr;
use std::time::Duration;

use hotrod_protocol::{ClientBuilder, ClientIntelligence, HotRodClient, TlsConfig};

#[allow(dead_code)]
async fn builder() -> hotrod_protocol::Result<HotRodClient> {
    // tag::builder[]
    let client = HotRodClient::builder()
        .servers(["cache-1.example.com:11222", "cache-2.example.com:11222"])
        .scram("app", "secret")
        .timeout(Duration::from_secs(5))
        .max_retries(3)
        .connect()
        .await?;
    // end::builder[]
    Ok(client)
}

#[allow(dead_code)]
async fn uri() -> hotrod_protocol::Result<HotRodClient> {
    // tag::uri[]
    let client = ClientBuilder::from_uri(
        "hotrods://app:secret@cache-1.example.com,cache-2.example.com?trust_ca=/etc/infinispan/ca.pem",
    )?
    .connect()
    .await?;
    // end::uri[]
    Ok(client)
}

#[allow(dead_code)]
async fn tls() -> hotrod_protocol::Result<HotRodClient> {
    // tag::tls[]
    let tls = TlsConfig {
        server_name: "cache-1.example.com".to_string(),
        ca_certificate: Some(std::fs::read("/etc/infinispan/ca.pem")?),
        client_identity: None,
    };
    let client = HotRodClient::builder()
        .server("cache-1.example.com:11222")
        .tls(tls)
        .scram("app", "secret")
        .connect()
        .await?;
    // end::tls[]
    Ok(client)
}

#[allow(dead_code)]
async fn mutual_tls() -> hotrod_protocol::Result<TlsConfig> {
    // tag::mutual-tls[]
    let tls = TlsConfig {
        server_name: "cache-1.example.com".to_string(),
        ca_certificate: Some(std::fs::read("/etc/infinispan/ca.pem")?),
        client_identity: Some((
            std::fs::read("/etc/infinispan/client.pem")?,
            std::fs::read("/etc/infinispan/client.key")?,
        )),
    };
    // end::mutual-tls[]
    Ok(tls)
}

#[allow(dead_code)]
async fn mechanisms() -> hotrod_protocol::Result<()> {
    // tag::mechanisms[]
    let scram = HotRodClient::builder().scram("app", "secret");
    let scram_sha256 = HotRodClient::builder().scram_sha256("app", "secret");
    let digest = HotRodClient::builder().digest("app", "secret");
    // PLAIN sends the password as is: use it over TLS only.
    let plain = HotRodClient::builder().plain("app", "secret");
    let oauth = HotRodClient::builder().oauthbearer("eyJhbGciOi...");
    // EXTERNAL uses the client certificate of the TLS settings.
    let external = HotRodClient::builder().external();
    // end::mechanisms[]
    let _ = (scram, scram_sha256, digest, plain, oauth, external);
    Ok(())
}

#[allow(dead_code)]
async fn failover(client: &HotRodClient) -> hotrod_protocol::Result<()> {
    // tag::failover[]
    let backup = vec![SocketAddr::from(([10, 0, 1, 10], 11222))];
    client.add_cluster("backup", backup)?;
    client.set_server_failure_timeout(Some(Duration::from_secs(30)));

    // Moves to the backup cluster now, instead of waiting for a failure.
    client.switch_to_cluster("backup")?;
    println!("active cluster: {}", client.active_cluster_name());
    // end::failover[]
    Ok(())
}

#[allow(dead_code)]
async fn basic_intelligence() -> hotrod_protocol::Result<HotRodClient> {
    // tag::basic-intelligence[]
    let client = HotRodClient::builder()
        .server("127.0.0.1:11222")
        .client_intelligence(ClientIntelligence::Basic)
        .scram("admin", "password")
        .connect()
        .await?;
    // end::basic-intelligence[]
    Ok(client)
}

fn main() {}
