//! The first steps of the Rust client guide
//! (`documentation/titles/rust-client`). Run it against the server the
//! guide starts: `cargo run --example guide_getting_started`.

// tag::program[]
use hotrod_protocol::{Expiration, HotRodClient};

#[tokio::main(flavor = "current_thread")]
async fn main() -> hotrod_protocol::Result<()> {
    let client = HotRodClient::builder()
        .server("127.0.0.1:11222")
        .scram("admin", "password")
        .connect()
        .await?;
    let cache = client.cache("demo");

    cache
        .put(b"hello", b"world", Expiration::Default, Expiration::Default)
        .await?;
    let value = cache.get(b"hello").await?;
    println!("{:?}", value.map(String::from_utf8));
    Ok(())
}
// end::program[]
