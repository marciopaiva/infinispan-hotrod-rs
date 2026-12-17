//! Cache operation examples for the Rust client guide
//! (`documentation/`). Each function is one example. Run them against the server the
//! guide starts, with its `demo` cache:
//! `cargo run --example guide_cache_operations`. CI runs them against Infinispan 16.

use hotrod_protocol::{
    Expiration, Flags, HotRodClient, IterationOptions, Marshaller, RemoteCache, Utf8Marshaller,
    VersionedResult,
};

async fn basic(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::basic[]
    cache
        .put(b"user:42", b"Ada", Expiration::Default, Expiration::Default)
        .await?;
    let name = cache.get(b"user:42").await?;
    let exists = cache.contains_key(b"user:42").await?;
    let removed = cache.remove(b"user:42").await?;
    // end::basic[]
    let _ = (name, exists, removed);
    Ok(())
}

async fn expiration(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::expiration[]
    // Expires 60 seconds after it is written, or after 10 seconds unread.
    cache
        .put(
            b"session:1",
            b"...",
            Expiration::Seconds(60),
            Expiration::Seconds(10),
        )
        .await?;
    // Never expires, whatever the cache's own default says.
    cache
        .put(
            b"config",
            b"...",
            Expiration::Immortal,
            Expiration::Immortal,
        )
        .await?;
    // end::expiration[]
    Ok(())
}

async fn conditional(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::conditional[]
    let stored = cache
        .put_if_absent(
            b"lock:job",
            b"worker-1",
            Expiration::Seconds(30),
            Expiration::Default,
        )
        .await?;
    let replaced = cache
        .replace(
            b"lock:job",
            b"worker-2",
            Expiration::Seconds(30),
            Expiration::Default,
        )
        .await?;
    // end::conditional[]
    let _ = (stored, replaced);
    Ok(())
}

async fn versioned(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::versioned[]
    if let Some(entry) = cache.get_with_version(b"stock:item-7").await? {
        let result = cache
            .replace_if_unmodified(
                b"stock:item-7",
                b"41",
                entry.version,
                Expiration::Default,
                Expiration::Default,
            )
            .await?;
        match result {
            VersionedResult::Success => println!("updated"),
            VersionedResult::Stale => println!("changed by someone else: read it again"),
            VersionedResult::NotFound => println!("removed in the meantime"),
        }
    }
    // end::versioned[]
    Ok(())
}

async fn previous(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::previous[]
    let before = cache
        .get_and_put(b"counter", b"2", Expiration::Default, Expiration::Default)
        .await?;
    let replaced = cache
        .get_and_replace(b"counter", b"3", Expiration::Default, Expiration::Default)
        .await?;
    let removed = cache.get_and_remove(b"counter").await?;
    // end::previous[]
    let _ = (before, replaced, removed);
    Ok(())
}

async fn flags(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::flags[]
    let quiet = cache.with_flags(Flags::SKIP_LISTENER_NOTIFICATION | Flags::SKIP_CACHE_LOAD);
    quiet
        .put(b"warmup", b"...", Expiration::Default, Expiration::Default)
        .await?;
    // `cache` itself still sends no flags.
    // end::flags[]
    Ok(())
}

async fn bulk(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::bulk[]
    cache
        .put_all(
            [(b"a".as_slice(), b"1".as_slice()), (b"b", b"2")],
            Expiration::Default,
            Expiration::Default,
        )
        .await?;
    let found = cache.get_all([b"a".as_slice(), b"b", b"missing"]).await?;
    // `found` holds `a` and `b`; a missing key is left out.
    // end::bulk[]
    let _ = found;
    Ok(())
}

async fn streams(cache: &RemoteCache, data: &[u8]) -> hotrod_protocol::Result<()> {
    // tag::streams[]
    let mut upload = cache
        .put_stream(
            b"report.pdf",
            Expiration::Default,
            Expiration::Default,
            64 * 1024,
        )
        .await?;
    for chunk in data.chunks(64 * 1024) {
        upload.write_chunk(chunk).await?;
    }
    upload.finish().await?;

    if let Some(mut download) = cache.get_stream(b"report.pdf", 64 * 1024).await? {
        while let Some(chunk) = download.next_chunk().await? {
            println!("read {} bytes", chunk.len());
        }
    }
    // end::streams[]
    Ok(())
}

async fn iteration(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::iteration[]
    let mut entries = cache.iter().await?;
    while let Some(entry) = entries.next_entry().await? {
        println!("{:?} = {:?}", entry.key, entry.value);
    }
    // end::iteration[]

    // tag::iteration-options[]
    let mut entries = cache
        .iter_with(IterationOptions {
            batch_size: 500,
            ..IterationOptions::default()
        })
        .await?;
    while let Some(entry) = entries.next_entry().await? {
        println!(
            "{:?}: version {}, lifespan {:?}",
            entry.key, entry.version, entry.lifespan
        );
    }
    // end::iteration-options[]
    Ok(())
}

// tag::marshaller[]
/// Stores a temperature as four bytes, in tenths of a degree.
struct TemperatureMarshaller;

impl Marshaller for TemperatureMarshaller {
    type Value = f64;
    type Error = std::array::TryFromSliceError;

    fn marshall(&self, value: &f64) -> Result<Vec<u8>, Self::Error> {
        let tenths = (value * 10.0).round() as i32;
        Ok(tenths.to_be_bytes().to_vec())
    }

    fn unmarshall(&self, bytes: &[u8]) -> Result<f64, Self::Error> {
        let tenths = i32::from_be_bytes(bytes.try_into()?);
        Ok(f64::from(tenths) / 10.0)
    }
}
// end::marshaller[]

async fn custom_marshaller(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::custom-marshaller[]
    let temperatures = cache.typed(Utf8Marshaller, TemperatureMarshaller);
    let city = "Lisbon".to_string();
    temperatures
        .put(&city, &21.5, Expiration::Default, Expiration::Default)
        .await?;
    let now: Option<f64> = temperatures.get(&city).await?;
    // end::custom-marshaller[]
    assert_eq!(now, Some(21.5));
    Ok(())
}

async fn typed(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::typed[]
    let names = cache.typed(Utf8Marshaller, Utf8Marshaller);
    names
        .put(
            &"user:42".to_string(),
            &"Ada".to_string(),
            Expiration::Default,
            Expiration::Default,
        )
        .await?;
    let name: Option<String> = names.get(&"user:42".to_string()).await?;
    // end::typed[]
    let _ = name;
    Ok(())
}

/// Connects as the guide's server setup does: `admin` on localhost.
async fn connect() -> hotrod_protocol::Result<HotRodClient> {
    HotRodClient::builder()
        .server("127.0.0.1:11222")
        .scram("admin", "password")
        .connect()
        .await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> hotrod_protocol::Result<()> {
    let client = connect().await?;
    let cache = client.cache("demo");
    basic(&cache).await?;
    expiration(&cache).await?;
    conditional(&cache).await?;
    versioned(&cache).await?;
    previous(&cache).await?;
    flags(&cache).await?;
    bulk(&cache).await?;
    streams(&cache, &vec![7; 200 * 1024]).await?;
    iteration(&cache).await?;
    typed(&cache).await?;
    custom_marshaller(&cache).await?;
    println!("every cache operation example ran");
    Ok(())
}
