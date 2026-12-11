//! Cache operation examples for the Rust client guide
//! (`documentation/titles/rust-client`). Each function is one example;
//! the program only checks that they compile.

use hotrod_protocol::{Expiration, Flags, RemoteCache, Utf8Marshaller, VersionedResult};

#[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
async fn iteration(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::iteration[]
    let mut entries = cache.iter().await?;
    while let Some(entry) = entries.next_entry().await? {
        println!("{:?} = {:?}", entry.key, entry.value);
    }
    // end::iteration[]
    Ok(())
}

#[allow(dead_code)]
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

fn main() {}
