//! Examples of events, near caching, transactions, queries, counters,
//! multimaps, tasks, administration and statistics for the Rust client
//! guide (`documentation/titles/rust-client`). Each function is one
//! example; the program only checks that they compile.

use hotrod_protocol::{
    AdminFlag, CacheConfig, CacheEvent, CounterConfiguration, CounterType, Expiration,
    HotRodClient, NearCacheOptions, QueryRow, QueryValue, RemoteCache, Storage,
};

#[allow(dead_code)]
async fn listener(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::listener[]
    let mut listener = cache.listen().await?;
    while let Some(event) = listener.next().await {
        match event? {
            CacheEvent::Created { key, .. } => println!("created {key:?}"),
            CacheEvent::Modified { key, .. } => println!("modified {key:?}"),
            CacheEvent::Removed { key, .. } => println!("removed {key:?}"),
            _ => {}
        }
    }
    // end::listener[]
    Ok(())
}

#[allow(dead_code)]
async fn near_cache(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::near-cache[]
    let near = cache
        .near_cache(NearCacheOptions { max_entries: 5_000 })
        .await?;
    let first = near.get(b"product:1").await?; // read from the server
    let again = near.get(b"product:1").await?; // served locally
    let stats = near.near_cache_statistics();
    // end::near-cache[]
    let _ = (first, again, stats);
    Ok(())
}

#[allow(dead_code)]
async fn transaction(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::transaction[]
    let mut tx = cache.begin_transaction();
    let balance = tx.get(b"account:a").await?;
    tx.put(
        b"account:a",
        b"90",
        Expiration::Default,
        Expiration::Default,
    );
    tx.put(
        b"account:b",
        b"110",
        Expiration::Default,
        Expiration::Default,
    );
    // Both writes apply together, or neither does.
    tx.commit().await?;
    // end::transaction[]
    let _ = balance;
    Ok(())
}

#[allow(dead_code)]
async fn query(client: &HotRodClient, cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::query[]
    client
        .register_proto_schema(
            "book.proto",
            "package library;\nmessage Book {\n  optional string title = 1;\n  optional int32 year = 2;\n}\n",
        )
        .await?;

    let result = cache
        .query("FROM library.Book WHERE year > :year")
        .param("year", QueryValue::Int32(2000))
        .max_results(10)
        .execute()
        .await?;
    for row in result.rows {
        if let QueryRow::Entity(bytes) = row {
            println!("a book of {} bytes", bytes.len());
        }
    }
    // end::query[]

    // tag::query-stream[]
    let mut rows = cache.query("SELECT title FROM library.Book").stream(100);
    while let Some(row) = rows.next_row().await? {
        if let QueryRow::Columns(columns) = row {
            println!("{columns:?}");
        }
    }
    // end::query-stream[]

    // tag::query-statement[]
    let removed = cache
        .query("DELETE FROM library.Book WHERE year < :year")
        .param("year", QueryValue::Int32(1900))
        .execute_statement()
        .await?;
    // end::query-statement[]
    let _ = removed;
    Ok(())
}

#[allow(dead_code)]
async fn counters(client: &HotRodClient) -> hotrod_protocol::Result<()> {
    // tag::counters[]
    let counters = client.counters();
    counters
        .define(
            "orders",
            CounterConfiguration {
                counter_type: CounterType::UnboundedStrong,
                initial_value: 0,
                storage: Storage::Persistent,
            },
        )
        .await?;
    let orders = counters.strong_counter("orders");
    let total = orders.increment_and_get().await?;
    // end::counters[]
    let _ = total;
    Ok(())
}

#[allow(dead_code)]
async fn multimap(client: &HotRodClient) -> hotrod_protocol::Result<()> {
    // tag::multimap[]
    let roles = client.multimap_cache("roles", false);
    roles
        .put(
            b"user:42",
            b"admin",
            Expiration::Default,
            Expiration::Default,
        )
        .await?;
    roles
        .put(
            b"user:42",
            b"editor",
            Expiration::Default,
            Expiration::Default,
        )
        .await?;
    let all = roles.get(b"user:42").await?; // both values
                                            // end::multimap[]
    let _ = all;
    Ok(())
}

#[allow(dead_code)]
async fn tasks(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::tasks[]
    let result = cache
        .execute("hello", &[("greeting".to_string(), b"Hi".to_vec())])
        .await?;
    // end::tasks[]
    let _ = result;
    Ok(())
}

#[allow(dead_code)]
async fn administration(client: &HotRodClient) -> hotrod_protocol::Result<()> {
    // tag::administration[]
    client
        .administration()
        .with_flags([AdminFlag::Volatile])
        .create_cache(
            "sessions",
            CacheConfig::Definition(
                "<distributed-cache><encoding media-type=\"application/octet-stream\"/></distributed-cache>"
                    .to_string(),
            ),
        )
        .await?;
    let names = client.administration().cache_names().await?;
    client.administration().remove_cache("sessions").await?;
    // end::administration[]
    let _ = names;
    Ok(())
}

#[allow(dead_code)]
async fn statistics(client: &HotRodClient, cache: &RemoteCache) {
    // tag::statistics[]
    let stats = cache.statistics();
    println!("{} hits, {} misses", stats.remote_hits, stats.remote_misses);

    for pool in client.pool_statistics() {
        println!(
            "{}: {} idle, {} checked out",
            pool.address, pool.idle_connections, pool.checked_out_connections
        );
    }
    // end::statistics[]
}

fn main() {}
