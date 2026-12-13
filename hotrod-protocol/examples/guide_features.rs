//! Examples of events, near caching, transactions, queries, counters,
//! multimaps, tasks, administration and statistics for the Rust client
//! guide (`documentation/`). Each function is one
//! example; the program only checks that they compile.

use std::time::Duration;

use hotrod_protocol::{
    AdminFlag, CacheConfig, CacheEvent, CounterConfiguration, CounterType, Expiration,
    HotRodClient, NearCacheOptions, QueryRow, QueryValue, RemoteCache, Storage,
};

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

async fn query(client: &HotRodClient, cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::query[]
    client
        .register_proto_schema(
            "library.proto",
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

async fn tasks(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::tasks[]
    let result = cache
        .execute("hello", &[("greeting".to_string(), b"Hi".to_vec())])
        .await?;
    // end::tasks[]
    let _ = result;
    Ok(())
}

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

    // The listener example waits for events forever: let it see one
    // write, then stop it.
    let listening = {
        let cache = cache.clone();
        tokio::spawn(async move { listener(&cache).await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    cache
        .put(b"listened", b"1", Expiration::Default, Expiration::Default)
        .await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    listening.abort();

    near_cache(&cache).await?;

    // Transactions, multimaps and queries need caches of their own.
    let admin = client.administration().with_flags([AdminFlag::Volatile]);
    admin
        .get_or_create_cache(
            "accounts",
            CacheConfig::Definition(
                "<local-cache><encoding media-type=\"application/octet-stream\"/><transaction mode=\"NON_XA\" locking=\"OPTIMISTIC\"/></local-cache>".to_string(),
            ),
        )
        .await?;
    admin
        .get_or_create_cache(
            "roles",
            CacheConfig::Definition(
                "<local-cache><encoding media-type=\"application/octet-stream\"/></local-cache>"
                    .to_string(),
            ),
        )
        .await?;
    admin
        .get_or_create_cache(
            "books",
            CacheConfig::Definition(
                "<local-cache><encoding media-type=\"application/x-protostream\"/></local-cache>"
                    .to_string(),
            ),
        )
        .await?;
    transaction(&client.cache("accounts")).await?;
    multimap(&client).await?;

    // Queries read Protobuf values, so they get a cache of their own,
    // free of the raw bytes the other examples write.
    query(&client, &client.cache("books")).await?;
    counters(&client).await?;
    administration(&client).await?;
    statistics(&client, &cache).await;

    // `tasks` needs a task deployed on the server, so it is only
    // compiled.
    let _ = tasks;
    println!("every feature example ran");
    Ok(())
}
