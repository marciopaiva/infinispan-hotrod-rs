//! Examples of events, near caching, transactions, queries, counters,
//! multimaps, tasks, administration and statistics for the Rust client
//! guide (`documentation/`). Each function is one
//! example; the program only checks that they compile.

use std::time::Duration;

use hotrod_protocol::{
    AdminFlag, CacheConfig, CacheEvent, CacheEventInterests, CounterConfiguration, CounterType,
    Error, Expiration, HotRodClient, ListenOptions, NearCacheOptions, QueryRow, QueryValue,
    RemoteCache, Storage,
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

async fn listener_options(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::listener-options[]
    let mut listener = cache
        .listen_with(&ListenOptions {
            interests: CacheEventInterests {
                created: true,
                modified: false,
                removed: true,
                expired: false,
            },
            include_current_state: true,
            ..ListenOptions::default()
        })
        .await?;
    // end::listener-options[]

    // tag::listener-timeout[]
    while let Some(event) = listener.next_timeout(Duration::from_secs(1)).await {
        match event? {
            Some(event) => println!("{event:?}"),
            None => break, // no event within a second
        }
    }
    listener.close().await?;
    // end::listener-timeout[]
    Ok(())
}

async fn near_cache(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::near-cache[]
    let near = cache
        .near_cache(NearCacheOptions { max_entries: 5_000 })
        .await?;
    let first = near.get(b"product:1").await?; // read from the server
    let again = near.get(b"product:1").await?; // served locally
                                               // end::near-cache[]
    assert!(first.is_some());
    assert_eq!(first, again);

    // tag::near-cache-statistics[]
    let stats = near.near_cache_statistics();
    println!(
        "{} hits, {} misses, {} invalidations, {} entries",
        stats.hits, stats.misses, stats.invalidations, stats.size
    );
    if !near.is_alive() {
        // The listener stopped: create a new near cache to cache again.
    }
    // end::near-cache-statistics[]
    assert_eq!((stats.hits, stats.misses, stats.size), (1, 1, 1));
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

async fn transaction_conflict(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    // tag::transaction-conflict[]
    let mut tx = cache.begin_transaction();
    tx.get(b"account:a").await?;

    // Another client changes the entry after the transaction read it.
    cache
        .put(
            b"account:a",
            b"50",
            Expiration::Default,
            Expiration::Default,
        )
        .await?;

    tx.put(
        b"account:a",
        b"80",
        Expiration::Default,
        Expiration::Default,
    );
    match tx.commit().await {
        Err(Error::TransactionRolledBack) => println!("retry the whole transaction"),
        other => other?,
    }
    // end::transaction-conflict[]
    assert_eq!(cache.get(b"account:a").await?, Some(b"50".to_vec()));
    Ok(())
}

async fn transactional_cache(client: &HotRodClient) -> hotrod_protocol::Result<()> {
    // tag::transactional-cache[]
    client
        .administration()
        .with_flags([AdminFlag::Volatile])
        .get_or_create_cache(
            "accounts",
            CacheConfig::Definition(
                "<distributed-cache>\
                   <encoding media-type=\"application/octet-stream\"/>\
                   <transaction mode=\"NON_XA\" locking=\"OPTIMISTIC\"/>\
                 </distributed-cache>"
                    .to_string(),
            ),
        )
        .await?;
    // end::transactional-cache[]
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

    // tag::counter-bounded[]
    counters
        .define(
            "seats",
            CounterConfiguration {
                counter_type: CounterType::BoundedStrong {
                    lower_bound: 0,
                    upper_bound: 100,
                },
                initial_value: 100,
                storage: Storage::Volatile,
            },
        )
        .await?;
    let seats = counters.strong_counter("seats");
    match seats.add_and_get(-101).await {
        Err(Error::CounterOutOfBounds) => println!("not enough seats"),
        left => println!("{} seats left", left?),
    }
    // end::counter-bounded[]
    // The server moved the counter to its bound.
    assert_eq!(seats.get_value().await?, 0);
    seats.reset().await?;

    // tag::counter-operations[]
    let current = seats.get_value().await?;
    let left = seats.add_and_get(-2).await?;
    let swapped = seats.compare_and_set(98, 90).await?;
    let previous = seats.get_and_set(50).await?;
    seats.reset().await?; // back to the initial value
                          // end::counter-operations[]
    assert_eq!((current, left, swapped, previous), (100, 98, true, 90));

    // tag::counter-weak[]
    counters
        .define(
            "page-views",
            CounterConfiguration {
                counter_type: CounterType::Weak {
                    concurrency_level: 16,
                },
                initial_value: 0,
                storage: Storage::Volatile,
            },
        )
        .await?;
    counters.weak_counter("page-views").increment().await?;
    // end::counter-weak[]

    // tag::counter-manage[]
    for name in counters.names().await? {
        println!("{name}: {:?}", counters.get_configuration(&name).await?);
    }
    let defined = counters.is_defined("seats").await?;
    // end::counter-manage[]
    assert!(defined);

    // tag::counter-listener[]
    let mut changes = seats.listen().await?;
    seats.decrement_and_get().await?;
    if let Some(change) = changes.next().await {
        let change = change?;
        println!("{} -> {}", change.old_value, change.new_value);
    }
    changes.close().await?;
    // end::counter-listener[]

    for name in ["seats", "orders"] {
        counters.strong_counter(name).remove().await?;
    }
    Ok(())
}

async fn multimap(client: &HotRodClient) -> hotrod_protocol::Result<()> {
    // tag::multimap[]
    let roles = client.multimap_cache("roles", false);
    // end::multimap[]

    // tag::multimap-put[]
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
    // Both values.
    let all = roles.get(b"user:42").await?;
    // end::multimap-put[]
    assert_eq!(all.len(), 2);

    // tag::multimap-metadata[]
    if let Some(entry) = roles.get_with_metadata(b"user:42").await? {
        println!(
            "{} values, created {:?}, lifespan {:?}",
            entry.values.len(),
            entry.created,
            entry.lifespan
        );
    }
    // end::multimap-metadata[]

    // tag::multimap-contains[]
    let has_user = roles.contains_key(b"user:42").await?;
    let is_admin = roles.contains_entry(b"user:42", b"admin").await?;
    let any_editor = roles.contains_value(b"editor").await?;
    let pairs = roles.size().await?;
    // end::multimap-contains[]
    assert_eq!(
        (has_user, is_admin, any_editor, pairs),
        (true, true, true, 2)
    );

    // tag::multimap-remove[]
    let one = roles.remove_entry(b"user:42", b"admin").await?;
    let rest = roles.remove_key(b"user:42").await?;
    // end::multimap-remove[]
    assert_eq!((one, rest), (true, true));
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

    listener_options(&cache).await?;
    cache
        .put(
            b"product:1",
            b"tea",
            Expiration::Default,
            Expiration::Default,
        )
        .await?;
    near_cache(&cache).await?;

    // Transactions, multimaps and queries need caches of their own.
    let admin = client.administration().with_flags([AdminFlag::Volatile]);
    transactional_cache(&client).await?;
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
    let accounts = client.cache("accounts");
    transaction(&accounts).await?;
    transaction_conflict(&accounts).await?;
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
