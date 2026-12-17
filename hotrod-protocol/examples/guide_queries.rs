//! Ickle queries over indexed caches, for the Rust client guide
//! (`documentation/`). Run it against the server the guide starts:
//! `cargo run --example guide_queries`. Every result is checked, since
//! the guide shows these queries as working ones.

use hotrod_protocol::{
    AdminFlag, CacheConfig, Expiration, HotRodClient, ProtoMessage, ProtoStreamMarshaller,
    QueryRow, QueryValue, RemoteCache, TypedCache, TypedQueryRow,
};

#[derive(Clone, PartialEq, prost::Message)]
struct Address {
    #[prost(string, tag = "1")]
    city: String,
    #[prost(string, tag = "2")]
    country: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Person {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(int32, tag = "2")]
    age: i32,
    #[prost(message, repeated, tag = "3")]
    addresses: Vec<Address>,
}
hotrod_protocol::proto_message!(Person, "guide.Person");

#[derive(Clone, PartialEq, prost::Message)]
struct Restaurant {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(double, tag = "2")]
    latitude: f64,
    #[prost(double, tag = "3")]
    longitude: f64,
}
hotrod_protocol::proto_message!(Restaurant, "guide.Restaurant");

// tag::article[]
#[derive(Clone, PartialEq, prost::Message)]
struct Article {
    #[prost(string, tag = "1")]
    title: String,
    #[prost(string, tag = "2")]
    topic: String,
    #[prost(string, tag = "3")]
    summary: String,
    // The server cannot index a packed field.
    #[prost(float, repeated, packed = "false", tag = "4")]
    embedding: Vec<f32>,
}
hotrod_protocol::proto_message!(Article, "guide.Article");
// end::article[]

type Entities<T> = TypedCache<ProtoStreamMarshaller<String>, ProtoStreamMarshaller<T>>;

async fn store<T: ProtoMessage>(
    cache: &RemoteCache,
    entries: Vec<(&str, T)>,
) -> hotrod_protocol::Result<Entities<T>>
where
    ProtoStreamMarshaller<T>: hotrod_protocol::Marshaller<Value = T>,
{
    let typed = cache.typed(
        ProtoStreamMarshaller::<String>::new(),
        ProtoStreamMarshaller::<T>::new(),
    );
    for (key, value) in entries {
        typed
            .put(
                &key.to_string(),
                &value,
                Expiration::Default,
                Expiration::Default,
            )
            .await?;
    }
    Ok(typed)
}

/// The first column of every row, for the checks below.
fn names(rows: &[QueryRow]) -> Vec<String> {
    rows.iter()
        .map(|row| match row {
            QueryRow::Columns(columns) => match &columns[0] {
                QueryValue::String(name) => name.clone(),
                other => panic!("expected a string, got {other:?}"),
            },
            QueryRow::Entity(_) => panic!("expected a projection"),
        })
        .collect()
}

async fn people(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    let person = |name: &str, age, cities: &[(&str, &str)]| Person {
        name: name.into(),
        age,
        addresses: cities
            .iter()
            .map(|(city, country)| Address {
                city: city.to_string(),
                country: country.to_string(),
            })
            .collect(),
    };
    let people = store(
        cache,
        vec![
            ("ada", person("Ada", 36, &[("London", "UK")])),
            (
                "grace",
                person("Grace", 45, &[("New York", "US"), ("London", "UK")]),
            ),
            ("linus", person("Linus", 21, &[("Helsinki", "FI")])),
        ],
    )
    .await?;

    // tag::filter[]
    let result = people
        .query("FROM guide.Person WHERE age > :minAge AND name LIKE 'G%'")
        .param("minAge", QueryValue::Int32(30))
        .execute()
        .await?;
    for row in &result.rows {
        if let TypedQueryRow::Entity(person) = row {
            println!("{} is {}", person.name, person.age);
        }
    }
    // end::filter[]
    assert_eq!(result.rows.len(), 1);

    // tag::projection[]
    let result = cache
        .query("SELECT name, age FROM guide.Person ORDER BY age DESC")
        .execute()
        .await?;
    for row in &result.rows {
        if let QueryRow::Columns(columns) = row {
            if let [QueryValue::String(name), QueryValue::Int32(age)] = columns.as_slice() {
                println!("{name} is {age}");
            }
        }
    }
    // end::projection[]
    assert_eq!(names(&result.rows), ["Grace", "Ada", "Linus"]);
    assert!(matches!(
        &result.rows[0],
        QueryRow::Columns(columns) if columns[1] == QueryValue::Int32(45)
    ));

    // tag::pagination[]
    let page = cache
        .query("SELECT name FROM guide.Person ORDER BY name")
        .start_offset(0)
        .max_results(2)
        .execute()
        .await?;
    println!("{} of {} people", page.rows.len(), page.hit_count);
    // end::pagination[]
    assert_eq!(names(&page.rows), ["Ada", "Grace"]);
    assert_eq!((page.hit_count, page.hit_count_exact), (3, true));

    // tag::nested[]
    let londoners = cache
        .query("SELECT p.name FROM guide.Person p WHERE p.addresses.city = :city ORDER BY p.name")
        .param("city", QueryValue::String("London".into()))
        .execute()
        .await?;
    // end::nested[]
    assert_eq!(names(&londoners.rows), ["Ada", "Grace"]);

    // tag::aggregation[]
    let count = cache
        .query("SELECT COUNT(p.name), AVG(p.age) FROM guide.Person p")
        .execute()
        .await?;
    // end::aggregation[]
    assert_eq!(
        count.rows,
        [QueryRow::Columns(vec![
            QueryValue::Int64(3),
            QueryValue::Int32(34)
        ])]
    );
    Ok(())
}

async fn restaurants(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    let at = |name: &str, latitude, longitude| Restaurant {
        name: name.into(),
        latitude,
        longitude,
    };
    store(
        cache,
        vec![
            ("trevi", at("Trevi", 41.9009, 12.4833)),
            ("navona", at("Navona", 41.8992, 12.4731)),
            ("ostia", at("Ostia", 41.7325, 12.2793)),
        ],
    )
    .await?;

    // tag::circle[]
    let nearby = cache
        .query(
            "SELECT r.name FROM guide.Restaurant r \
             WHERE r.location WITHIN CIRCLE(41.9, 12.48, :distance km) ORDER BY r.name",
        )
        .param("distance", QueryValue::Double(2.0))
        .execute()
        .await?;
    // end::circle[]
    assert_eq!(names(&nearby.rows), ["Navona", "Trevi"]);

    // tag::box[]
    let in_box = cache
        .query(
            "SELECT r.name FROM guide.Restaurant r \
             WHERE r.location WITHIN BOX(41.91, 12.47, 41.89, 12.48)",
        )
        .execute()
        .await?;
    // end::box[]
    assert_eq!(names(&in_box.rows), ["Navona"]);

    // tag::polygon[]
    let in_polygon = cache
        .query(
            "SELECT r.name FROM guide.Restaurant r WHERE r.location WITHIN \
             POLYGON((41.91, 12.48), (41.91, 12.49), (41.89, 12.49), (41.89, 12.48))",
        )
        .execute()
        .await?;
    // end::polygon[]
    assert_eq!(names(&in_polygon.rows), ["Trevi"]);

    // tag::distance[]
    let by_distance = cache
        .query(
            "SELECT r.name, distance(r.location, 41.9, 12.48) FROM guide.Restaurant r \
             ORDER BY distance(r.location, 41.9, 12.48)",
        )
        .execute()
        .await?;
    // end::distance[]
    assert_eq!(names(&by_distance.rows), ["Trevi", "Navona", "Ostia"]);
    println!("by distance: {:?}", by_distance.rows);
    Ok(())
}

async fn articles(cache: &RemoteCache) -> hotrod_protocol::Result<()> {
    let article = |title: &str, topic: &str, summary: &str, embedding: [f32; 3]| Article {
        title: title.into(),
        topic: topic.into(),
        summary: summary.into(),
        embedding: embedding.to_vec(),
    };
    store(
        cache,
        vec![
            (
                "1",
                article("Rockets", "space", "a trip to the moon", [0.9, 0.1, 0.1]),
            ),
            (
                "2",
                article("Planets", "space", "a tour of the planets", [0.8, 0.3, 0.1]),
            ),
            (
                "3",
                article("Bread", "food", "a trip to the bakery", [0.1, 0.9, 0.2]),
            ),
        ],
    )
    .await?;

    // tag::knn[]
    let embedding = [0.9_f32, 0.1, 0.1];
    let similar = cache
        .query(format!(
            "SELECT a.title, score(a) FROM guide.Article a WHERE a.embedding <-> {embedding:?}~:k",
        ))
        .param("k", QueryValue::Int32(2))
        .execute()
        .await?;
    // end::knn[]
    assert_eq!(names(&similar.rows), ["Rockets", "Planets"]);
    println!("similar: {:?}", similar.rows);

    // tag::knn-filter[]
    let similar_food = cache
        .query(
            "SELECT a.title FROM guide.Article a \
             WHERE a.embedding <-> [0.9, 0.1, 0.1]~3 FILTERING a.topic = 'food'",
        )
        .execute()
        .await?;
    // end::knn-filter[]
    assert_eq!(names(&similar_food.rows), ["Bread"]);

    // tag::full-text[]
    let trips = cache
        .query("SELECT a.title FROM guide.Article a WHERE a.summary : 'trip' ORDER BY a.title")
        .execute()
        .await?;
    // end::full-text[]
    assert_eq!(names(&trips.rows), ["Bread", "Rockets"]);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> hotrod_protocol::Result<()> {
    let client = HotRodClient::builder()
        .server("127.0.0.1:11222")
        .scram("admin", "password")
        .connect()
        .await?;

    // tag::indexed-cache[]
    client
        .register_proto_schema("person.proto", include_str!("proto/person.proto"))
        .await?;
    client
        .administration()
        .with_flags([AdminFlag::Volatile])
        .get_or_create_cache(
            "people",
            CacheConfig::Definition(
                "<distributed-cache>\
                   <encoding media-type=\"application/x-protostream\"/>\
                   <indexing storage=\"local-heap\">\
                     <indexed-entities>\
                       <indexed-entity>guide.Person</indexed-entity>\
                     </indexed-entities>\
                   </indexing>\
                 </distributed-cache>"
                    .to_string(),
            ),
        )
        .await?;
    // end::indexed-cache[]

    let admin = client.administration().with_flags([AdminFlag::Volatile]);
    for (schema, source, cache, entity) in [
        (
            "restaurant.proto",
            include_str!("proto/restaurant.proto"),
            "restaurants",
            "guide.Restaurant",
        ),
        (
            "article.proto",
            include_str!("proto/article.proto"),
            "articles",
            "guide.Article",
        ),
    ] {
        client.register_proto_schema(schema, source).await?;
        admin
            .get_or_create_cache(
                cache,
                CacheConfig::Definition(format!(
                    "<distributed-cache><encoding media-type=\"application/x-protostream\"/>\
                     <indexing storage=\"local-heap\"><indexed-entities>\
                     <indexed-entity>{entity}</indexed-entity></indexed-entities></indexing>\
                     </distributed-cache>"
                )),
            )
            .await?;
    }
    assert_eq!(client.proto_schema_errors().await?, []);

    people(&client.cache("people")).await?;
    restaurants(&client.cache("restaurants")).await?;
    articles(&client.cache("articles")).await?;

    for cache in ["people", "restaurants", "articles"] {
        admin.remove_cache(cache).await?;
    }
    println!("every query example ran");
    Ok(())
}
