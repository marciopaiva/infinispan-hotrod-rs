//! Storing entries the way the other Infinispan clients store them, for
//! the Rust client guide (`documentation/`). Run it against the server
//! the guide starts: `cargo run --example guide_protostream`.

use hotrod_protocol::protostream::{unwrap, wrap_scalar, Wrapped};
use hotrod_protocol::{
    CacheConfig, ContinuousQueryEventKind, Error, Expiration, HotRodClient, ProtoStreamMarshaller,
    QueryRow, QueryValue, TypedQueryRow,
};

// tag::message[]
#[derive(Clone, PartialEq, prost::Message)]
struct Book {
    #[prost(string, optional, tag = "1")]
    title: Option<String>,
    #[prost(int32, optional, tag = "2")]
    year: Option<i32>,
}
hotrod_protocol::proto_message!(Book, "library.Book");
// end::message[]

// tag::type-id[]
#[derive(Clone, PartialEq, prost::Message)]
struct Shelf {
    #[prost(string, optional, tag = "1")]
    label: Option<String>,
}
hotrod_protocol::proto_message!(Shelf, "library.Shelf", id = 100042);
// end::type-id[]

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = HotRodClient::builder()
        .server("127.0.0.1:11222")
        .scram("admin", "password")
        .connect()
        .await?;

    // tag::cache[]
    client
        .register_proto_schema(
            "library.proto",
            "package library;\n\
             message Book {\n  optional string title = 1;\n  optional int32 year = 2;\n}\n\
             /** @TypeId(100042) */\n\
             message Shelf {\n  optional string label = 1;\n}\n",
        )
        .await?;
    client
        .administration()
        .get_or_create_cache(
            "books",
            CacheConfig::Definition(
                "<distributed-cache><encoding media-type=\"application/x-protostream\"/></distributed-cache>"
                    .into(),
            ),
        )
        .await?;
    // end::cache[]

    // tag::schema-errors[]
    for error in client.proto_schema_errors().await? {
        eprintln!("schema not usable: {error}");
    }
    // end::schema-errors[]
    assert!(client.proto_schema_errors().await?.is_empty());

    // tag::typed[]
    let books = client.cache("books").typed(
        ProtoStreamMarshaller::<String>::new(),
        ProtoStreamMarshaller::<Book>::new(),
    );
    let book = Book {
        title: Some("Dune".into()),
        year: Some(1965),
    };
    books
        .put(
            &"isbn-0441013597".to_string(),
            &book,
            Expiration::Default,
            Expiration::Default,
        )
        .await?;
    let found = books.get(&"isbn-0441013597".to_string()).await?;
    // end::typed[]
    assert_eq!(found, Some(book.clone()));

    // tag::query[]
    let result = books
        .query("FROM library.Book WHERE year < :year")
        .param("year", QueryValue::Int32(2000))
        .execute()
        .await?;
    for row in result.rows {
        if let TypedQueryRow::Entity(book) = row {
            println!("{:?} ({:?})", book.title, book.year);
        }
    }
    // end::query[]

    let titles = client
        .cache("books")
        .query("SELECT title FROM library.Book")
        .execute()
        .await?;
    assert_eq!(
        titles.rows,
        vec![QueryRow::Columns(vec![QueryValue::String("Dune".into())])]
    );

    let shelves = client.cache("books").typed(
        ProtoStreamMarshaller::<i32>::new(),
        ProtoStreamMarshaller::<Shelf>::new(),
    );
    let shelf = Shelf {
        label: Some("science fiction".into()),
    };
    shelves
        .put(&7, &shelf, Expiration::Default, Expiration::Default)
        .await?;
    assert_eq!(shelves.get(&7).await?, Some(shelf));

    // tag::strict[]
    let as_shelf = client.cache("books").typed(
        ProtoStreamMarshaller::<String>::new(),
        ProtoStreamMarshaller::<Shelf>::new(),
    );
    match as_shelf.get(&"isbn-0441013597".to_string()).await {
        Err(Error::Marshalling { source, .. }) => println!("not a shelf: {source}"),
        other => println!("{other:?}"),
    }
    // end::strict[]

    // tag::bytes[]
    let cache = client.cache("books");
    let key = wrap_scalar(&QueryValue::String("isbn-0441013597".into()));
    if let Some(value) = cache.get(&key).await? {
        if let Wrapped::Message {
            message_type,
            bytes,
        } = unwrap(&value)?
        {
            println!("{message_type}: {} bytes", bytes.len());
        }
    }
    // end::bytes[]

    // tag::continuous-query[]
    let mut events = books
        .continuous_query("FROM library.Book WHERE year < :year")
        .param("year", QueryValue::Int32(2000))
        .include_current_state(true)
        .listen()
        .await?;
    // end::continuous-query[]

    let foundation = Book {
        title: Some("Foundation".into()),
        year: Some(1951),
    };
    books
        .put(
            &"isbn-0553293354".to_string(),
            &foundation,
            Expiration::Default,
            Expiration::Default,
        )
        .await?;
    books.remove(&"isbn-0553293354".to_string()).await?;

    // tag::continuous-query-events[]
    // The entry that already matched, then the put and the remove above.
    for _ in 0..3 {
        let Some(event) = events.next().await.transpose()? else {
            break;
        };
        match (event.kind, event.row) {
            (ContinuousQueryEventKind::Joining, Some(TypedQueryRow::Entity(book))) => {
                println!("{} joined: {:?}", event.key, book.title)
            }
            (ContinuousQueryEventKind::Updated, Some(TypedQueryRow::Entity(book))) => {
                println!("{} changed: {:?}", event.key, book.title)
            }
            (ContinuousQueryEventKind::Leaving, _) => println!("{} left", event.key),
            _ => {}
        }
    }
    events.close().await?;
    // end::continuous-query-events[]

    client.administration().remove_cache("books").await?;
    Ok(())
}
