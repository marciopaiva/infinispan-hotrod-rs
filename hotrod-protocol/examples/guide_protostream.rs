//! Storing entries the way the other Infinispan clients store them, for
//! the Rust client guide (`documentation/`). Run it against the server
//! the guide starts: `cargo run --example guide_protostream`.

use hotrod_protocol::{
    CacheConfig, Expiration, HotRodClient, ProtoStreamMarshaller, QueryRow, QueryValue,
    TypedQueryRow,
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

#[tokio::main(flavor = "current_thread")]
async fn main() -> hotrod_protocol::Result<()> {
    let client = HotRodClient::builder()
        .server("127.0.0.1:11222")
        .scram("admin", "password")
        .connect()
        .await?;

    // tag::cache[]
    client
        .register_proto_schema(
            "library.proto",
            "package library;\nmessage Book {\n  optional string title = 1;\n  optional int32 year = 2;\n}\n",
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
    client.administration().remove_cache("books").await?;
    Ok(())
}
