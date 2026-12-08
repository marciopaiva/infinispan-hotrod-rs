//! `Cache::getStream()` and `Cache::putStream()`: a large value moved in
//! chunks, so neither PHP nor the server holds it whole (ADR 0032).

use ext_php_rs::convert::IntoZval;
use ext_php_rs::exception::PhpResult;
use ext_php_rs::types::{Iterable, ZendCallable};
use hotrod_protocol::{Expiration, RemoteCache};

use crate::errors::invalid;
use crate::process;

/// The size of the pieces `putStream` sends.
const CHUNK: usize = 64 * 1024;

/// Hands each chunk of the value under `key` to `on_chunk`, in order.
/// Returns whether the key exists. When `on_chunk` throws, reading stops
/// and the exception propagates.
pub(crate) fn get(
    cache: RemoteCache,
    key: Vec<u8>,
    on_chunk: ZendCallable,
    batch: u32,
) -> PhpResult<bool> {
    let opened_in = process::Owner::here();
    let Some(mut stream) =
        process::block_on(
            opened_in,
            async move { cache.get_stream(&key, batch).await },
        )?
    else {
        return Ok(false);
    };
    while let Some(chunk) = process::block_on(opened_in, stream.next_chunk())? {
        let chunk = ext_php_rs::binary::Binary::from(chunk)
            .into_zval(false)
            .map_err(|err| invalid(format!("cannot pass the chunk: {err}")))?;
        if on_chunk.try_call(vec![&chunk]).is_err() {
            // Dropping the stream unfinished closes its connection.
            return Ok(true);
        }
    }
    Ok(true)
}

/// Stores the strings `chunks` yields, joined, as the value under `key`.
/// Nothing is stored unless every chunk arrives: when the iterable
/// throws, the write is abandoned and the exception propagates.
pub(crate) fn put(
    cache: RemoteCache,
    key: Vec<u8>,
    mut chunks: Iterable,
    lifespan: Expiration,
) -> PhpResult<()> {
    let opened_in = process::Owner::here();
    let mut stream = process::block_on(opened_in, async move {
        cache
            .put_stream(&key, lifespan, Expiration::Default, CHUNK)
            .await
    })?;
    let items = chunks
        .iter()
        .ok_or_else(|| invalid("the chunks cannot be iterated from the start"))?;
    for (_, chunk) in items {
        let Some(bytes) = chunk.zend_str().map(|text| text.as_bytes().to_vec()) else {
            let _ = process::block_on(opened_in, stream.abandon());
            return Err(invalid("every chunk must be a string"));
        };
        process::block_on(opened_in, stream.write_chunk(&bytes))?;
    }
    if ext_php_rs::zend::ExecutorGlobals::has_exception() {
        return process::block_on(opened_in, stream.abandon());
    }
    process::block_on(opened_in, stream.finish()).map(|_| ())
}
