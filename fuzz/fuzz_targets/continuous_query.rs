#![no_main]

//! A continuous query event's payload comes from the server
//! (`docs/adr/0045-continuous-query.md`): any input must decode or give
//! an error, never panic.

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = hotrod_protocol::fuzz_internal::decode_continuous_query_result(data);
});
