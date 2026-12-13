#![no_main]

//! `unwrap` reads keys and values another client wrote
//! (`docs/adr/0043-protostream-interop.md`): any input must give a value
//! or an error, never a panic, and a value must survive being written
//! back and read again.

use hotrod_protocol::protostream::{unwrap, wrap_message, wrap_message_with_id, wrap_scalar, MessageType, Wrapped};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(wrapped) = unwrap(data) else { return };
    let rewritten = match &wrapped {
        Wrapped::Scalar(value) => wrap_scalar(value),
        Wrapped::Message { message_type: MessageType::Name(name), bytes } => wrap_message(name, bytes),
        Wrapped::Message { message_type: MessageType::Id(id), bytes } => wrap_message_with_id(*id, bytes),
        _ => return,
    };
    let again = unwrap(&rewritten).expect("a value this crate wrote must unwrap");
    match (&wrapped, &again) {
        // NaN != NaN: compare a double or float by its bits.
        (
            Wrapped::Scalar(hotrod_protocol::QueryValue::Double(a)),
            Wrapped::Scalar(hotrod_protocol::QueryValue::Double(b)),
        ) => assert_eq!(a.to_bits(), b.to_bits()),
        (
            Wrapped::Scalar(hotrod_protocol::QueryValue::Float(a)),
            Wrapped::Scalar(hotrod_protocol::QueryValue::Float(b)),
        ) => assert_eq!(a.to_bits(), b.to_bits()),
        _ => assert_eq!(wrapped, again),
    }
});
