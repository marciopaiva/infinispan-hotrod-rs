//! How a `hotrod_protocol::Error` becomes a PHP exception.
//!
//! The classification is plain Rust, separate from the PHP classes, so it
//! is unit tested without a PHP engine.

use ext_php_rs::class::RegisteredClass;
use ext_php_rs::exception::PhpException;
use ext_php_rs::prelude::*;
use ext_php_rs::zend::ce;
use hotrod_protocol::Error;

/// Which PHP exception class an error maps to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Connection,
    Timeout,
    Authentication,
    Server,
    CounterOutOfBounds,
    CounterNotFound,
    Other,
}

/// The Hot Rod status of a generic server error, and of a server-side
/// timeout. A refused login also arrives as a generic server error, told
/// apart only by the Java exception named in its message.
const SERVER_ERROR: u8 = 0x85;
const COMMAND_TIMED_OUT: u8 = 0x86;

pub(crate) fn classify(error: &Error) -> Kind {
    match error {
        Error::Timeout(_) => Kind::Timeout,
        Error::Io(_) | Error::TlsHandshake(_) | Error::PoisonedConnection => Kind::Connection,
        Error::UnsupportedSaslMechanism(_)
        | Error::ScramServerVerificationFailed
        | Error::DigestServerVerificationFailed => Kind::Authentication,
        Error::Server { status, .. } if *status == COMMAND_TIMED_OUT => Kind::Timeout,
        Error::Server { status, message }
            if *status == SERVER_ERROR && message.contains("java.lang.SecurityException") =>
        {
            Kind::Authentication
        }
        Error::Server { .. } => Kind::Server,
        Error::CounterOutOfBounds => Kind::CounterOutOfBounds,
        Error::CounterNotFound(_) => Kind::CounterNotFound,
        _ => Kind::Other,
    }
}

pub(crate) fn to_php(error: Error) -> PhpException {
    let message = error.to_string();
    match classify(&error) {
        Kind::Connection => of::<ConnectionException>(message),
        Kind::Timeout => of::<TimeoutException>(message),
        Kind::Authentication => of::<AuthenticationException>(message),
        Kind::Server => of::<ServerException>(message),
        Kind::CounterOutOfBounds => of::<CounterOutOfBoundsException>(message),
        Kind::CounterNotFound => of::<CounterNotFoundException>(message),
        Kind::Other => of::<InfinispanException>(message),
    }
}

fn of<T: RegisteredClass>(message: String) -> PhpException {
    PhpException::from_class::<T>(message)
}

/// A bad option or argument: PHP's own `ValueError`, as built-in
/// functions throw.
pub(crate) fn invalid(message: impl Into<String>) -> PhpException {
    PhpException::new(message.into(), 0, ce::value_error())
}

/// The base class: catching it catches every failure this extension
/// reports, except a `ValueError` for a bad argument.
///
/// The exception classes declare no constructor, so they keep
/// `\Exception::__construct` and application code can throw them too,
/// to simulate a failure in a test, for example (#192).
#[php_class]
#[php(name = "Infinispan\\Exception")]
#[php(extends(ce = ce::exception, stub = "\\Exception"))]
#[php(no_constructor)]
#[derive(Default)]
pub struct InfinispanException;

/// No server could be reached, or a connection broke.
#[php_class]
#[php(name = "Infinispan\\ConnectionException")]
#[php(extends(InfinispanException))]
#[php(no_constructor)]
#[derive(Default)]
pub struct ConnectionException;

/// The operation did not finish within the client's timeout, or the
/// server gave up on it.
#[php_class]
#[php(name = "Infinispan\\TimeoutException")]
#[php(extends(InfinispanException))]
#[php(no_constructor)]
#[derive(Default)]
pub struct TimeoutException;

/// The server refused the credentials or the mechanism.
#[php_class]
#[php(name = "Infinispan\\AuthenticationException")]
#[php(extends(InfinispanException))]
#[php(no_constructor)]
#[derive(Default)]
pub struct AuthenticationException;

/// The server reported an error of its own.
#[php_class]
#[php(name = "Infinispan\\ServerException")]
#[php(extends(InfinispanException))]
#[php(no_constructor)]
#[derive(Default)]
pub struct ServerException;

/// A bounded strong counter refused an update that would cross a bound.
#[php_class]
#[php(name = "Infinispan\\CounterOutOfBoundsException")]
#[php(extends(InfinispanException))]
#[php(no_constructor)]
#[derive(Default)]
pub struct CounterOutOfBoundsException;

/// An operation named a counter that is not defined.
#[php_class]
#[php(name = "Infinispan\\CounterNotFoundException")]
#[php(extends(InfinispanException))]
#[php(no_constructor)]
#[derive(Default)]
pub struct CounterNotFoundException;

#[cfg(test)]
mod tests {
    use std::io;
    use std::time::Duration;

    use super::*;

    fn server(status: u8, message: &str) -> Error {
        Error::Server {
            status,
            message: message.to_owned(),
        }
    }

    #[test]
    fn refused_credentials_are_an_authentication_failure() {
        let refused = server(
            0x85,
            "java.lang.SecurityException: ISPN006024: Invalid credentials",
        );
        assert_eq!(classify(&refused), Kind::Authentication);
        assert_eq!(
            classify(&Error::ScramServerVerificationFailed),
            Kind::Authentication
        );
    }

    #[test]
    fn other_server_errors_stay_server_errors() {
        assert_eq!(
            classify(&server(0x85, "ISPN000436: no cache")),
            Kind::Server
        );
        assert_eq!(classify(&server(0x84, "parse error")), Kind::Server);
    }

    #[test]
    fn timeouts_on_either_side_are_timeouts() {
        assert_eq!(
            classify(&Error::Timeout(Duration::from_secs(1))),
            Kind::Timeout
        );
        assert_eq!(classify(&server(0x86, "timed out")), Kind::Timeout);
    }

    #[test]
    fn counter_failures_have_their_own_kinds() {
        assert_eq!(
            classify(&Error::CounterOutOfBounds),
            Kind::CounterOutOfBounds
        );
        assert_eq!(
            classify(&Error::CounterNotFound("hits".to_owned())),
            Kind::CounterNotFound
        );
    }

    #[test]
    fn transport_failures_are_connection_failures() {
        let refused = Error::Io(io::Error::from(io::ErrorKind::ConnectionRefused));
        assert_eq!(classify(&refused), Kind::Connection);
        assert_eq!(
            classify(&Error::TlsHandshake("bad cert".to_owned())),
            Kind::Connection
        );
    }
}
