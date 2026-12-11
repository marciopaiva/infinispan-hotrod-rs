//! The Hot Rod request flags a caller can set on a cache handle
//! (`docs/adr/0038-request-flags.md`).

use std::fmt;
use std::ops::{BitOr, BitOrAssign};

/// Request flags that change what the server does for an operation,
/// applied to every operation of a handle by `RemoteCache::with_flags`.
///
/// The Java client's `FORCE_RETURN_VALUE` is not here: it changes what
/// an operation returns, so it is the `get_and_put`, `get_and_replace`
/// and `get_and_remove` methods instead. `DEFAULT_LIFESPAN` and
/// `DEFAULT_MAXIDLE` are `Expiration::Default`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Flags(u32);

impl Flags {
    /// No flags, which is what a cache handle starts with.
    pub const NONE: Flags = Flags(0);

    /// Do not read the entry from a cache store when it is not in
    /// memory. A read can then miss an entry the store holds, and a
    /// write skips loading the previous value.
    pub const SKIP_CACHE_LOAD: Flags = Flags(0x0008);

    /// Do not update the cache's indexes for this write, so queries do
    /// not see it until the entry is indexed again.
    pub const SKIP_INDEXING: Flags = Flags(0x0010);

    /// Do not notify client listeners of this write. Near caches learn
    /// of changes through a listener too, so they keep serving the old
    /// value until it is evicted or changed again.
    pub const SKIP_LISTENER_NOTIFICATION: Flags = Flags(0x0020);

    /// Asks a write for the previous value; set only by the
    /// `get_and_*` methods.
    pub(crate) const FORCE_RETURN_VALUE: u32 = 0x0001;

    const NAMES: [(Flags, &'static str); 3] = [
        (Flags::SKIP_CACHE_LOAD, "SKIP_CACHE_LOAD"),
        (Flags::SKIP_INDEXING, "SKIP_INDEXING"),
        (
            Flags::SKIP_LISTENER_NOTIFICATION,
            "SKIP_LISTENER_NOTIFICATION",
        ),
    ];

    /// Whether every flag in `other` is set here.
    pub const fn contains(self, other: Flags) -> bool {
        self.0 & other.0 == other.0
    }

    /// Whether no flag is set.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// The bits as the request header carries them.
    pub(crate) const fn bits(self) -> u32 {
        self.0
    }
}

impl BitOr for Flags {
    type Output = Flags;

    fn bitor(self, other: Flags) -> Flags {
        Flags(self.0 | other.0)
    }
}

impl BitOrAssign for Flags {
    fn bitor_assign(&mut self, other: Flags) {
        self.0 |= other.0;
    }
}

/// Lists the flags by name, `Flags(SKIP_CACHE_LOAD | SKIP_INDEXING)`,
/// rather than as a number.
impl fmt::Debug for Flags {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = Flags::NAMES
            .iter()
            .filter(|(flag, _)| self.contains(*flag))
            .map(|(_, name)| *name)
            .collect();
        if names.is_empty() {
            write!(f, "Flags(NONE)")
        } else {
            write!(f, "Flags({})", names.join(" | "))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_have_the_java_client_bits() {
        assert_eq!(Flags::SKIP_CACHE_LOAD.bits(), 0x0008);
        assert_eq!(Flags::SKIP_INDEXING.bits(), 0x0010);
        assert_eq!(Flags::SKIP_LISTENER_NOTIFICATION.bits(), 0x0020);
        assert_eq!(Flags::FORCE_RETURN_VALUE, 0x0001);
    }

    #[test]
    fn flags_combine_and_print_by_name() {
        let mut flags = Flags::SKIP_CACHE_LOAD | Flags::SKIP_INDEXING;
        assert!(flags.contains(Flags::SKIP_INDEXING));
        assert!(!flags.contains(Flags::SKIP_LISTENER_NOTIFICATION));
        flags |= Flags::SKIP_LISTENER_NOTIFICATION;
        assert_eq!(flags.bits(), 0x0038);
        assert_eq!(
            format!("{flags:?}"),
            "Flags(SKIP_CACHE_LOAD | SKIP_INDEXING | SKIP_LISTENER_NOTIFICATION)"
        );
        assert_eq!(format!("{:?}", Flags::NONE), "Flags(NONE)");
        assert!(Flags::default().is_empty());
    }
}
