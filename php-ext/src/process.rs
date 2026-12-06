//! The Tokio runtime and the persistent clients one PHP process keeps
//! between requests (ADR 0031, decisions 1 and 2).
//!
//! The runtime is created lazily on the first Infinispan call, never in
//! `MINIT`: PHP-FPM loads extensions in its master process and forks the
//! workers afterwards, and threads do not survive a fork. Even a
//! current-thread runtime owns threads, since name resolution runs on its
//! blocking pool. So when a call sees a different process ID than the
//! runtime was built in (a CLI script that used `pcntl_fork`), the
//! inherited runtime and clients are leaked, never dropped: dropping them
//! would wait on threads that do not exist in the child.

use std::sync::{Mutex, MutexGuard};

use ext_php_rs::exception::PhpResult;
use hotrod_protocol::{HotRodClient, NearCacheOptions, NearCachedCache};

use crate::errors::{to_php, ConnectionException};
use crate::settings::Settings;

/// How many distinct persistent clients a process keeps. A worker that
/// sees more distinct settings than this drops the least recently used.
pub(crate) const MAX_CLIENTS: usize = 8;

/// How many near caches a process keeps, each with its own listener
/// connection and local store (ADR 0033).
pub(crate) const MAX_NEAR_CACHES: usize = 16;

struct Process {
    pid: u32,
    runtime: tokio::runtime::Runtime,
    clients: Lru<Settings, HotRodClient>,
    /// By options, cache name and size, so a worker reuses one across
    /// requests.
    near_caches: Lru<(Settings, String, usize), NearCachedCache>,
    connects: u64,
}

static PROCESS: Mutex<Option<Process>> = Mutex::new(None);

/// Runs `op` with the persistent client for `settings`, on this process's
/// runtime, building either first if needed.
pub(crate) fn run<T>(
    settings: &Settings,
    op: impl AsyncFnOnce(HotRodClient) -> hotrod_protocol::Result<T>,
) -> PhpResult<T> {
    let mut guard = PROCESS.lock().unwrap_or_else(|p| p.into_inner());
    let (process, client) = prepare(&mut guard, settings)?;
    process.runtime.block_on(op(client)).map_err(to_php)
}

/// Runs `op` with this process's near cache for `name`, building it the
/// first time. Before `op` runs, the runtime gets a turn to process the
/// invalidations already waiting on the near cache's listener
/// connection, so a read from memory cannot return a value the server
/// changed while this process was idle (ADR 0033, decision 2).
pub(crate) fn run_near<T>(
    settings: &Settings,
    name: &str,
    max_entries: usize,
    op: impl AsyncFnOnce(NearCachedCache) -> hotrod_protocol::Result<T>,
) -> PhpResult<T> {
    let mut guard = PROCESS.lock().unwrap_or_else(|p| p.into_inner());
    let (process, client) = prepare(&mut guard, settings)?;
    let key = (settings.clone(), name.to_owned(), max_entries);
    // A near cache whose invalidation listener stopped (the server
    // restarted, a firewall dropped the idle connection) still answers
    // correctly, but only from the server. Build a new one in its place;
    // if that fails too, keep reading through the old one.
    let near = match process.near_caches.get(&key).cloned() {
        Some(near) if near.is_alive() => near,
        stale => {
            let built = process.runtime.block_on(
                client
                    .cache(name)
                    .near_cache(NearCacheOptions { max_entries }),
            );
            match (built, stale) {
                (Ok(near), _) => {
                    process.near_caches.insert(key, near.clone());
                    near
                }
                (Err(_), Some(stale)) => stale,
                (Err(err), None) => return Err(to_php(err)),
            }
        }
    };
    process
        .runtime
        .block_on(async move {
            drain().await;
            op(near).await
        })
        .map_err(to_php)
}

/// Lets every task with input already waiting run before the caller
/// continues. A task yielding goes to the back of the queue, behind the
/// tasks the I/O driver wakes when it is polled, which happens before
/// the yielded task resumes; a few rounds also cover an invalidation
/// task that reads several events in a row.
async fn drain() {
    for _ in 0..DRAIN_ROUNDS {
        tokio::task::yield_now().await;
    }
}

const DRAIN_ROUNDS: usize = 4;

/// This process's runtime and the persistent client for `settings`,
/// building either first if needed.
fn prepare<'a>(
    guard: &'a mut MutexGuard<'_, Option<Process>>,
    settings: &Settings,
) -> PhpResult<(&'a mut Process, HotRodClient)> {
    let pid = std::process::id();
    if guard.as_ref().is_some_and(|process| process.pid != pid) {
        std::mem::forget(guard.take());
    }
    let process: &'a mut Process = match &mut **guard {
        Some(process) => process,
        slot @ None => {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|err| {
                    ext_php_rs::exception::PhpException::from_class::<ConnectionException>(format!(
                        "cannot start the Infinispan runtime: {err}"
                    ))
                })?;
            slot.insert(Process {
                pid,
                runtime,
                clients: Lru::new(MAX_CLIENTS),
                near_caches: Lru::new(MAX_NEAR_CACHES),
                connects: 0,
            })
        }
    };

    let client = match process.clients.get(settings) {
        Some(client) => client.clone(),
        None => {
            let client = process
                .runtime
                .block_on(settings.connect())
                .map_err(to_php)?;
            process.connects += 1;
            process.clients.insert(settings.clone(), client.clone());
            client
        }
    };
    Ok((process, client))
}

/// The current process ID, recorded by objects that keep a connection
/// open between calls (iterators, streams, transactions).
pub(crate) fn pid() -> u32 {
    std::process::id()
}

/// Drops `value`, an object's connection or cursor, unless this is not
/// the process that opened it. After a fork, dropping it in the child
/// would remove the socket from the epoll instance the child shares with
/// the parent, and the parent would never be woken for it again; the
/// child leaks it instead, as it leaks the inherited runtime.
pub(crate) fn release<T>(opened_in: u32, value: T) {
    if opened_in != std::process::id() {
        std::mem::forget(value);
    }
}

/// Runs `fut` on this process's runtime, for an object that keeps a
/// connection opened by an earlier call. `opened_in` is the process that
/// call ran in: after a fork that connection belongs to the parent, so
/// the child gets a `ConnectionException` rather than a corrupted stream.
pub(crate) fn block_on<T>(
    opened_in: u32,
    fut: impl std::future::Future<Output = hotrod_protocol::Result<T>>,
) -> PhpResult<T> {
    let guard = PROCESS.lock().unwrap_or_else(|p| p.into_inner());
    let pid = std::process::id();
    match guard.as_ref().filter(|process| process.pid == pid) {
        Some(process) if opened_in == pid => process.runtime.block_on(fut).map_err(to_php),
        _ => Err(ext_php_rs::exception::PhpException::from_class::<
            ConnectionException,
        >(
            "this object was opened in another process; open it again after a fork".to_owned(),
        )),
    }
}

/// What this process holds, for `infinispan_process_info()`.
pub(crate) struct Info {
    pub(crate) pid: u32,
    pub(crate) runtime_pid: Option<u32>,
    pub(crate) clients: usize,
    pub(crate) connects: u64,
}

pub(crate) fn info() -> Info {
    let guard = PROCESS.lock().unwrap_or_else(|p| p.into_inner());
    let pid = std::process::id();
    match guard.as_ref().filter(|process| process.pid == pid) {
        Some(process) => Info {
            pid,
            runtime_pid: Some(process.pid),
            clients: process.clients.len(),
            connects: process.connects,
        },
        None => Info {
            pid,
            runtime_pid: None,
            clients: 0,
            connects: 0,
        },
    }
}

/// A small least-recently-used map. Linear scans are fine at
/// `MAX_CLIENTS` entries, and keep this free of another dependency.
struct Lru<K, V> {
    capacity: usize,
    /// Most recently used last.
    entries: Vec<(K, V)>,
}

impl<K: PartialEq, V> Lru<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Vec::new(),
        }
    }

    fn get(&mut self, key: &K) -> Option<&V> {
        let index = self.entries.iter().position(|(k, _)| k == key)?;
        let entry = self.entries.remove(index);
        self.entries.push(entry);
        self.entries.last().map(|(_, v)| v)
    }

    fn insert(&mut self, key: K, value: V) {
        self.entries.retain(|(k, _)| *k != key);
        if self.entries.len() >= self.capacity {
            self.entries.remove(0);
        }
        self.entries.push((key, value));
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::Lru;

    #[test]
    fn evicts_the_least_recently_used() {
        let mut lru = Lru::new(2);
        lru.insert("a", 1);
        lru.insert("b", 2);
        assert_eq!(lru.get(&"a"), Some(&1)); // "b" is now the oldest
        lru.insert("c", 3);
        assert_eq!(lru.get(&"b"), None);
        assert_eq!(lru.get(&"a"), Some(&1));
        assert_eq!(lru.get(&"c"), Some(&3));
        assert_eq!(lru.len(), 2);
    }

    #[test]
    fn reinserting_a_key_replaces_it() {
        let mut lru = Lru::new(2);
        lru.insert("a", 1);
        lru.insert("a", 2);
        assert_eq!(lru.len(), 1);
        assert_eq!(lru.get(&"a"), Some(&2));
    }
}
