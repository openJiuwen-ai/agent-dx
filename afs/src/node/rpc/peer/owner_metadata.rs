//! A cached value is a candidate, never authority. Each confirmation covers
//! only calls registered before dispatch and only one exact grant/version.
use std::{
    ffi::{OsStr, OsString},
    sync::{Arc, Condvar, Mutex, OnceLock},
};

use crate::node::rpc::OwnerRpcMetrics;
use afs_error::Result;
use hashlink::LruCache;

use super::{
    FileIdentity, FileKind, OwnerEntry, OwnerFileAttr, RootGrant, owner_entry, protocol_error,
};

const MAX_DIRECTORIES: usize = 1024;

struct Snapshot {
    grant: RootGrant,
    version: u64,
    directories: LruCache<OsString, Directory>,
}

struct Directory {
    parent: Option<FileIdentity>,
    entry: OwnerEntry,
}

#[derive(Clone, Copy)]
pub(super) enum Query<'a> {
    Lookup(Option<&'a FileIdentity>),
    GetAttr(Option<&'a FileIdentity>),
}

impl Query<'_> {
    fn matches(self, path: &OsStr, dir: &Directory) -> bool {
        match self {
            Self::Lookup(parent) => {
                (path.is_empty() || parent.is_some()) && parent == dir.parent.as_ref()
            }
            Self::GetAttr(expected) => expected == Some(&dir.entry.identity),
        }
    }
}

// Match the default FUSE receiver concurrency. One confirmation in flight
// serializes the independent path walks of a four-worker git grep.
const MAX_CONFIRMATIONS: usize = 4;

#[derive(Default)]
pub(super) struct DirectoryCache {
    // Disabled and older Homes never return a version. Until the first
    // versioned directory reply, skip both allocation and locking.
    queue: OnceLock<Mutex<Queue>>,
    available: Condvar,
}

#[derive(Default)]
struct Queue {
    snapshot: Option<Snapshot>,
    active: usize,
    next: Arc<OnceLock<bool>>,
}

struct Leader<'a> {
    checks: &'a DirectoryCache,
    batch: Option<Arc<OnceLock<bool>>>,
}

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        // An error or unwind must release both the cohort and the RPC slot.
        if let Some(batch) = &self.batch {
            let _ = batch.set(false);
        }
        let mut queue = self
            .checks
            .queue()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let saturated = queue.active == MAX_CONFIRMATIONS;
        queue.active -= 1;
        drop(queue);
        if saturated {
            self.checks.available.notify_all();
        }
    }
}

enum Check<'a> {
    Send(Leader<'a>),
    Completed(bool),
}

impl DirectoryCache {
    fn queue(&self) -> &Mutex<Queue> {
        self.queue.get_or_init(Mutex::default)
    }

    #[cfg(test)]
    fn register(&self) -> Arc<OnceLock<bool>> {
        self.queue()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .next
            .clone()
    }

    fn join(&self, batch: Arc<OnceLock<bool>>) -> Check<'_> {
        let queue = self
            .queue()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut queue = self
            .available
            .wait_while(queue, |q| {
                q.active == MAX_CONFIRMATIONS && Arc::ptr_eq(&q.next, &batch)
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !Arc::ptr_eq(&queue.next, &batch) {
            drop(queue);
            return Check::Completed(*batch.wait());
        }
        queue.active += 1;
        // With just the queue and this caller holding tickets, nobody can
        // observe the result. Leave the empty slot for the next request.
        // All registrations and snapshot changes take this same lock.
        let shared = Arc::strong_count(&batch) > 2;
        Check::Send(Leader {
            checks: self,
            batch: shared.then(|| std::mem::take(&mut queue.next)),
        })
    }

    pub(super) fn read_prepared<F>(
        &self,
        grant: &RootGrant,
        path: &OsStr,
        query: Query<'_>,
        metrics: Option<&OwnerRpcMetrics>,
        prepare: impl FnOnce() -> F,
    ) -> Result<OwnerEntry>
    where
        F: FnOnce(u64) -> Result<(Option<OwnerFileAttr>, u64, String)>,
    {
        let count = |event: &'static str| {
            if let Some(m) = metrics {
                m.directory_events.with_label_values(&[event]).inc();
            }
        };
        let cached = if let Some(queue) = self.queue.get() {
            let mut queue = queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Queue { snapshot, next, .. } = &mut *queue;
            snapshot
                .as_mut()
                .filter(|s| &s.grant == grant)
                .and_then(|s| {
                    let dir = s.directories.get(path)?;
                    query
                        .matches(path, dir)
                        .then(|| (next.clone(), s.version, dir.entry.clone()))
                })
        } else {
            None
        };
        // Include requests arriving while the wire request is being built.
        // No deliberate delay and no cache lock held over the RPC.
        let send = prepare();
        let validation = if let Some((batch, version, entry)) = cached {
            match self.join(batch) {
                Check::Completed(true) => {
                    count("coalesced");
                    return Ok(entry);
                }
                Check::Completed(false) => None,
                Check::Send(leader) => Some((leader, version, entry)),
            }
        } else {
            None
        };
        let known = validation.as_ref().map_or(0, |(_, version, _)| *version);
        let start = (known != 0).then(std::time::Instant::now);
        let result = send(known);
        if let (Some(start), Some(m)) = (start, metrics) {
            m.directory_confirmation
                .observe(start.elapsed().as_secs_f64());
        }
        let (attr, version, session) = result?;
        if version != 0 && session != grant.home_session_id {
            return Err(protocol_error("directory reply from another Home session"));
        }
        if let Some((leader, expected, entry)) = validation
            && attr.is_none()
            && version == expected
        {
            if let Some(batch) = &leader.batch {
                let _ = batch.set(true);
            }
            count("confirmed");
            return Ok(entry);
        }
        let entry = owner_entry(grant, attr)?;
        if entry.attributes.kind == FileKind::Directory {
            if known != 0 {
                count("stale");
            } else if version != 0 {
                count("miss");
            }
        }
        if version != 0 && entry.attributes.kind == FileKind::Directory {
            let mut queue = self
                .queue()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Queue {
                snapshot: cache,
                next,
                ..
            } = &mut *queue;
            if let Some(s) = cache.as_ref()
                && &s.grant == grant
                && s.version > version
            {
                return Ok(entry);
            }
            if cache
                .as_ref()
                .is_none_or(|s| &s.grant != grant || s.version != version)
            {
                // Retire only unsent candidates. An already dispatched
                // confirmation owns a different, immutable batch.
                if cache.is_some() {
                    let _ = std::mem::take(next).set(false);
                    self.available.notify_all();
                }
                *cache = Some(Snapshot {
                    grant: grant.clone(),
                    version,
                    directories: LruCache::new(MAX_DIRECTORIES),
                });
            }
            if let Some(s) = cache.as_mut() {
                let parent = match query {
                    Query::Lookup(parent) => parent.cloned(),
                    Query::GetAttr(_) => s
                        .directories
                        .get(path)
                        .filter(|d| d.entry.identity == entry.identity)
                        .and_then(|d| d.parent.clone()),
                };
                let full = s.directories.len() == MAX_DIRECTORIES;
                let old = s.directories.insert(
                    path.to_owned(),
                    Directory {
                        parent,
                        entry: entry.clone(),
                    },
                );
                if full && old.is_none() {
                    count("evicted");
                }
            }
        }
        Ok(entry)
    }

    #[cfg(test)]
    fn read(
        &self,
        grant: &RootGrant,
        path: &OsStr,
        query: Query<'_>,
        send: impl FnOnce(u64) -> Result<(Option<OwnerFileAttr>, u64, String)>,
    ) -> Result<OwnerEntry> {
        self.read_prepared(grant, path, query, None, || send)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::rpc::peer::{OwnerFileKind, file_identity, tests::test_grant};

    #[test]
    fn directory_version_solo_confirmation_reuses_only_the_empty_batch() {
        let cache = DirectoryCache::default();
        let ticket = cache.register();
        let empty = Arc::downgrade(&ticket);
        let Check::Send(first) = cache.join(ticket) else {
            panic!("missing solo confirmation")
        };
        let late = cache.register();
        assert!(empty.ptr_eq(&Arc::downgrade(&late)));
        drop(first);
        assert!(matches!(cache.join(late), Check::Send(_)));
    }

    #[test]
    fn directory_version_four_independent_queries_can_reach_home_before_any_reply() {
        use std::{sync::mpsc, time::Duration};

        let checks = DirectoryCache::default();
        std::thread::scope(|scope| {
            let (sent, started) = mpsc::channel();
            let mut releases = Vec::new();
            for _ in 0..4 {
                let (release, finish) = mpsc::channel();
                releases.push(release);
                let sent = sent.clone();
                let checks = &checks;
                scope.spawn(move || {
                    let Check::Send(_leader) = checks.join(checks.register()) else {
                        panic!("unexpected earlier confirmation")
                    };
                    sent.send(()).unwrap();
                    let _ = finish.recv();
                });
                // Register the next request only after the preceding batch is frozen.
                started.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            for release in releases {
                release.send(()).unwrap();
            }
        });
    }

    #[test]
    fn directory_version_freezes_waiters_before_home_observation() {
        let checks = DirectoryCache::default();
        let first = checks.register();
        let same_batch = checks.register();
        let Check::Send(first) = checks.join(first) else {
            panic!("missing first request")
        };
        let late = checks.register();
        let another_late = checks.register();
        first.batch.as_ref().unwrap().set(true).unwrap();
        assert!(matches!(checks.join(same_batch), Check::Completed(true)));
        let Check::Send(second) = checks.join(late) else {
            panic!("late read reused stale permission")
        };
        // If the next validation fails, no waiter may consume the previous success.
        drop(second);
        assert!(matches!(checks.join(another_late), Check::Completed(false)));
    }

    #[test]
    fn directory_version_is_bound_to_grant_parent_and_observation() {
        let cache = DirectoryCache::default();
        let grant = test_grant();
        let path = OsStr::new("src");
        let parent = FileIdentity(vec![1]);
        let id = FileIdentity(vec![2]);
        let lookup = Query::Lookup(Some(&parent));
        let full = |version, mode| {
            Ok((
                Some(OwnerFileAttr {
                    identity: Some(file_identity(&id)),
                    kind: OwnerFileKind::Directory as i32,
                    mode,
                    ..Default::default()
                }),
                version,
                grant.home_session_id.clone(),
            ))
        };
        let first = cache
            .read(&grant, path, lookup, |v| {
                assert_eq!(v, 0);
                full(5, 0o755)
            })
            .unwrap();
        let attr = cache
            .read(&grant, path, Query::GetAttr(Some(&id)), |v| {
                assert_eq!(v, 5);
                Ok((None, v, grant.home_session_id.clone()))
            })
            .unwrap();
        assert_eq!(attr, first);
        for wrong in [
            Query::Lookup(Some(&id)),
            Query::GetAttr(Some(&parent)),
            Query::Lookup(None),
        ] {
            assert!(
                cache
                    .read(&grant, path, wrong, |v| {
                        assert_eq!(v, 0);
                        Err(protocol_error("stale identity"))
                    })
                    .is_err()
            );
        }
        let mut refreshed = grant.clone();
        refreshed.access_generation += 1;
        assert!(
            cache
                .read(&refreshed, path, lookup, |v| {
                    assert_eq!(v, 0);
                    Err(protocol_error("new grant"))
                })
                .is_err()
        );
        assert!(
            cache
                .read(&grant, path, lookup, |_| Err(protocol_error("offline")))
                .is_err()
        );
        assert!(
            cache
                .read(&grant, path, lookup, |v| Ok((
                    None,
                    v,
                    "another Home".into()
                )))
                .is_err()
        );
        cache
            .read(&grant, path, lookup, |v| {
                assert_eq!(v, 5);
                full(7, 0o700)
            })
            .unwrap();
        // A queued confirmation for the old generation must never be
        // associated with a request from the replacement snapshot.
        let unsent = cache.register();
        cache
            .read(&grant, path, lookup, |v| {
                assert_eq!(v, 7);
                full(8, 0o700)
            })
            .unwrap();
        assert!(matches!(cache.join(unsent), Check::Completed(false)));
        // An older response arrives after version 8 has already been published.
        cache
            .read(&grant, path, lookup, |_| full(6, 0o755))
            .unwrap();
        let current = cache
            .read(&grant, path, lookup, |v| {
                assert_eq!(v, 8);
                Ok((None, v, grant.home_session_id.clone()))
            })
            .unwrap();
        assert_eq!(current.attributes.mode, 0o700);
    }

    #[test]
    fn directory_version_capacity_evicts_cold_entries_incrementally() {
        let cache = DirectoryCache::default();
        let grant = test_grant();
        let parent = FileIdentity(vec![1]);
        let lookup = Query::Lookup(Some(&parent));
        let request = |name: &str| {
            let mut sent = 0;
            cache
                .read(&grant, OsStr::new(name), lookup, |version| {
                    sent = version;
                    Ok((
                        (version == 0).then(|| OwnerFileAttr {
                            identity: Some(file_identity(&FileIdentity(vec![2]))),
                            kind: OwnerFileKind::Directory as i32,
                            ..Default::default()
                        }),
                        5,
                        grant.home_session_id.clone(),
                    ))
                })
                .unwrap();
            sent
        };
        for i in 0..MAX_DIRECTORIES {
            assert_eq!(request(&i.to_string()), 0);
        }
        assert_eq!(request("0"), 5);
        assert_eq!(request("overflow"), 0);
        assert_eq!(request("0"), 5, "recently used ancestor was evicted");
        assert_eq!(request("1"), 0, "oldest cold entry was retained");
        assert_eq!(request("overflow"), 5);
    }

    #[test]
    fn directory_version_coalesces_only_before_dispatch_and_counts_results() {
        let registry = afs_metrics::Registry::new();
        let metrics = OwnerRpcMetrics::register(&registry).unwrap();
        let cache = DirectoryCache::default();
        let grant = test_grant();
        let path = OsStr::new("");
        let lookup = Query::Lookup(None);
        let full = |v| {
            assert_eq!(v, 0);
            Ok((
                Some(OwnerFileAttr {
                    identity: Some(file_identity(&FileIdentity(vec![1]))),
                    kind: OwnerFileKind::Directory as i32,
                    ..Default::default()
                }),
                5,
                grant.home_session_id.clone(),
            ))
        };
        let read = |v| {
            assert_eq!(v, 5);
            Ok((None, 5, grant.home_session_id.clone()))
        };
        let entry = cache
            .read_prepared(&grant, path, lookup, Some(&metrics), || full)
            .unwrap();
        let result = cache
            .read_prepared(&grant, path, lookup, Some(&metrics), || {
                // A second request wins dispatch while the first prepares its
                // request. Both started before that confirmation was submitted.
                let other = cache
                    .read_prepared(&grant, path, lookup, Some(&metrics), || read)
                    .unwrap();
                assert_eq!(entry, other);
                |_| panic!("redundant second RPC")
            })
            .unwrap();
        assert_eq!(entry, result);
        let late = cache
            .read_prepared(&grant, path, lookup, Some(&metrics), || read)
            .unwrap();
        assert_eq!(entry, late);
        for (event, count) in [("miss", 1), ("confirmed", 2), ("coalesced", 1)] {
            assert_eq!(
                metrics.directory_events.with_label_values(&[event]).get(),
                count
            );
        }
        assert_eq!(metrics.directory_confirmation.get_sample_count(), 2);
    }

    #[test]
    fn directory_version_old_home_never_authorizes_an_empty_reply() {
        let cache = DirectoryCache::default();
        let grant = test_grant();
        for _ in 0..2 {
            cache
                .read(&grant, OsStr::new(""), Query::Lookup(None), |v| {
                    assert_eq!(v, 0);
                    Ok((
                        Some(OwnerFileAttr {
                            identity: Some(file_identity(&FileIdentity(vec![1]))),
                            kind: OwnerFileKind::Directory as i32,
                            ..Default::default()
                        }),
                        0,
                        grant.home_session_id.clone(),
                    ))
                })
                .unwrap();
        }
        assert!(cache.queue.get().is_none());
        assert!(
            cache
                .read(&grant, OsStr::new(""), Query::Lookup(None), |_| Ok((
                    None,
                    0,
                    grant.home_session_id.clone()
                )))
                .is_err()
        );
    }
}
