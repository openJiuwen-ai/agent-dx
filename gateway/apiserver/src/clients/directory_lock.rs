//! The API directory's opt-in synchronous lock keeps guards inside short work.
use super::{directory_lock_timing, EnvironmentDirectory};
use std::{
    ops::{Deref, DerefMut},
    sync::{
        atomic::{AtomicU64, Ordering},
        RwLock as SyncRwLock, RwLockReadGuard as SyncReadGuard, RwLockWriteGuard as SyncWriteGuard,
    },
    time::Instant,
};
use tokio::sync::{
    RwLock as AsyncRwLock, RwLockReadGuard as AsyncReadGuard, RwLockWriteGuard as AsyncWriteGuard,
};
use tonic::Status;

pub(super) enum DirectoryLock {
    Async(AsyncRwLock<EnvironmentDirectory>),
    Sync(SyncRwLock<EnvironmentDirectory>),
}

impl Default for DirectoryLock {
    fn default() -> Self {
        Self::new(false)
    }
}

impl DirectoryLock {
    pub(super) fn new(synchronous: bool) -> Self {
        if synchronous {
            Self::Sync(SyncRwLock::default())
        } else {
            Self::Async(AsyncRwLock::default())
        }
    }

    pub(super) fn backend(&self) -> &'static str {
        match self {
            Self::Async(_) => "tokio_rwlock",
            Self::Sync(_) => "sync_rwlock",
        }
    }

    pub(super) async fn acquire_read(
        &self,
        sample: bool,
    ) -> Result<(DirectoryReadGuard<'_>, Option<LockTiming>), Status> {
        match self {
            Self::Async(lock) => {
                let (guard, timing) = directory_lock_timing::acquire(lock.read(), sample).await;
                Ok((
                    DirectoryReadGuard::Async(guard),
                    timing.map(LockTiming::Async),
                ))
            }
            Self::Sync(lock) => {
                let requested = sample.then(Instant::now);
                let guard = lock.read().map_err(|_| poisoned())?;
                let timing = requested.map(|requested| LockTiming::Sync {
                    requested,
                    acquired: Instant::now(),
                });
                Ok((DirectoryReadGuard::Sync(guard), timing))
            }
        }
    }

    pub(super) async fn acquire_write(
        &self,
        sample: bool,
    ) -> Result<(DirectoryWriteGuard<'_>, Option<LockTiming>), Status> {
        match self {
            Self::Async(lock) => {
                let (guard, timing) = directory_lock_timing::acquire(lock.write(), sample).await;
                Ok((
                    DirectoryWriteGuard::Async(guard),
                    timing.map(LockTiming::Async),
                ))
            }
            Self::Sync(lock) => {
                let requested = sample.then(Instant::now);
                let guard = lock.write().map_err(|_| poisoned())?;
                let timing = requested.map(|requested| LockTiming::Sync {
                    requested,
                    acquired: Instant::now(),
                });
                Ok((DirectoryWriteGuard::Sync(guard), timing))
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn read(&self) -> Result<DirectoryReadGuard<'_>, Status> {
        self.acquire_read(false).await.map(|(guard, _)| guard)
    }

    #[cfg(test)]
    pub(super) async fn write(&self) -> Result<DirectoryWriteGuard<'_>, Status> {
        self.acquire_write(false).await.map(|(guard, _)| guard)
    }

    #[cfg(test)]
    pub(super) fn try_write(&self) -> Result<DirectoryWriteGuard<'_>, Status> {
        match self {
            Self::Async(lock) => lock
                .try_write()
                .map(DirectoryWriteGuard::Async)
                .map_err(|_| Status::unavailable("directory lock busy")),
            Self::Sync(lock) => lock
                .try_write()
                .map(DirectoryWriteGuard::Sync)
                .map_err(|_| Status::unavailable("directory lock busy or poisoned")),
        }
    }
}

fn poisoned() -> Status {
    // A writer may have panicked midway through a mutation. Never recover an
    // untrusted cache with PoisonError::into_inner; this API process must restart.
    Status::unavailable("API environment directory synchronous lock poisoned; restart required")
}

pub(super) enum DirectoryReadGuard<'a> {
    Async(AsyncReadGuard<'a, EnvironmentDirectory>),
    Sync(SyncReadGuard<'a, EnvironmentDirectory>),
}
impl Deref for DirectoryReadGuard<'_> {
    type Target = EnvironmentDirectory;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Async(guard) => guard,
            Self::Sync(guard) => guard,
        }
    }
}

pub(super) enum DirectoryWriteGuard<'a> {
    Async(AsyncWriteGuard<'a, EnvironmentDirectory>),
    Sync(SyncWriteGuard<'a, EnvironmentDirectory>),
}
impl Deref for DirectoryWriteGuard<'_> {
    type Target = EnvironmentDirectory;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Async(guard) => guard,
            Self::Sync(guard) => guard,
        }
    }
}
impl DerefMut for DirectoryWriteGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Async(guard) => guard,
            Self::Sync(guard) => guard,
        }
    }
}

pub(super) enum LockTiming {
    Async(directory_lock_timing::Timing),
    Sync {
        requested: Instant,
        acquired: Instant,
    },
}
static SYNC_NEXT_ID: AtomicU64 = AtomicU64::new(1);
impl LockTiming {
    pub(super) fn report(
        self,
        path: &'static str,
        lock_mode: &'static str,
        critical_finished: Instant,
        release_started: Instant,
        release_finished: Instant,
    ) {
        match self {
            Self::Async(timing) => timing.report(
                path,
                lock_mode,
                critical_finished,
                release_started,
                release_finished,
            ),
            Self::Sync {
                requested,
                acquired,
            } => {
                let sync_acquire_us = acquired.duration_since(requested).as_secs_f64() * 1e6;
                adx_observability::info!(
                    target: "adx_environment_directory_lock",
                    event = "apiserver_environment_directory_sync_lock_sample",
                    acquisition_id = SYNC_NEXT_ID.fetch_add(1, Ordering::Relaxed),
                    path, lock_mode, lock_backend = "sync_rwlock",
                    acquisition_kind = "blocking_sync", pending_semantics = "not_applicable",
                    sync_acquire_us, lock_wait_us = sync_acquire_us,
                    lock_hold_us = critical_finished.duration_since(acquired).as_secs_f64() * 1e6,
                    release_us = release_finished.duration_since(release_started).as_secs_f64() * 1e6,
                    "API Server environment directory synchronous lock sample"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_protocol::control as pb;
    use std::sync::{atomic::AtomicBool, Arc};
    use tonic::Code;

    #[tokio::test]
    async fn default_and_opt_in_select_distinct_backends() {
        assert_eq!(DirectoryLock::default().backend(), "tokio_rwlock");
        assert_eq!(DirectoryLock::new(true).backend(), "sync_rwlock");
    }

    #[tokio::test]
    async fn both_backends_preserve_directory_subscription_and_reset_contract() {
        for synchronous in [false, true] {
            let lock = DirectoryLock::new(synchronous);
            let generation = {
                let (mut guard, _) = lock.acquire_write(false).await.unwrap();
                let generation = guard.begin_subscription(Arc::new(AtomicBool::new(true)));
                guard
                    .update(pb::EnvironmentDirectoryFrame {
                        epoch: 7,
                        revision: 1,
                        reset: true,
                        ..Default::default()
                    })
                    .unwrap();
                generation
            };
            {
                let (guard, _) = lock.acquire_read(false).await.unwrap();
                assert_eq!(guard.cursor(), Some((7, 1)));
                assert_eq!(guard.get("absent").unwrap_err().code(), Code::NotFound);
            }
            {
                let (mut guard, _) = lock.acquire_write(false).await.unwrap();
                guard.finish_subscription(generation);
            }
            let (guard, _) = lock.acquire_read(false).await.unwrap();
            assert_eq!(guard.get("absent").unwrap_err().code(), Code::Unavailable);
        }
    }

    #[tokio::test]
    async fn sampling_keeps_sync_acquisition_out_of_async_poll_observations() {
        for synchronous in [false, true] {
            let lock = DirectoryLock::new(synchronous);
            let (guard, timing) = lock.acquire_read(true).await.unwrap();
            assert_eq!(matches!(timing, Some(LockTiming::Sync { .. })), synchronous);
            drop(guard);
            let (guard, timing) = lock.acquire_write(false).await.unwrap();
            assert!(timing.is_none());
            drop(guard);
        }
    }

    #[tokio::test]
    async fn synchronous_poison_is_unavailable_without_recovering_partial_state() {
        let lock = Arc::new(DirectoryLock::new(true));
        let writer = lock.clone();
        let failed = std::thread::spawn(move || {
            let DirectoryLock::Sync(lock) = writer.as_ref() else {
                panic!("opt-in requires synchronous storage")
            };
            let _guard = lock.write().unwrap();
            panic!("test fixture poisons a partially mutated directory");
        })
        .join();
        assert!(failed.is_err());
        assert_eq!(
            lock.acquire_read(false).await.err().unwrap().code(),
            Code::Unavailable
        );
        assert_eq!(
            lock.acquire_write(false).await.err().unwrap().code(),
            Code::Unavailable
        );
    }
}
