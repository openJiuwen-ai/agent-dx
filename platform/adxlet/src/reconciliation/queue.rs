//! One running check and one latest replacement per object; FIFO admission is bounded.
use crate::{controller::AuthorityResult, reconciliation::Counters};
use adx_core::{Error, Result};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::{atomic::Ordering, Arc},
};
use tokio::sync::{oneshot, Notify};
type Key = (String, Option<String>);
type Work = Pin<Box<dyn Future<Output = Result<AuthorityResult>> + Send>>;
#[derive(Default)]
struct Slot {
    receiver: Option<oneshot::Receiver<Result<AuthorityResult>>>,
    latest: Option<Work>,
}
#[derive(Default)]
pub(crate) struct AuthorityTasks {
    entries: BTreeMap<Key, Slot>,
    ready: VecDeque<Key>,
    running: BTreeSet<Key>,
}
pub(crate) const MAX_ACTIVE: usize = 64;
pub(crate) const MAX_QUEUED: usize = 1024;
impl AuthorityTasks {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn keys(&self) -> impl Iterator<Item = &Key> {
        self.entries.keys()
    }
    pub fn enqueue(
        &mut self,
        key: Key,
        work: Work,
        progress: &Arc<Notify>,
        counters: &Counters,
    ) -> bool {
        let new = !self.entries.contains_key(&key);
        if new && self.entries.len() >= MAX_QUEUED {
            return false;
        }
        self.entries.entry(key.clone()).or_default().latest = Some(work);
        if new {
            self.ready.push_back(key);
        }
        self.pump(progress, counters);
        true
    }
    fn pump(&mut self, progress: &Arc<Notify>, counters: &Counters) {
        while self.running.len() < MAX_ACTIVE {
            let Some(key) = self.ready.pop_front() else {
                break;
            };
            let Some(slot) = self.entries.get_mut(&key) else {
                continue;
            };
            let Some(work) = slot.latest.take() else {
                continue;
            };
            let (send, receive) = oneshot::channel();
            slot.receiver = Some(receive);
            self.running.insert(key);
            counters.queued.fetch_add(1, Ordering::Relaxed);
            let progress = progress.clone();
            tokio::spawn(async move {
                let _ = send.send(work.await);
                progress.notify_one();
            });
        }
    }
    pub fn completed(
        &mut self,
        progress: &Arc<Notify>,
        counters: &Counters,
    ) -> Vec<(Key, Result<AuthorityResult>)> {
        let mut complete = vec![];
        for key in self.running.clone() {
            let Some(slot) = self.entries.get_mut(&key) else {
                continue;
            };
            let result = match slot.receiver.as_mut().map(oneshot::Receiver::try_recv) {
                Some(Err(oneshot::error::TryRecvError::Empty)) => continue,
                Some(Ok(result)) => result,
                _ => Err(Error::Unavailable(
                    "environment reconciliation task stopped".into(),
                )),
            };
            self.running.remove(&key);
            slot.receiver = None;
            // Completion belongs only to the work just executed. A newer
            // identity/version waiting in latest must still run, even on error.
            if slot.latest.is_some() {
                self.ready.push_back(key.clone());
            } else {
                self.entries.remove(&key);
            }
            complete.push((key, result));
        }
        self.pump(progress, counters);
        complete
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    #[tokio::test]
    async fn one_slow_object_does_not_block_a_skewed_fifo_or_accumulate_hot_tasks() {
        let mut queue = AuthorityTasks::default();
        let progress = Arc::new(Notify::new());
        let counters = Counters::default();
        let release = Arc::new(Notify::new());
        queue.enqueue(
            ("slow".into(), None),
            Box::pin({
                let release = release.clone();
                async move {
                    release.notified().await;
                    Ok(AuthorityResult::Current)
                }
            }),
            &progress,
            &counters,
        );
        let ran = Arc::new(AtomicUsize::new(0));
        for i in 0..1000 {
            let ran = ran.clone();
            queue.enqueue(
                (format!("cold-{i}"), None),
                Box::pin(async move {
                    ran.fetch_add(1, Ordering::Relaxed);
                    Ok(AuthorityResult::Current)
                }),
                &progress,
                &counters,
            );
        }
        for _ in 0..10000 {
            queue.enqueue(
                ("slow".into(), None),
                Box::pin(async { Ok(AuthorityResult::Current) }),
                &progress,
                &counters,
            );
        }
        assert_eq!(queue.entries.len(), 1001);
        assert_eq!(queue.running.len(), MAX_ACTIVE);
        for _ in 0..100 {
            tokio::task::yield_now().await;
            queue.completed(&progress, &counters);
            assert!(queue.running.len() <= MAX_ACTIVE);
            if ran.load(Ordering::Relaxed) == 1000 {
                break;
            }
        }
        assert_eq!(ran.load(Ordering::Relaxed), 1000);
        assert_eq!(queue.entries.len(), 1);
        release.notify_one();
        for _ in 0..10 {
            tokio::task::yield_now().await;
            queue.completed(&progress, &counters);
        }
        assert!(queue.is_empty());
        assert_eq!(counters.queued.load(Ordering::Relaxed), 1002);
        eprintln!("queue skew cold_objects=1000 hot_notifications=10000 active_limit=64 peak_entries=1001 executed=1002");
    }
    #[tokio::test]
    async fn old_completion_cannot_finish_the_latest_execution() {
        let mut queue = AuthorityTasks::default();
        let progress = Arc::new(Notify::new());
        let counters = Counters::default();
        let old = Arc::new(Notify::new());
        let latest = Arc::new(Notify::new());
        for signal in [old.clone(), latest.clone()] {
            queue.enqueue(
                ("env".into(), None),
                Box::pin(async move {
                    signal.notified().await;
                    Ok(AuthorityResult::Current)
                }),
                &progress,
                &counters,
            );
        }
        tokio::task::yield_now().await;
        old.notify_one();
        tokio::task::yield_now().await;
        queue.completed(&progress, &counters);
        assert!(!queue.is_empty());
        assert_eq!(counters.queued.load(Ordering::Relaxed), 2);
        latest.notify_one();
        tokio::task::yield_now().await;
        queue.completed(&progress, &counters);
        assert!(queue.is_empty());
    }
    #[tokio::test]
    async fn queue_rejects_new_keys_at_its_bound_but_accepts_latest_replacements() {
        let mut queue = AuthorityTasks::default();
        let progress = Arc::new(Notify::new());
        let counters = Counters::default();
        for i in 0..MAX_QUEUED {
            assert!(queue.enqueue(
                (format!("env-{i}"), None),
                Box::pin(std::future::pending()),
                &progress,
                &counters
            ));
        }
        assert!(!queue.enqueue(
            ("overflow".into(), None),
            Box::pin(std::future::pending()),
            &progress,
            &counters
        ));
        assert!(queue.enqueue(
            ("env-0".into(), None),
            Box::pin(std::future::pending()),
            &progress,
            &counters
        ));
        assert_eq!(queue.entries.len(), MAX_QUEUED);
        assert_eq!(queue.running.len(), MAX_ACTIVE);
    }
}
