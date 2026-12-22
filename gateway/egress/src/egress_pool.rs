//! HTTP/1.1 transports are leased exclusively, never pipelined upstream.
//! A pool belongs to one installed environment/runtime binding.
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adx_core::{Error, Result};
use tokio::net::TcpStream;
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::egress_proxy::HostResolver;

pub(crate) const IDLE: Duration = Duration::from_secs(15);
const MAX_IDLE: usize = 256;
const MAX_ACTIVE: usize = 512;

struct Idle {
    host: String,
    address: SocketAddr,
    expires: Instant,
    stream: TcpStream,
    _slot: OwnedSemaphorePermit,
}

pub(crate) struct Pool {
    idle: Mutex<Vec<Idle>>,
    pub(crate) active: Semaphore,
}

impl Pool {
    pub(crate) fn new() -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
            active: Semaphore::new(MAX_ACTIVE),
        }
    }

    pub(crate) fn take(&self, host: &str, address: SocketAddr) -> Option<TcpStream> {
        loop {
            let candidate = {
                let mut idle = self.idle.lock().expect("idle pool poisoned");
                let index = idle
                    .iter()
                    .rposition(|item| item.address == address && item.host == host)?;
                idle.swap_remove(index)
            };
            // EOF, a pending error or unsolicited bytes all disqualify an
            // idle socket. Check the OS queue even before reactor notification.
            if candidate.expires > Instant::now() && clean(&candidate.stream) {
                return Some(candidate.stream);
            }
        }
    }

    pub(crate) fn put(
        &self,
        host: String,
        address: SocketAddr,
        stream: TcpStream,
        budget: &Arc<Semaphore>,
    ) {
        let Ok(slot) = budget.clone().try_acquire_owned() else {
            return;
        };
        if !clean(&stream) {
            return;
        }
        let mut idle = self.idle.lock().expect("idle pool poisoned");
        if idle.len() < MAX_IDLE {
            idle.push(Idle {
                host,
                address,
                stream,
                expires: Instant::now() + IDLE,
                _slot: slot,
            });
        }
    }

    pub(crate) fn expire(&self, now: Instant) {
        let mut expired = Vec::new();
        let mut idle = self.idle.lock().expect("idle pool poisoned");
        for i in (0..idle.len()).rev() {
            if idle[i].expires <= now {
                expired.push(idle.swap_remove(i));
            }
        }
    }
}

fn clean(s: &TcpStream) -> bool {
    let mut byte = [std::mem::MaybeUninit::uninit()];
    matches!(socket2::SockRef::from(s).peek(&mut byte), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock)
}

// Only in-flight lookups are shared. A completed answer must never extend
// the lifetime of an address or stand in for a later request's DNS check.
type Query = (String, u16);
type Answer = std::result::Result<Vec<IpAddr>, ()>;
type Flight = Arc<OnceCell<Answer>>;

pub(crate) struct Lookups {
    pending: Mutex<HashMap<Query, (Flight, usize)>>,
}

struct Waiter<'a> {
    owner: &'a Lookups,
    key: Query,
    flight: Flight,
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        let mut pending = self.owner.pending.lock().expect("DNS flights poisoned");
        let Some((current, count)) = pending.get_mut(&self.key) else {
            return;
        };
        if !Arc::ptr_eq(current, &self.flight) {
            return;
        }
        *count -= 1;
        if *count == 0 || self.flight.initialized() {
            pending.remove(&self.key);
        }
    }
}

impl Lookups {
    pub(crate) fn new() -> Self {
        Self {
            pending: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn resolve(
        &self,
        resolver: &dyn HostResolver,
        host: &str,
        port: u16,
    ) -> Result<Vec<IpAddr>> {
        let key = (host.to_owned(), port);
        let flight = {
            let mut pending = self.pending.lock().expect("DNS flights poisoned");
            let entry = pending.entry(key.clone()).or_default();
            if entry.0.initialized() {
                *entry = Default::default();
            }
            entry.1 += 1;
            entry.0.clone()
        };
        let waiter = Waiter {
            owner: self,
            key,
            flight,
        };
        let answer = waiter
            .flight
            .get_or_init(|| async { resolver.resolve(host, port).await.map_err(|_| ()) })
            .await;
        answer
            .clone()
            .map_err(|()| Error::Unavailable("host resolution failed".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    struct Rotating(AtomicUsize);

    #[async_trait::async_trait]
    impl HostResolver for Rotating {
        async fn resolve(&self, _: &str, _: u16) -> Result<Vec<IpAddr>> {
            let n = self.0.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(vec![IpAddr::from([192, 0, 2, n as u8])])
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_overlapping_lookups_share_an_answer_and_cancellation_releases_state() {
        let dns = Lookups::new();
        let resolver = Rotating(AtomicUsize::new(0));
        let query = || dns.resolve(&resolver, "example.test", 80);
        let (a, b, c) = tokio::join!(query(), query(), query());
        assert_eq!(a.unwrap(), b.unwrap());
        assert_eq!(resolver.0.load(Ordering::Relaxed), 1);
        assert_ne!(c.unwrap(), query().await.unwrap());
        assert!(tokio::time::timeout(Duration::from_millis(1), query())
            .await
            .is_err());
        assert!(dns.pending.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn idle_leases_check_host_address_and_socket_and_release_the_budget() {
        let pool = Pool::new();
        let budget = Arc::new(Semaphore::new(1));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        pool.put("a".into(), addr, stream, &budget);
        assert_eq!(budget.available_permits(), 0);
        assert!(pool.take("b", addr).is_none());
        assert!(pool.take("a", "127.0.0.1:0".parse().unwrap()).is_none());
        let stream = pool.take("a", addr).unwrap();
        assert_eq!(budget.available_permits(), 1);
        pool.put("a".into(), addr, stream, &budget);
        peer.write_all(b"unexpected").await.unwrap();
        let stream = TcpStream::connect(addr).await.unwrap();
        let _second = listener.accept().await.unwrap();
        assert!(pool.take("a", addr).is_none());
        pool.put("a".into(), addr, stream, &budget);
        pool.expire(Instant::now() + IDLE);
        assert_eq!(budget.available_permits(), 1);
        assert!(pool.take("a", addr).is_none());
    }
}
