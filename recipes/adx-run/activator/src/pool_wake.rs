use adx_agent_store::RedisRepository;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct WaitSignals(Mutex<HashMap<String, Weak<Notify>>>);
impl WaitSignals {
    pub(crate) fn watch(&self, id: &str) -> Arc<Notify> {
        let n = Arc::new(Notify::new());
        let mut slots = self.0.lock().unwrap_or_else(|p| p.into_inner());
        slots.retain(|_, n| n.strong_count() > 0);
        slots.insert(id.into(), Arc::downgrade(&n));
        n
    }
    fn wake(&self, id: &str) {
        if let Some(n) = self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .and_then(Weak::upgrade)
        {
            n.notify_one();
        }
    }
}
impl crate::Activator {
    pub fn start_wait_signals(self: &Arc<Self>, store: RedisRepository) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(a) = weak.upgrade() {
                if let Ok(mut sub) = store.subscribe_assignments(&a.incarnation).await {
                    while let Ok(token) = sub.next().await {
                        a.wait_signals.wake(&token);
                    }
                }
                drop(a);
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        });
    }
    pub(crate) async fn dispatch(
        &self,
        pool: &adx_agent_core::service_pool::PoolView,
    ) -> crate::Result<bool> {
        let notices = self
            .state
            .distribute(pool, adx_agent_core::unix_time_millis())
            .await?;
        let assigned = !notices.is_empty();
        for (owner, token) in notices {
            if owner == self.incarnation {
                self.wait_signals.wake(&token);
            } else if let Some(bus) = &self.pool_bus {
                if let Err(error) = bus.notify_assignment(&owner, &token).await {
                    tracing::warn!(%error,"assignment available in durable inbox");
                }
            }
        }
        Ok(assigned)
    }
}
