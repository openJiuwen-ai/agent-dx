//! Process-local operation coordination. The Coordinator catalog owns recovery.
use adx_core::{Error, Result};
use std::{collections::BTreeMap, net::IpAddr, sync::Arc};
use tokio::sync::Mutex;

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Phase {
    Creating,
    Ready,
    Failed,
    Deleting,
    Deleted,
}

#[derive(Clone, Debug)]
pub(super) struct Record {
    pub runtime_id: String,
    pub environment_id: String,
    pub tenant_id: String,
    pub generation: u64,
    pub sandbox_id: String,
    pub backend: String,
    pub epoch: String,
    pub fingerprint: String,
    pub phase: Phase,
    pub ip: Option<IpAddr>,
}

#[derive(Default)]
struct Records {
    by_runtime: BTreeMap<String, Record>,
    by_sandbox: BTreeMap<String, String>,
    native_cleanup: im::OrdMap<String, String>,
}
#[derive(Clone, Default)]
pub(super) struct State(Arc<Mutex<Records>>);

impl State {
    pub async fn get(&self, id: &str) -> Result<Option<Record>> {
        Ok(self.0.lock().await.by_runtime.get(id).cloned())
    }
    pub async fn insert(&self, record: Record) -> Result<()> {
        let mut records = self.0.lock().await;
        if records.by_runtime.contains_key(&record.runtime_id)
            || records.by_sandbox.contains_key(&record.sandbox_id)
        {
            return Err(Error::Conflict);
        }
        records
            .by_sandbox
            .insert(record.sandbox_id.clone(), record.runtime_id.clone());
        records.by_runtime.insert(record.runtime_id.clone(), record);
        Ok(())
    }
    // Runtime and sandbox identities remain immutable; updates change lifecycle fields.
    pub async fn update(&self, id: &str, change: impl FnOnce(&mut Record)) -> Result<Record> {
        let mut records = self.0.lock().await;
        let record = records.by_runtime.get_mut(id).ok_or(Error::NotFound)?;
        change(record);
        Ok(record.clone())
    }
    pub async fn sandbox_owner(&self, id: &str) -> Result<Option<Record>> {
        let records = self.0.lock().await;
        Ok(records
            .by_sandbox
            .get(id)
            .and_then(|runtime| records.by_runtime.get(runtime))
            .cloned())
    }
    pub async fn pending_native_cleanup(&self) -> im::OrdMap<String, String> {
        self.0.lock().await.native_cleanup.clone()
    }
    pub async fn begin_native_cleanup(&self, id: String, backend: String) {
        self.0.lock().await.native_cleanup.insert(id, backend);
    }
    pub async fn complete_native_cleanup(&self, id: &str) {
        self.0.lock().await.native_cleanup.remove(id);
    }
    pub async fn all(&self) -> Result<BTreeMap<String, Record>> {
        Ok(self.0.lock().await.by_runtime.clone())
    }
}
