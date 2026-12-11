//! In-flight HTTP requests and WebSocket tunnels, independent of backend connection reuse.
use adx_observability::metrics::Text;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub(super) struct EnvironmentRequests(Mutex<BTreeMap<(String, String), u64>>);

impl EnvironmentRequests {
    pub fn begin(self: &Arc<Self>, environment: &str, runtime: &str) -> Arc<EnvironmentRequest> {
        let identity = (environment.to_owned(), runtime.to_owned());
        {
            let mut active = self.0.lock().unwrap_or_else(|error| error.into_inner());
            *active.entry(identity.clone()).or_default() += 1;
        }
        Arc::new(EnvironmentRequest {
            requests: Arc::clone(self),
            identity,
        })
    }

    pub fn prometheus(&self) -> String {
        let active = self
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let mut metrics = Text::default();
        for ((environment, runtime), count) in active {
            metrics.gauge(
                "data_plane_ingress_environment_in_flight",
                &[("environment_id", environment), ("runtime_id", runtime)],
                count,
            );
        }
        metrics.finish()
    }
}

pub(super) struct EnvironmentRequest {
    requests: Arc<EnvironmentRequests>,
    identity: (String, String),
}

impl Drop for EnvironmentRequest {
    fn drop(&mut self) {
        let mut active = self
            .requests
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let std::collections::btree_map::Entry::Occupied(mut entry) =
            active.entry(self.identity.clone())
        {
            if *entry.get() == 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }
}
