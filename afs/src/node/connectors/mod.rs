//! Optional third-party connectors. Node only assembles hooks and HTTP routes.
pub mod nydus;
#[cfg(all(target_os = "linux", feature = "overlaybd-connector"))]
mod overlaybd;

use super::vfs::{Backend, lazy_fill::LazyFillRegistry, types::BackendInode};
use afs_error::Result;
use axum::Router;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct ConnectorsConfig {
    pub nydus: nydus::NydusConfig,
    #[cfg(all(target_os = "linux", feature = "overlaybd-connector"))]
    pub overlaybd: overlaybd::OverlaybdConfig,
    #[serde(flatten, skip_serializing)]
    _extensions: DisabledConnectors,
}

// Serde leaves only uncompiled or unrecognized connectors in this map.
// An explicit enable selects a capability that this binary cannot provide.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(try_from = "BTreeMap<String, serde_json::Value>")]
struct DisabledConnectors;

impl TryFrom<BTreeMap<String, serde_json::Value>> for DisabledConnectors {
    type Error = &'static str;

    fn try_from(
        extra: BTreeMap<String, serde_json::Value>,
    ) -> std::result::Result<Self, Self::Error> {
        for config in extra.values() {
            if config
                .get("enabled")
                .is_some_and(|v| v.as_bool() != Some(false))
            {
                return Err("cannot enable an unsupported connector");
            }
        }
        adx_compat::warn_unknown("ConnectorsConfig", extra.keys(), &[]);
        Ok(Self)
    }
}

impl ConnectorsConfig {
    pub(crate) fn enabled(&self) -> bool {
        #[cfg(all(target_os = "linux", feature = "overlaybd-connector"))]
        if self.overlaybd.enabled {
            return true;
        }
        self.nydus.enabled
    }
}

#[derive(Clone)]
pub struct ConnectorContext {
    pub backend: Arc<dyn Backend>,
    pub root: BackendInode,
    #[cfg(feature = "dfs")]
    pub(crate) admin: Option<(
        Arc<super::vfs::dfs::DistributedFs>,
        crate::management::AdminToken,
    )>,
}

pub trait ConnectorModule: Send + Sync {
    fn id(&self) -> &'static str;
    fn register_lazy_handlers(&self, registry: &mut LazyFillRegistry) -> Result<()>;
    fn http_routes(&self, context: ConnectorContext) -> Result<Router>;
    fn start(&self) -> Result<()> {
        Ok(())
    }
    /// Stop admission and wait for file workers, including cancelled HTTP work.
    fn stop(&self) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>>;
}

pub struct ConnectorRuntime {
    connectors: Vec<Box<dyn ConnectorModule>>,
}

impl ConnectorRuntime {
    pub fn build(config: &ConnectorsConfig, node_id: &str) -> Result<Self> {
        let mut connectors: Vec<Box<dyn ConnectorModule>> = Vec::new();
        if config.nydus.enabled {
            connectors.push(Box::new(nydus::NydusConnector::new(
                config.nydus.clone(),
                node_id,
            )?));
        }
        #[cfg(all(target_os = "linux", feature = "overlaybd-connector"))]
        if config.overlaybd.enabled {
            connectors.push(Box::new(overlaybd::OverlaybdConnector::new(
                config.overlaybd.clone(),
            )?));
        }
        Ok(Self { connectors })
    }
    pub fn register_lazy_handlers(&self) -> Result<Arc<LazyFillRegistry>> {
        let mut registry = LazyFillRegistry::default();
        for connector in &self.connectors {
            connector.register_lazy_handlers(&mut registry)?;
        }
        Ok(Arc::new(registry))
    }
    pub fn http_routes(&self, context: ConnectorContext) -> Result<Router> {
        let mut router = Router::new();
        for connector in &self.connectors {
            router = router.merge(connector.http_routes(context.clone())?);
        }
        Ok(router)
    }
    pub async fn start(&self) -> Result<()> {
        for (index, connector) in self.connectors.iter().enumerate() {
            if let Err(error) = connector.start() {
                for started in self.connectors[..index].iter().rev() {
                    if let Err(stop) = started.stop().await {
                        afs_logging::warn!("connector.start_rollback_failed"; "connector" => started.id(), "error" => stop.to_string());
                    }
                }
                return Err(error);
            }
        }
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        let mut first = None;
        for connector in self.connectors.iter().rev() {
            if let Err(error) = connector.stop().await {
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(()), Err)
    }
}
