//! Formal process assembly. API keys come only from the existing encrypted owner.
use super::super::{connector_owner::OwnerAuthority, database::DatabaseConfig};
use super::{
    client::{Client, Upstream},
    owner::M44Authority,
    Composio, Error, MailAuthConfigs, PostgresBudget, RequestBudgetLimits,
};
use crate::ingress::server::Ingress;
use adx_agent_api::managed::ManagedService;
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ComposioConfig {
    pub auth_configs: MailAuthConfigs,
    pub organization: String,
    pub database: DatabaseConfig,
    pub limits: RequestBudgetLimits,
    /// Operator-selected Composio API origin for test and integration
    /// environments. Omitted, the fixed production backend is used. The project
    /// Key is sent to this origin; it must be a trusted HTTPS origin.
    #[serde(default)]
    pub upstream_origin: Option<String>,
    /// PEM root certificates trusted for `upstream_origin` in addition to the
    /// default roots. Only valid together with `upstream_origin`.
    #[serde(default)]
    pub upstream_ca_file: Option<PathBuf>,
}

impl ComposioConfig {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        self.auth_configs.validate()?;
        self.limits.validate()?;
        if !self.database.valid()
            || self.organization.is_empty()
            || self.organization.len() > 256
            || self.organization.chars().any(char::is_control)
        {
            return Err(Error::NotConfigured);
        }
        match (&self.upstream_origin, &self.upstream_ca_file) {
            (None, Some(_)) => return Err(Error::NotConfigured),
            (Some(origin), ca_file) => {
                adx_agent_core::transport::service_origin(origin, false)
                    .map_err(|_| Error::NotConfigured)?;
                if ca_file
                    .as_ref()
                    .is_some_and(|path| path.as_os_str().is_empty())
                {
                    return Err(Error::NotConfigured);
                }
            }
            (None, None) => {}
        }
        Ok(())
    }

    /// The Composio API endpoint of this process; reads the operator CA file.
    fn upstream(&self) -> Result<Upstream, Error> {
        let Some(origin) = &self.upstream_origin else {
            return Ok(Upstream::production());
        };
        let pem = self
            .upstream_ca_file
            .as_ref()
            .map(std::fs::read)
            .transpose()
            .map_err(|_| Error::NotConfigured)?;
        Upstream::configured(origin, pem.as_deref())
    }

    pub(crate) async fn prepare(
        &self,
        key: String,
        owner: Arc<OwnerAuthority>,
        managed: Arc<ManagedService>,
    ) -> Result<PreparedComposio, Error> {
        let key = zeroize::Zeroizing::new(key);
        self.validate()?;
        let upstream = self.upstream()?;
        if !upstream.is_production() {
            tracing::warn!(
                origin = upstream.origin(),
                "Composio API requests use the operator-configured upstream origin"
            );
        }
        let pool = self
            .database
            .open()
            .await
            .map_err(|_| Error::NotConfigured)?;
        // Operator applies budget.sql; startup never creates a schema or substitutes
        // an unlimited/per-replica budget when shared accounting is unavailable.
        let budget = Arc::new(
            PostgresBudget::from_pool(pool, self.organization.clone(), self.limits.clone()).await?,
        );
        Ok(PreparedComposio {
            client: Client::new(key.to_string(), self.auth_configs.clone(), budget, upstream)?,
            owner,
            managed,
            configs: self.auth_configs.clone(),
        })
    }
}

pub(crate) struct PreparedComposio {
    client: Client,
    owner: Arc<OwnerAuthority>,
    managed: Arc<ManagedService>,
    configs: MailAuthConfigs,
}

impl PreparedComposio {
    pub(crate) fn bind(
        &self,
        ingress: Arc<Ingress>,
        inbox: Option<super::super::ingestion::Inbox>,
    ) -> Composio {
        // The process client, HTTP pool and PG budget are shared. Bind only the
        // existing request's Relay handle; retaining it on the API would cycle.
        let authority = Arc::new(M44Authority::new(
            self.owner.clone(),
            self.managed.clone(),
            ingress,
            self.configs.clone(),
        ));
        let subscriptions = inbox.map(|inbox| {
            Arc::new(super::subscriptions::coordinator(
                self.client.clone(),
                authority.clone(),
                inbox,
            ))
        });
        Composio {
            client: self.client.clone(),
            authority,
            subscriptions,
        }
    }
}
