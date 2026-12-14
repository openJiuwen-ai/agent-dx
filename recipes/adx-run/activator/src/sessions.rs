//! Guards against accessing a pool member through the ordinary binding APIs.
use crate::{Activator, Error, Result};
use adx_agent_core::Scope;

impl Activator {
    pub async fn is_service_environment(
        &self,
        request: &adx_agent_core::session::MemberLookup,
    ) -> Result<bool> {
        adx_agent_core::identifier(&request.tenant, "tenant").map_err(Error::Invalid)?;
        adx_agent_core::identifier(&request.environment, "Environment ID")
            .map_err(Error::Invalid)?;
        Ok(self
            .state
            .service_member_by_environment(&request.tenant, &request.environment)
            .await?
            .is_some())
    }

    pub(crate) async fn require_independent_binding(&self, scope: &Scope) -> Result<()> {
        if self.state.service_member_by_binding(scope).await?.is_some() {
            return Err(Error::NotFound);
        }
        Ok(())
    }
}
