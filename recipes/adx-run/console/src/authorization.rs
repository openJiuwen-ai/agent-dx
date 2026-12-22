//! Server-side authorization of an immutable target tenant.
use crate::session::{Role, SessionRecord};

pub struct AuthorizedTenant {
    pub tenant_id: String,
}

pub fn authorize_tenant(
    session: &SessionRecord,
    tenant_id: &str,
) -> Result<AuthorizedTenant, &'static str> {
    if session.role == Role::TenantAdmin && session.tenant_id.as_deref() != Some(tenant_id) {
        return Err("tenant_forbidden");
    }
    Ok(AuthorizedTenant {
        tenant_id: tenant_id.into(),
    })
}
