//! HTTP adapter for tenant-scoped service pool administration.
use crate::{
    agent_api::{segment, AgentApi},
    agent_response::{json_response, session_error_response},
};
use adx_agent_api::{request::RequestContext, Error};
use adx_agent_core::activator::AliasRequest;
use data_plane_gateway::ingress::{response_text, ProxyBody};
use http::{Method, Request, Response, StatusCode};
use hyper::body::Incoming;
fn route(path: &str) -> Option<Vec<&str>> {
    let parts: Vec<_> = path
        .strip_prefix("/api/agent/v2/templates/")?
        .split('/')
        .collect();
    matches!(parts.as_slice(), [_, "aliases", _, "service-pool", ..]).then_some(parts)
}

pub(crate) fn matches(path: &str) -> bool {
    route(path).is_some()
}

impl AgentApi {
    pub(crate) async fn service_pool_management(
        &self,
        request: Request<Incoming>,
        tenant: &str,
    ) -> Response<ProxyBody> {
        let context = RequestContext::new(self.request_timeout);
        match context
            .run(self.handle_service_pool(request, tenant, &context))
            .await
        {
            Ok(response) => response,
            Err(Error::NotFound) => {
                response_text(StatusCode::NOT_FOUND, "service pool object missing")
            }
            Err(error) => session_error_response(error),
        }
    }

    async fn handle_service_pool(
        &self,
        request: Request<Incoming>,
        tenant: &str,
        context: &RequestContext,
    ) -> Result<Response<ProxyBody>, Error> {
        let (head, _) = request.into_parts();
        let parts = route(head.uri.path()).ok_or(Error::NotFound)?;
        let [template, _, alias, _, action @ ..] = parts.as_slice() else {
            return Err(Error::NotFound);
        };
        let scope = AliasRequest {
            tenant: tenant.into(),
            template: segment(template)?,
            alias: segment(alias)?,
        };
        if head.method != Method::GET || !matches!(action, [] | [""]) {
            return Err(Error::NotFound);
        }
        if head.uri.query().is_some() {
            return Err(Error::Invalid(
                "pool status does not accept query parameters".into(),
            ));
        }
        let value = self.managed.query_service_pool(context, &scope).await?;
        Ok(json_response(StatusCode::OK, &value, None))
    }
}
