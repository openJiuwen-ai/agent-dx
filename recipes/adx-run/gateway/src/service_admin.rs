//! HTTP adapter for tenant-scoped service pool administration.
use crate::{
    agent_api::{segment, AgentApi},
    agent_response::{affinity_error_response, json_response},
};
use adx_agent_api::{request::RequestContext, Error};
use adx_agent_core::{
    activator::AliasRequest,
    service_pool::{PoolQuery, PoolQueryKind},
};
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
            Err(error) => affinity_error_response(error),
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
        let query = head.uri.query();
        if head.method == Method::GET {
            if action != ["members"] && query.is_some() {
                return Err(Error::Invalid(
                    "query parameters are only valid for member pagination".into(),
                ));
            }
            let query = match action {
                [] | [""] => PoolQueryKind::Status,
                ["members"] => parse_page(query)?,
                ["affinities", id] => PoolQueryKind::Affinity {
                    affinity_id: segment(id)?,
                },
                ["affinities", affinity, "requests", id] => PoolQueryKind::Receipt {
                    affinity_id: segment(affinity)?,
                    request_id: segment(id)?,
                },
                _ => return Err(Error::NotFound),
            };
            let value = self
                .managed
                .query_service_pool(context, &PoolQuery { scope, query })
                .await?;
            return Ok(json_response(StatusCode::OK, &value, None));
        }
        Err(Error::NotFound)
    }
}

fn parse_page(query: Option<&str>) -> Result<PoolQueryKind, Error> {
    let mut size = None;
    let mut token = None;
    for (name, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match name.as_ref() {
            "page_size" if size.is_none() => {
                size = Some(
                    value
                        .parse()
                        .map_err(|_| Error::Invalid("invalid page_size".into()))?,
                )
            }
            "page_token" if token.is_none() => token = Some(value.into_owned()),
            _ => {
                return Err(Error::Invalid(
                    "duplicate or unknown member pagination parameter".into(),
                ))
            }
        }
    }
    Ok(PoolQueryKind::Members {
        page_size: size.unwrap_or(adx_agent_core::activator::default_page_size()),
        page_token: token,
    })
}
