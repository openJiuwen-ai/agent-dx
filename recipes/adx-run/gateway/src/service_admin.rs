//! HTTP adapter for tenant-scoped service pool administration.
use crate::{
    agent_api::{decode_body, segment, AgentApi},
    agent_response::{json_response, session_error_response},
};
use adx_agent_api::{request::RequestContext, Error};
use adx_agent_core::{
    activator::AliasRequest,
    service_pool::{PoolCommand, PoolQuery},
};
use data_plane_gateway::ingress::{response_text, ProxyBody};
use http::{Method, Request, Response, StatusCode};
use hyper::body::Incoming;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationInput {
    operation_id: String,
    expected_revision: String,
    mode: Option<ScaleMode>,
    target: Option<u32>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ScaleMode {
    Auto,
    Manual,
}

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
        let (head, body) = request.into_parts();
        let parts = route(head.uri.path()).ok_or(Error::NotFound)?;
        let [template, _, alias, _, action @ ..] = parts.as_slice() else {
            return Err(Error::NotFound);
        };
        let scope = AliasRequest {
            tenant: tenant.into(),
            template: segment(template)?,
            alias: segment(alias)?,
        };
        if head.uri.query().is_some() {
            return Err(Error::Invalid(
                "service pool operations do not accept query parameters".into(),
            ));
        }
        if head.method == Method::GET {
            let operation_id = match action {
                [] | [""] => None,
                ["operations", id] => Some(segment(id)?),
                _ => return Err(Error::NotFound),
            };
            let value = self
                .managed
                .query_service_pool(
                    context,
                    &PoolQuery {
                        scope,
                        operation_id,
                    },
                )
                .await?;
            return Ok(json_response(StatusCode::OK, &value, None));
        }
        if !matches!((&head.method, action), (&Method::PUT, ["scale"])) {
            return Err(Error::NotFound);
        }
        let input: OperationInput = decode_body(body).await?;
        let target = match (input.mode, input.target) {
            (Some(ScaleMode::Auto), None) => None,
            (Some(ScaleMode::Manual), Some(n)) => Some(n),
            _ => {
                return Err(Error::Invalid(
                    "scale requires auto mode or manual mode with target".into(),
                ))
            }
        };
        let operation = self
            .managed
            .command_service_pool(
                context,
                &PoolCommand {
                    scope,
                    operation_id: input.operation_id,
                    expected_revision: input.expected_revision,
                    target,
                },
            )
            .await?;
        let mut response = json_response(
            StatusCode::ACCEPTED,
            &serde_json::json!({"operation":operation}),
            None,
        );
        let encode = |value: &str| {
            url::form_urlencoded::byte_serialize(value.as_bytes())
                .collect::<String>()
                .replace('+', "%20")
        };
        let location = format!(
            "/api/agent/v2/templates/{}/aliases/{}/service-pool/operations/{}",
            *template,
            *alias,
            encode(&operation.operation_id),
        );
        let location = location
            .parse()
            .map_err(|_| Error::Invalid("invalid operation location".into()))?;
        response
            .headers_mut()
            .insert(http::header::LOCATION, location);
        Ok(response)
    }
}
