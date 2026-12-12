//! HTTP adapter for tenant-scoped service pool administration.
use crate::{
    agent_api::{decode_body, segment, AgentApi},
    agent_response::{json_response, session_error_response},
};
use adx_agent_api::{request::RequestContext, Error};
use adx_agent_core::{
    activator::AliasRequest,
    service_pool::{PoolAction, PoolCommand, PoolQuery, PoolQueryKind},
};
use data_plane_gateway::ingress::{response_text, ProxyBody};
use http::{header, Method, Request, Response, StatusCode};
use hyper::body::Incoming;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationInput {
    operation_id: String,
    expected_revision: String,
    mode: Option<ScaleMode>,
    target: Option<u32>,
    accept_context_loss: Option<bool>,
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

const SETTINGS: &str = "/api/agent/v2/ops/service-pool/settings";
pub(crate) fn matches(path: &str) -> bool {
    path == SETTINGS || route(path).is_some()
}

impl AgentApi {
    pub(crate) async fn service_pool_management(
        &self,
        request: Request<Incoming>,
        tenant: &str,
    ) -> Response<ProxyBody> {
        let context = RequestContext::new(self.request_timeout);
        if request.uri().path() == SETTINGS {
            let result = context
                .run(async {
                    let patch = match *request.method() {
                        Method::GET => None,
                        Method::PATCH => Some(decode_body(request.into_body()).await?),
                        _ => return Err(Error::Invalid("settings requires GET or PATCH".into())),
                    };
                    self.managed
                        .pool_settings(
                            &context,
                            &adx_agent_core::service_pool::SettingsRequest {
                                actor: tenant.to_owned(),
                                patch,
                            },
                        )
                        .await
                })
                .await;
            return match result {
                Ok(v) => json_response(StatusCode::OK, &v, None),
                Err(e) => crate::agent_response::error_response(e, None),
            };
        }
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
                ["operations", id] => PoolQueryKind::Operation {
                    operation_id: segment(id)?,
                },
                ["sessions", id] => PoolQueryKind::Session {
                    session_id: segment(id)?,
                },
                ["sessions", session, "requests", id] => PoolQueryKind::Receipt {
                    session_id: segment(session)?,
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
        if query.is_some() {
            return Err(Error::Invalid(
                "service pool operations do not accept query parameters".into(),
            ));
        }
        if !matches!(
            (&head.method, action),
            (&Method::PUT, ["scale"])
                | (
                    &Method::POST,
                    ["retire"] | ["sessions", _, "close" | "recover" | "rebuild"]
                )
        ) {
            return Err(Error::NotFound);
        }
        let input: OperationInput = decode_body(body).await?;
        let params = match action {
            ["scale"] => PoolAction::Scale {
                target: match (input.mode, input.target) {
                    (Some(ScaleMode::Auto), None) => None,
                    (Some(ScaleMode::Manual), Some(target)) => Some(target),
                    _ => {
                        return Err(Error::Invalid(
                            "scale requires auto mode or manual mode with target".into(),
                        ))
                    }
                },
            },
            ["retire"] => PoolAction::Retire,
            ["sessions", session, "close"] => PoolAction::Close {
                session_id: segment(session)?,
            },
            ["sessions", session, "recover"] => PoolAction::Recover {
                session_id: segment(session)?,
            },
            ["sessions", session, "rebuild"] => PoolAction::Rebuild {
                session_id: segment(session)?,
                accept_context_loss: input.accept_context_loss == Some(true),
            },
            _ => return Err(Error::NotFound),
        };
        let operation = self
            .managed
            .command_service_pool(
                context,
                &PoolCommand {
                    scope,
                    operation_id: input.operation_id,
                    expected_revision: input.expected_revision,
                    action: params,
                },
            )
            .await?;
        let status = if operation.status == "accepted" {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        };
        let mut response =
            json_response(status, &serde_json::json!({"operation": operation}), None);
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
        response.headers_mut().insert(header::LOCATION, location);
        Ok(response)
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
