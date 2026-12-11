use crate::{
    agent_access::{AccessRequest, BindingNotice},
    agent_api::AgentApi,
    agent_response,
    agent_service::ServiceAccessError,
};
use adx_agent_core::{
    activator::{RouteReadinessRequest, ROUTE_READINESS_PATH},
    parameters,
    target::Target,
    transport::ServiceAuth,
};
use data_plane_gateway::{
    common::protocol::{H_ACCESS_KIND, H_INSTANCE_ID, H_TARGET_IP, H_TARGET_PORT, H_WORKLOAD_ID},
    ingress::{
        auth::ADX_AUTH_HEADER, error_response, replace_request_path, response_text, tls_required,
        AccessKind, Ingress, IngressExtension, IngressSecurity, ParsedDirectPath, PrepareOutcome,
        PreserveApplicationData, ProxyBody, ResponseHeaderMutations,
    },
};
use http::{header, Request, Response, StatusCode};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use std::sync::Arc;

pub struct AgentExtension {
    api: Option<Arc<AgentApi>>,
    activator_auth: Option<ServiceAuth>,
    incarnation: String,
    service_only: bool,
}

impl AgentExtension {
    pub fn new(api: Arc<AgentApi>) -> Self {
        Self {
            api: Some(api),
            activator_auth: None,
            incarnation: uuid::Uuid::new_v4().to_string(),
            service_only: false,
        }
    }

    pub fn instance_only() -> Self {
        Self {
            api: None,
            activator_auth: None,
            incarnation: uuid::Uuid::new_v4().to_string(),
            service_only: false,
        }
    }

    pub fn service_only(mut self) -> Self {
        self.service_only = true;
        self
    }

    pub fn with_activator_auth(mut self, token: &str) -> Result<Self, String> {
        self.activator_auth = Some(ServiceAuth::new(token)?);
        Ok(self)
    }

    async fn probe_running_route(
        &self,
        ingress: &Ingress,
        request: Request<Incoming>,
    ) -> Response<ProxyBody> {
        if request.method() != http::Method::POST {
            return response_text(StatusCode::METHOD_NOT_ALLOWED, "route probe requires POST");
        }
        let identity = match ingress
            .authenticator()
            .authenticate_adx_request(&request)
            .await
        {
            Ok(identity) => Some(identity),
            Err(_)
                if !request.headers().contains_key(ADX_AUTH_HEADER)
                    && self.activator_auth.as_ref().is_some_and(|auth| {
                        auth.accepts(
                            request
                                .headers()
                                .get(header::AUTHORIZATION)
                                .and_then(|value| value.to_str().ok()),
                        )
                    }) =>
            {
                None
            }
            Err(error) => return response_text(error.status(), &error.to_string()),
        };
        let Ok(body) = Limited::new(request.into_body(), 1024).collect().await else {
            return response_text(StatusCode::BAD_REQUEST, "invalid route probe body");
        };
        let Ok(observation) = serde_json::from_slice::<RouteReadinessRequest>(&body.to_bytes())
        else {
            return response_text(StatusCode::BAD_REQUEST, "invalid route probe request");
        };
        let tenant = match identity.as_ref() {
            Some(identity) => {
                if observation
                    .tenant
                    .as_ref()
                    .is_some_and(|tenant| tenant != &identity.tenant_id)
                {
                    return response_text(StatusCode::NOT_FOUND, "");
                }
                &identity.tenant_id
            }
            None => match observation.tenant.as_ref() {
                Some(tenant) => tenant,
                None => {
                    return response_text(StatusCode::BAD_REQUEST, "route probe tenant required")
                }
            },
        };
        if ingress.observes_running_route(tenant, &observation.environment, &observation.runtime) {
            response_text(StatusCode::NO_CONTENT, "")
        } else {
            response_text(StatusCode::NOT_FOUND, "")
        }
    }

    pub fn api(&self) -> Option<&Arc<AgentApi>> {
        self.api.as_ref()
    }

    pub async fn prepare_data<B>(
        &self,
        ingress: &Ingress,
        request: &mut Request<B>,
        ingress_security: IngressSecurity,
    ) -> Result<PrepareOutcome, Response<ProxyBody>> {
        let Some(access) =
            AccessRequest::parse(request).map_err(agent_response::session_error_response)?
        else {
            return Ok(PrepareOutcome::PassThrough);
        };
        if ingress_security == IngressSecurity::Plaintext {
            return Err(tls_required());
        }
        let identity = ingress
            .authenticator()
            .authenticate_adx_request(request)
            .await
            .map_err(|error| response_text(error.status(), &error.to_string()))?;
        let tenant = identity.tenant_id.clone();
        request.extensions_mut().insert(identity);
        request.extensions_mut().insert(PreserveApplicationData);
        for name in [
            ADX_AUTH_HEADER,
            "x-auth",
            H_INSTANCE_ID,
            H_WORKLOAD_ID,
            H_TARGET_IP,
            H_TARGET_PORT,
            H_ACCESS_KIND,
            "x-adx-binding-urn",
            "x-adx-admission-id",
            "x-adx-session-revision",
            "x-adx-request-id",
            adx_agent_core::session::SESSION_TTL_HEADER,
        ] {
            request.headers_mut().remove(name);
        }
        if let Target::Instance(id) = &access.target {
            if self.service_only {
                return Err(response_text(
                    StatusCode::FORBIDDEN,
                    "listener only serves shared sessions",
                ));
            }
            if access.ttl_seconds.is_some() {
                return Err(agent_response::session_error_response(
                    adx_agent_api::Error::Invalid("Session TTL requires a service alias".into()),
                ));
            }
            if let Some(api) = &self.api {
                let context = adx_agent_api::request::RequestContext::new(api.request_timeout);
                let managed = api
                    .managed
                    .is_service_environment(&context, &tenant, id)
                    .await
                    .map_err(agent_response::session_error_response)?;
                if managed {
                    return Err(response_text(
                        StatusCode::FORBIDDEN,
                        "shared member requires Session access",
                    ));
                }
            }
            let port = access.port.ok_or_else(|| {
                response_text(
                    StatusCode::BAD_REQUEST,
                    "instance access requires an explicit port",
                )
            })?;
            request.headers_mut().remove(parameters::HEADER);
            let direct_override = ParsedDirectPath {
                instance_id: id.clone(),
                target_port: port,
                stripped_path: access.backend_uri.path().into(),
                access_kind: AccessKind::PortForwarding,
            };
            replace_request_path(request, &access.backend_uri.to_string())
                .map_err(|_| response_text(StatusCode::BAD_REQUEST, "invalid backend URI"))?;
            return Ok(PrepareOutcome::ForwardDirect {
                direct_override: Some(direct_override),
                retryable: false,
                response_headers: ResponseHeaderMutations::default(),
            });
        }
        let Some(api) = &self.api else {
            return Err(agent_response::error_response(
                adx_agent_api::Error::Unavailable("Agent Activator is not configured".into()),
                None,
            ));
        };
        if api
            .prepare_session(request, &tenant, &self.incarnation, &access)
            .await
            .map_err(agent_response::session_error_response)?
        {
            return Ok(PrepareOutcome::ForwardDirect {
                direct_override: None,
                retryable: true,
                response_headers: ResponseHeaderMutations::default(),
            });
        }
        if self.service_only {
            return Err(response_text(
                StatusCode::FORBIDDEN,
                "listener only serves shared sessions",
            ));
        }
        api.prepare_data(request, &tenant, access)
            .await
            .map_err(|error| agent_response::error_response(error, None))?;
        let mut response_headers = ResponseHeaderMutations::default();
        if let Some(notice) = request.extensions().get::<BindingNotice>() {
            notice.apply(&mut response_headers.set);
            response_headers
                .remove
                .push(http::header::HeaderName::from_static("x-adx-binding-urn"));
        }
        Ok(PrepareOutcome::ForwardDirect {
            direct_override: None,
            retryable: api.can_retry_data(request),
            response_headers,
        })
    }
}

#[async_trait::async_trait]
impl IngressExtension for AgentExtension {
    fn permits_native_routes(&self) -> bool {
        !self.service_only
    }
    fn ready(&self) -> bool {
        self.api.as_ref().is_none_or(|api| api.ready())
    }

    async fn prepare_data(
        &self,
        ingress: &Ingress,
        request: &mut Request<Incoming>,
        security: IngressSecurity,
    ) -> Result<PrepareOutcome, Response<ProxyBody>> {
        AgentExtension::prepare_data(self, ingress, request, security).await
    }

    fn matches_route(&self, path: &str) -> bool {
        path == ROUTE_READINESS_PATH || (!self.service_only && AgentApi::matches(path))
    }

    async fn handle_route(
        &self,
        ingress: &Ingress,
        request: Request<Incoming>,
        security: IngressSecurity,
    ) -> Response<ProxyBody> {
        if security == IngressSecurity::Plaintext {
            return tls_required();
        }
        if request.uri().path() == ROUTE_READINESS_PATH {
            return self.probe_running_route(ingress, request).await;
        }
        match ingress
            .authenticator()
            .authenticate_adx_request(&request)
            .await
        {
            Ok(identity) => match &self.api {
                Some(api) if crate::service_admin::matches(request.uri().path()) => {
                    api.service_pool_management(request, &identity.tenant_id)
                        .await
                }
                Some(api) => api.management(request, &identity.tenant_id).await,
                None => agent_response::error_response(
                    adx_agent_api::Error::Unavailable("Agent Activator is not configured".into()),
                    None,
                ),
            },
            Err(error) => response_text(error.status(), &error.to_string()),
        }
    }

    async fn proxy_managed_direct(
        &self,
        ingress: &Ingress,
        mut request: Request<Incoming>,
        security: IngressSecurity,
    ) -> Response<ProxyBody> {
        if let Some(prepared) = request
            .extensions_mut()
            .remove::<crate::session_access::PreparedSession>()
        {
            if let Some(api) = &self.api {
                return api.proxy_session(ingress, request, prepared).await;
            }
        }
        if request.headers().contains_key(header::UPGRADE) {
            if let Some(api) = &self.api {
                if let Some((selection, backend_uri)) = api.take_service_selection(&mut request) {
                    let stream = match api
                        .service_access()
                        .connect_service(ingress, selection)
                        .await
                    {
                        Ok((stream, _selection)) => stream,
                        Err(ServiceAccessError::Agent(error)) => {
                            return agent_response::error_response(error, None);
                        }
                        Err(ServiceAccessError::Ingress(error)) => {
                            return error_response(error);
                        }
                    };
                    *request.uri_mut() = backend_uri;
                    return ingress
                        .proxy_upgraded_http(request, stream, "environment")
                        .await;
                }
            }
        }
        loop {
            let uri = request.uri().clone();
            let headers = request.headers().clone();
            match ingress.proxy_direct_attempt(request, security).await {
                Ok(response) => return response,
                Err((response, mut unconsumed)) => {
                    *unconsumed.uri_mut() = uri;
                    *unconsumed.headers_mut() = headers;
                    let Some(api) = &self.api else {
                        return response;
                    };
                    match api.retry_data(&mut unconsumed).await {
                        Ok(true) => {
                            request = unconsumed;
                            continue;
                        }
                        Ok(false) => return response,
                        Err(error) => return agent_response::error_response(error, None),
                    }
                }
            }
        }
    }
}
