use crate::{
    agent_access::{AccessRequest, BindingNotice},
    agent_api::AgentApi,
    agent_response,
    agent_service::ServiceAccessError,
};
use adx_agent_core::{parameters, target::Target};
use data_plane_gateway::{
    common::protocol::{H_ACCESS_KIND, H_INSTANCE_ID, H_TARGET_IP, H_TARGET_PORT, H_WORKLOAD_ID},
    ingress::{
        auth::ADX_AUTH_HEADER, error_response, replace_request_path, response_text, tls_required,
        AccessKind, Ingress, IngressExtension, IngressSecurity, ParsedDirectPath, PrepareOutcome,
        PreserveApplicationData, ProxyBody, ResponseHeaderMutations,
    },
};
use http::{header, Request, Response, StatusCode};
use hyper::body::Incoming;
use std::sync::Arc;

pub struct AgentExtension {
    api: Option<Arc<AgentApi>>,
    incarnation: String,
}

impl AgentExtension {
    pub fn new(api: Arc<AgentApi>) -> Self {
        Self {
            api: Some(api),
            incarnation: uuid::Uuid::new_v4().to_string(),
        }
    }

    pub fn instance_only() -> Self {
        Self {
            api: None,
            incarnation: uuid::Uuid::new_v4().to_string(),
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
        let Some(access) = AccessRequest::parse(request)
            .map_err(|error| agent_response::error_response(error, None))?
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
            "x-adx-affinity-revision",
            "x-adx-request-id",
        ] {
            request.headers_mut().remove(name);
        }
        if let Target::Instance(id) = &access.target {
            if request
                .headers()
                .contains_key(adx_agent_core::affinity::AFFINITY_HEADER)
            {
                return Err(response_text(
                    StatusCode::BAD_REQUEST,
                    "shared affinities require a service alias target",
                ));
            }
            request
                .headers_mut()
                .remove(adx_agent_core::affinity::AFFINITY_TTL_HEADER);
            if adx_agent_store::is_pool_environment(id) {
                return Err(response_text(
                    StatusCode::FORBIDDEN,
                    "shared member requires Affinity access",
                ));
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
        let prepared_affinity = api
            .prepare_affinity(request, &tenant, &self.incarnation, &access)
            .await
            .map_err(agent_response::affinity_error_response)?;
        request
            .headers_mut()
            .remove(adx_agent_core::affinity::AFFINITY_TTL_HEADER);
        if prepared_affinity {
            return Ok(PrepareOutcome::ForwardDirect {
                direct_override: None,
                retryable: true,
                response_headers: ResponseHeaderMutations::default(),
            });
        }
        if access.route.is_runtime() {
            // The selectors were consumed while parsing the request. Execd authenticates
            // with the token the Ingress injects, so the caller's credentials and
            // initialization parameters must not reach the Environment.
            for name in [
                "authorization",
                parameters::HEADER,
                adx_agent_core::target::BINDING_ID_HEADER,
            ] {
                request.headers_mut().remove(name);
            }
            return api
                .prepare_runtime_access(request, &tenant, access)
                .await
                .map_err(|error| agent_response::error_response(error, None));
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
        AgentApi::matches(path)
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
            .remove::<crate::affinity_access::PreparedAffinity>()
        {
            if let Some(api) = &self.api {
                return api.proxy_affinity(ingress, request, prepared).await;
            }
        }
        if request.headers().contains_key(header::UPGRADE) {
            if let Some(api) = &self.api {
                if let Some((selection, backend_uri)) = api.take_service_selection(&mut request) {
                    let (stream, selection) = match api
                        .service_access()
                        .connect_service(ingress, selection)
                        .await
                    {
                        Ok(connected) => connected,
                        Err(ServiceAccessError::Agent(error)) => {
                            return agent_response::error_response(error, None);
                        }
                        Err(ServiceAccessError::Ingress(error)) => {
                            return error_response(error);
                        }
                    };
                    ingress.set_request_environment(&request, selection.environment_id());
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
