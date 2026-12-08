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
}

impl AgentExtension {
    pub fn new(api: Arc<AgentApi>) -> Self {
        Self { api: Some(api) }
    }

    pub fn instance_only() -> Self {
        Self { api: None }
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
            "x-adx-pool-operator",
            "x-adx-tenant",
            "x-adx-template",
            "x-adx-pool",
            "x-adx-session-id",
            "x-adx-runtime-id",
            "x-adx-admission-id",
            "x-adx-version",
            "x-adx-admission-capability",
        ] {
            request.headers_mut().remove(name);
        }
        if let Target::Instance(id) = &access.target {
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
        let result = api.prepare_data(request, &tenant, access).await;
        let mut response_headers = ResponseHeaderMutations::default();
        if let Some(id) = request
            .extensions()
            .get::<crate::agent_access::PoolRequestId>()
        {
            response_headers.set.insert("x-request-id", id.0.clone());
        }
        if let Err(error) = result {
            let mut response = agent_response::error_response(error, None);
            response.headers_mut().extend(response_headers.set);
            return Err(response);
        }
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
    fn allows_native_environment(&self, id: &str) -> bool {
        !id.starts_with(adx_agent_core::service_pool::MEMBER_ENV_PREFIX)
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
