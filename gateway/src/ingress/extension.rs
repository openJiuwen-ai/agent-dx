use super::path::ParsedDirectPath;
use super::server::{Ingress, IngressSecurity, ProxyBody};
use http::{header::HeaderName, HeaderMap, Request, Response};
use hyper::body::Incoming;

/// Set by extensions after consuming platform credentials and routing selectors.
/// The shared proxy then forwards the application's Authorization and raw query.
#[derive(Clone, Copy, Debug)]
pub struct PreserveApplicationData;

#[derive(Debug, Default)]
pub struct ResponseHeaderMutations {
    pub set: HeaderMap,
    pub remove: Vec<HeaderName>,
}

impl ResponseHeaderMutations {
    pub fn apply(&self, headers: &mut HeaderMap) {
        for (name, value) in &self.set {
            headers.insert(name, value.clone());
        }
        for name in &self.remove {
            headers.remove(name);
        }
    }
}

#[derive(Debug)]
pub enum PrepareOutcome {
    PassThrough,
    /// The extension selected the data-plane target and owns further routing.
    ForwardDirect {
        direct_override: Option<ParsedDirectPath>,
        retryable: bool,
        response_headers: ResponseHeaderMutations,
    },
}

#[async_trait::async_trait]
pub trait IngressExtension: Send + Sync {
    /// A dedicated application listener can omit core data and management routes.
    fn permits_native_routes(&self) -> bool {
        true
    }
    fn ready(&self) -> bool {
        true
    }

    async fn prepare_data(
        &self,
        _ingress: &Ingress,
        _request: &mut Request<Incoming>,
        _security: IngressSecurity,
    ) -> Result<PrepareOutcome, Response<ProxyBody>> {
        Ok(PrepareOutcome::PassThrough)
    }

    fn matches_route(&self, _path: &str) -> bool {
        false
    }

    async fn handle_route(
        &self,
        ingress: &Ingress,
        request: Request<Incoming>,
        security: IngressSecurity,
    ) -> Response<ProxyBody>;

    async fn proxy_managed_direct(
        &self,
        ingress: &Ingress,
        request: Request<Incoming>,
        security: IngressSecurity,
    ) -> Response<ProxyBody> {
        ingress
            .proxy_direct_attempt(request, security)
            .await
            .unwrap_or_else(|(response, _)| response)
    }
}
