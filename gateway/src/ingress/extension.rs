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
    /// Deployment-specific managed targets can require a trusted forwarding path.
    fn allows_native_environment(&self, _environment_id: &str) -> bool {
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

/// An extension can retain a request-scoped resource until both the HTTP
/// response body and any upgraded tunnel have finished with it.
#[derive(Clone)]
pub struct ForwardLifetime(std::sync::Arc<dyn Send + Sync>);
impl ForwardLifetime {
    pub fn new(resource: impl Send + Sync + 'static) -> Self {
        Self(std::sync::Arc::new(resource))
    }
    pub(super) fn attach(self, response: Response<ProxyBody>) -> Response<ProxyBody> {
        use http_body_util::BodyExt;
        response.map(move |body| {
            HeldBody {
                body,
                resource: Some(self.0),
            }
            .boxed_unsync()
        })
    }
}
struct HeldBody {
    body: ProxyBody,
    resource: Option<std::sync::Arc<dyn Send + Sync>>,
}
impl hyper::body::Body for HeldBody {
    type Data = bytes::Bytes;
    type Error = <ProxyBody as hyper::body::Body>::Error;
    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let frame = std::pin::Pin::new(&mut self.body).poll_frame(cx);
        if self.body.is_end_stream() || matches!(frame, std::task::Poll::Ready(None | Some(Err(_))))
        {
            self.resource.take();
        }
        frame
    }
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    #[tokio::test]
    async fn forwarding_lifetime_survives_response_headers_and_upgraded_tunnel() {
        let (done, mut finished) = tokio::sync::oneshot::channel::<()>();
        let guard = ForwardLifetime::new(done);
        let tunnel = guard.clone();
        let body = Full::new(Bytes::from_static(b"reply"))
            .map_err(|never| match never {})
            .boxed_unsync();
        let response = guard.attach(Response::new(body));
        assert!(matches!(
            finished.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            Bytes::from_static(b"reply")
        );
        assert!(matches!(
            finished.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        drop(tunnel);
        assert!(finished.await.is_err());
    }
}
