//! Internal RPC transport. Network mode trusts deployment-isolated callers;
//! it never authenticates the declared component identity cryptographically.
use adx_protocol::auth::Principal;
use tokio::net::TcpListener;
use tonic::{
    service::{interceptor::InterceptedService, Interceptor},
    transport::{server::TcpIncoming, Channel, ClientTlsConfig, Endpoint},
    Request, Status,
};

pub use adx_protocol::auth::SecurityMode;

/// Enable TCP_NODELAY on pre-bound RPC listeners before Tonic serves the sockets.
pub fn server_tcp_incoming(listener: TcpListener) -> std::io::Result<TcpIncoming> {
    TcpIncoming::from_listener(listener, true, None).map_err(std::io::Error::other)
}

#[derive(Clone, Default)]
pub struct Caller(Option<Principal>);
impl Interceptor for Caller {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        // Generated clients run interceptors when polled, inside the caller's
        // RPC span. Refresh metadata that may predate that span's creation.
        adx_observability::trace::inject_metadata(request.metadata_mut());
        if let Some(principal) = &self.0 {
            let role = match principal {
                Principal::Coordinator => "coordinator",
                Principal::ApiServer => "apiserver",
                Principal::ScalingController => "scaling-controller",
                Principal::Ingress => "ingress",
                Principal::Node(id) => {
                    request.metadata_mut().insert_bin(
                        "adx-node-id-bin",
                        tonic::metadata::MetadataValue::from_bytes(id.as_bytes()),
                    );
                    "node"
                }
            };
            request.metadata_mut().insert(
                "adx-component",
                role.parse()
                    .map_err(|_| Status::internal("invalid component identity"))?,
            );
        }
        Ok(request)
    }
}
pub type RpcChannel = InterceptedService<Channel, Caller>;

#[derive(Clone)]
pub struct RpcClient {
    tls: Option<ClientTlsConfig>,
    caller: Caller,
}
impl RpcClient {
    /// mTLS client that also carries the local principal identity in metadata.
    pub fn tls(tls: ClientTlsConfig, principal: Principal) -> Self {
        Self {
            tls: Some(tls),
            caller: Caller(Some(principal)),
        }
    }
    pub fn network(principal: Principal) -> Self {
        Self {
            tls: None,
            caller: Caller(Some(principal)),
        }
    }
    /// Whether this client authenticates and encrypts its connections with mTLS.
    pub fn is_encrypted(&self) -> bool {
        self.tls.is_some()
    }
    pub fn endpoint(&self, address: &str) -> Result<Endpoint, std::io::Error> {
        let scheme = if self.tls.is_some() { "https" } else { "http" };
        let address = if address.contains("://") {
            address.to_owned()
        } else {
            format!("{scheme}://{address}")
        };
        let uri: http::Uri = address.parse().map_err(std::io::Error::other)?;
        if uri.scheme_str() != Some(scheme)
            || uri.authority().is_none_or(|a| a.as_str().contains('@'))
            || uri
                .path_and_query()
                .is_some_and(|p| !matches!(p.as_str(), "" | "/"))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "internal RPC endpoint does not match configured security mode",
            ));
        }
        let endpoint = Endpoint::from_shared(address).map_err(std::io::Error::other)?;
        Ok(match &self.tls {
            Some(tls) => endpoint
                .tls_config(tls.clone())
                .map_err(std::io::Error::other)?,
            None => endpoint,
        })
    }
    pub fn wrap(&self, channel: Channel) -> RpcChannel {
        InterceptedService::new(channel, self.caller.clone())
    }
}

/// Wrap an mTLS channel and inject the local principal into every request.
pub fn authenticated_channel(channel: Channel, principal: Principal) -> RpcChannel {
    InterceptedService::new(channel, Caller(Some(principal)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpStream;
    use tokio_stream::StreamExt;

    #[tokio::test]
    async fn accepted_rpc_socket_has_nodelay_enabled() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut incoming = server_tcp_incoming(listener).unwrap();
        let _client = TcpStream::connect(address).await.unwrap();
        let server = incoming.next().await.unwrap().unwrap();
        assert!(server.nodelay().unwrap());
    }

    #[test]
    fn network_mode_requires_http_without_silent_downgrade() {
        let client = RpcClient::network(Principal::ApiServer);
        assert!(client.endpoint("127.0.0.1:19000").is_ok());
        assert!(client.endpoint("http://localhost:19000").is_ok());
        for address in [
            "https://localhost:19000",
            "http://user@localhost:19000",
            "http://localhost/path",
        ] {
            assert!(client.endpoint(address).is_err());
        }
    }
    #[test]
    fn secure_mode_rejects_plaintext_endpoint() {
        let client = RpcClient::tls(ClientTlsConfig::new(), Principal::ApiServer);
        assert!(client.endpoint("http://localhost:19000").is_err());
    }
    #[test]
    fn network_caller_keeps_node_identity() {
        let request = Caller(Some(Principal::Node("worker-1".into())))
            .call(Request::new(()))
            .unwrap();
        assert_eq!(
            adx_protocol::auth::Peers::network()
                .authenticate(&request)
                .unwrap(),
            Principal::Node("worker-1".into())
        );
    }
    #[test]
    fn mtls_caller_carries_declared_identity() {
        let client = RpcClient::tls(ClientTlsConfig::new(), Principal::Node("worker-1".into()));
        let request = client.caller.clone().call(Request::new(())).unwrap();
        assert_eq!(
            adx_protocol::auth::Peers::ca_only()
                .authenticate(&request)
                .unwrap(),
            Principal::Node("worker-1".into())
        );
    }
}
