//! Node-local gRPC endpoints shared by external-process adapters.
//!
//! The deployment registers external audit collectors, monitor plugins and
//! credential providers by node-local endpoint: a Unix-domain socket path
//! (optionally `unix://`-prefixed) or a `host:port` authority (optionally
//! `http://`-prefixed). This revision authenticates neither side.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

/// One normalized node-local endpoint. Parsing performs no IO.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeEndpoint {
    Unix(Arc<PathBuf>),
    Tcp(String),
}

impl NodeEndpoint {
    /// Parse and validate one node-local endpoint string.
    pub fn parse(endpoint: &str) -> Result<Self, &'static str> {
        if let Some(path) = endpoint.strip_prefix("unix://") {
            if path.is_empty() {
                return Err("unix endpoint path is empty");
            }
            return Ok(Self::Unix(Arc::new(PathBuf::from(path))));
        }
        if endpoint.starts_with('/') {
            return Ok(Self::Unix(Arc::new(PathBuf::from(endpoint))));
        }
        let authority = endpoint.strip_prefix("http://").unwrap_or(endpoint);
        // A TCP authority needs an explicit port; anything else (bare name,
        // another scheme) is not a node-local endpoint.
        if authority.contains("://") {
            return Err("unsupported endpoint scheme");
        }
        let Some((_, port)) = authority.rsplit_once(':') else {
            return Err("tcp endpoint requires host:port");
        };
        if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err("tcp endpoint port must be numeric");
        }
        Ok(Self::Tcp(authority.into()))
    }

    /// Whether an endpoint string has the node-local shape. Registries
    /// reject unparseable endpoints at startup.
    pub fn shape_is_valid(endpoint: &str) -> bool {
        Self::parse(endpoint).is_ok()
    }

    /// Connect a channel over UDS or TCP with the given connect deadline.
    pub async fn connect(&self, timeout: Duration) -> Result<Channel, String> {
        match self {
            Self::Unix(path) => Endpoint::from_static("http://localhost")
                .connect_timeout(timeout)
                .connect_with_connector(service_fn({
                    let path = Arc::clone(path);
                    move |_: Uri| {
                        let path = Arc::clone(&path);
                        async move {
                            UnixStream::connect(&*path)
                                .await
                                .map(hyper_util::rt::TokioIo::new)
                        }
                    }
                }))
                .await
                .map_err(|error| error.to_string()),
            Self::Tcp(authority) => Channel::from_shared(format!("http://{authority}"))
                .map_err(|error| error.to_string())?
                .connect_timeout(timeout)
                .connect()
                .await
                .map_err(|error| error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_unix_and_tcp_shapes_and_rejects_other_schemes() {
        assert!(matches!(
            NodeEndpoint::parse("/run/egress/plugin.sock"),
            Ok(NodeEndpoint::Unix(_))
        ));
        assert!(matches!(
            NodeEndpoint::parse("unix:///run/egress/plugin.sock"),
            Ok(NodeEndpoint::Unix(_))
        ));
        assert_eq!(
            NodeEndpoint::parse("127.0.0.1:19004"),
            Ok(NodeEndpoint::Tcp("127.0.0.1:19004".into()))
        );
        assert_eq!(
            NodeEndpoint::parse("http://127.0.0.1:19004"),
            Ok(NodeEndpoint::Tcp("127.0.0.1:19004".into()))
        );
        for bad in [
            "",
            "unix://",
            "https://127.0.0.1:19004",
            "localhost",
            "127.0.0.1:",
            "127.0.0.1:port",
            "127.0.0.1:80/path",
        ] {
            assert!(NodeEndpoint::parse(bad).is_err(), "{bad:?}");
        }
    }
}
