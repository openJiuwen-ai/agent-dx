pub mod auth;
pub mod connector;
#[cfg(feature = "activity-client")]
pub mod coordinator_routes;
pub mod e2b_route;
mod e2b_signing;
pub mod environment_files;
mod environment_requests;
pub mod extension;
mod forward_observer;
mod http10_websocket;
pub mod http_pool;
mod listener;
pub mod path;
pub mod pool;
pub mod processing;
pub mod resolver;
pub mod reverse_proxy;
pub mod route_store;
#[cfg(feature = "etcd-watch")]
pub mod route_watch;
pub mod server;
#[cfg(feature = "activity-client")]
pub mod service;

pub use auth::{AuthError, IngressAuthenticator};
pub use connector::DataPlaneL4Connector;
pub use extension::{
    IngressExtension, PrepareOutcome, PreserveApplicationData, ResponseHeaderMutations,
};
pub use forward_observer::{ForwardEnd, ForwardObserver};
pub use http_pool::{BackendHttpPool, BackendHttpPoolConfig, BackendHttpPoolKey};
pub use listener::{ListenerConfig, ListenerRoute};
pub use path::ParsedDirectPath;
pub use pool::{H2ConnectionPool, H2PoolConfig};
pub use resolver::{AccessKind, IngressRouteResolver, ResolveError, RouteHandle};
pub use reverse_proxy::{parse_proxy_routes, ProxyRoute, ReverseProxyConfig};
pub use route_store::{RouteChange, RouteStore};
#[cfg(feature = "etcd-watch")]
pub use route_watch::RouteWatcher;
pub use server::{
    error_response, parse_static_routes, replace_request_path, response_text, tls_required,
    CommandWatchConfig, FrontendGuard, FrontendWork, Ingress, IngressOpenError, IngressSecurity,
    IngressStream, PinnedHttp, ProxyBody, StaticRoute,
};
#[cfg(feature = "activity-client")]
pub use service::{IngressReadiness, IngressService};

mod transfer;
