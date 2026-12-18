use super::processing::ProcessingDeadline;
use crate::common::protocol::ConnectTarget;
use crate::common::route::{
    DataPlaneAuthMode, DataPlaneSecurityMode, EnvironmentStatus, RouteInfo,
};
use crate::ingress::e2b_route::E2bRouteConfig;
use crate::ingress::route_store::{RouteChange, RouteStore};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

// A committed create can precede delivery of its route delta. This grace only
// applies to cache misses; unrelated events never extend its deadline.
const ROUTE_ARRIVAL_WAIT: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AccessKind {
    Direct,
    Tunnel,
    PortForwarding,
    Ssh,
}

impl FromStr for AccessKind {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "direct" => Ok(Self::Direct),
            "tunnel" => Ok(Self::Tunnel),
            "port-forwarding" | "port_forwarding" | "portforwarding" => Ok(Self::PortForwarding),
            "ssh" => Ok(Self::Ssh),
            _ => Err(()),
        }
    }
}

impl AccessKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Tunnel => "tunnel",
            Self::PortForwarding => "port-forwarding",
            Self::Ssh => "ssh",
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ResolveError {
    #[error("route cache is not ready")]
    NotReady,
    #[error("environment route not found")]
    NotFound,
    #[error("environment instance is not connectable: code={code}, msg={msg}, err_code={err_code}, exit_code={exit_code}, type={kind}")]
    EnvironmentStatus {
        code: i32,
        msg: String,
        err_code: i32,
        exit_code: i32,
        kind: i32,
    },
    #[error("route does not contain a complete gateway endpoint")]
    MissingEndpoint,
    #[error("route point-get is temporarily unavailable: {0}")]
    Unavailable(String),
    #[error("environment readiness remains pending; business request was not forwarded")]
    Resuming,
    #[error("environment cannot resume: {0}")]
    ResumeRejected(String),
}

#[derive(Clone)]
pub struct IngressRouteResolver {
    resume_admission: Arc<tokio::sync::Semaphore>,
    demand: Option<Arc<dyn DemandResolver>>,
    store: Arc<RouteStore>,
    stream_only: bool,
    point_getter: Option<Arc<dyn RoutePointGetter>>,
}

#[derive(Debug, Clone)]
pub struct RouteHandle {
    /// Metadata-only handle: authenticate before asking the lifecycle owner to wake.
    pub needs_resume: bool,
    pub processing: Option<ProcessingDeadline>,
    pub access_kind: AccessKind,
    pub relay_address: String,
    pub tenant_id: String,
    pub tunnel_security_mode: DataPlaneSecurityMode,
    pub port_forward_auth_mode: DataPlaneAuthMode,
    pub private_service_ports: Vec<u16>,
    pub e2b: Option<E2bRouteConfig>,
    pub target: ConnectTarget,
}

#[derive(Debug, Error)]
pub enum PointGetError {
    #[error("route backend point-get failed: {0}")]
    Backend(String),
    #[error("coalesced etcd point-get failed")]
    CoalescedFailure,
}

#[async_trait]
pub trait RoutePointGetter: Send + Sync {
    async fn point_get(&self, instance_id: &str) -> Result<Option<RouteInfo>, PointGetError>;
}
#[async_trait]
pub trait DemandResolver: Send + Sync {
    async fn describe(
        &self,
        instance_id: &str,
        target_port: u16,
        access_kind: AccessKind,
        request_id: String,
    ) -> Result<RouteHandle, ResolveError>;
    async fn ensure_running(&self, route: &RouteHandle) -> Result<String, ResolveError>;
}

impl IngressRouteResolver {
    pub fn new(store: Arc<RouteStore>) -> Self {
        Self {
            resume_admission: Arc::new(tokio::sync::Semaphore::new(1024)),
            demand: None,
            store,
            stream_only: false,
            point_getter: None,
        }
    }

    pub fn stream_only(mut self) -> Self {
        self.stream_only = true;
        self
    }
    pub fn with_demand_resolver(mut self, demand: Arc<dyn DemandResolver>) -> Self {
        self.demand = Some(demand);
        self
    }
    pub async fn wake(&self, route: &RouteHandle) -> Result<RouteHandle, ResolveError> {
        let started = std::time::Instant::now();
        let mut ensure_running_ms = 0.0;
        let deadline = route.processing.clone().unwrap_or_default();
        deadline.waiting_resume();
        let _permit = self
            .resume_admission
            .try_acquire()
            .map_err(|_| ResolveError::Unavailable("resume wait queue is full".into()))?;
        let ready = tokio::time::timeout_at(deadline.at, async {
            let mut wake_route = route.clone();
            wake_route.processing = Some(deadline.clone());
            let runtime = self
                .demand
                .as_ref()
                .ok_or(ResolveError::NotFound)?
                .ensure_running(&wake_route)
                .await?;
            ensure_running_ms = started.elapsed().as_secs_f64() * 1_000.0;
            let mut changes = self.store.subscribe();
            loop {
                if !self.store.ready() {
                    return Err(ResolveError::NotReady);
                }
                if let Some(info) = self.store.get(&route.target.instance_id) {
                    if is_connectable(&info.environment_status) && info.environment_id == runtime {
                        let mut ready = self
                            .resolve(
                                &route.target.instance_id,
                                route.target.target_port,
                                route.access_kind,
                                route.target.request_id.clone(),
                            )
                            .await?;
                        ready.processing = Some(deadline.clone());
                        return Ok(ready);
                    }
                }
                match changes.recv().await {
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err(ResolveError::Unavailable(
                            "route subscription interrupted during resume".into(),
                        ))
                    }
                }
            }
        })
        .await
        .map_err(|_| ResolveError::Resuming)??;
        deadline.prepared();
        adx_observability::info!(
            event = "environment_ingress_wake_stages",
            environment_id = %route.target.instance_id,
            request_id = %route.target.request_id,
            ensure_running_ms,
            route_wait_ms = started.elapsed().as_secs_f64() * 1_000.0 - ensure_running_ms,
            total_ms = started.elapsed().as_secs_f64() * 1_000.0,
            "ingress wake stages completed"
        );
        Ok(ready)
    }

    pub fn with_point_getter(mut self, point_getter: Arc<dyn RoutePointGetter>) -> Self {
        self.point_getter = Some(point_getter);
        self
    }

    pub fn ready(&self) -> bool {
        self.store.ready()
    }

    pub fn cache_len(&self) -> usize {
        self.store.len()
    }

    pub fn watch_revision(&self) -> i64 {
        self.store.watch_revision()
    }

    pub fn watch_lag_seconds(&self) -> u64 {
        self.store.watch_lag_seconds()
    }

    pub fn point_get_total(&self) -> u64 {
        self.store.point_get_total()
    }

    pub fn subscribe_changes(&self) -> tokio::sync::broadcast::Receiver<RouteChange> {
        self.store.subscribe()
    }

    pub fn route_is_current(&self, handle: &RouteHandle) -> bool {
        self.current_route_revision(handle).is_some()
    }

    pub(super) fn current_route_revision(&self, handle: &RouteHandle) -> Option<u64> {
        let (route, revision) = self.store.get_with_revision(&handle.target.instance_id)?;
        (is_connectable(&route.environment_status)
            && route.tenant_id == handle.tenant_id
            && route.tunnel_security_mode == handle.tunnel_security_mode
            && route.port_forward_auth_mode(handle.target.target_port)
                == handle.port_forward_auth_mode
            && route.relay_address == handle.relay_address
            && route.environment_id == handle.target.workload_id
            && route.environment_ip.parse().ok() == Some(handle.target.target_ip)
            && route.e2b == handle.e2b
            && route.private_service_ports == handle.private_service_ports)
            .then_some(revision)
    }

    /// Wait for a replacement after Relay rejects an obsolete execution.
    /// Subscribe before re-reading; unrelated deltas never extend the budget.
    pub(super) async fn replacement(&self, old: &RouteHandle) -> Result<RouteHandle, ResolveError> {
        let mut changes = self.store.subscribe();
        let replacement = async {
            loop {
                if !self.store.ready() {
                    return Err(ResolveError::NotReady);
                }
                if !self.route_is_current(old) {
                    return self
                        .resolve(
                            &old.target.instance_id,
                            old.target.target_port,
                            old.access_kind,
                            old.target.request_id.clone(),
                        )
                        .await;
                }
                match changes.recv().await {
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err(ResolveError::Unavailable(
                            "route subscription closed".into(),
                        ));
                    }
                }
            }
        };
        let deadline = old.processing.as_ref().map_or_else(
            || tokio::time::Instant::now() + ROUTE_ARRIVAL_WAIT,
            |processing| {
                processing
                    .at
                    .min(tokio::time::Instant::now() + ROUTE_ARRIVAL_WAIT)
            },
        );
        let mut route = tokio::time::timeout_at(deadline, replacement)
            .await
            .map_err(|_| ResolveError::Unavailable("replacement route did not arrive".into()))??;
        route.processing = old.processing.clone();
        Ok(route)
    }

    async fn wait_for_route(
        &self,
        instance_id: &str,
        accept: impl Fn(&RouteInfo) -> bool,
    ) -> Result<RouteInfo, ResolveError> {
        // Subscribe before re-reading so a delta between the original miss and
        // subscription cannot be lost. A lagged receiver re-reads current state.
        let mut changes = self.store.subscribe();
        loop {
            if !self.store.ready() {
                return Err(ResolveError::NotReady);
            }
            if let Some(route) = self.store.get(instance_id).filter(&accept) {
                return Ok(route);
            }
            loop {
                match changes.recv().await {
                    Ok(change) if change.instance_id != instance_id => continue,
                    Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => break,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err(ResolveError::Unavailable(
                            "route subscription closed".into(),
                        ));
                    }
                }
            }
        }
    }

    pub(super) async fn resolve_pinned(
        &self,
        instance_id: &str,
        runtime: &str,
        port: u16,
        request_id: String,
    ) -> Result<RouteHandle, ResolveError> {
        let matches = |route: &RouteInfo| {
            route.environment_id == runtime
                && is_connectable(&route.environment_status)
                && !route.relay_address.is_empty()
                && route.environment_ip.parse::<std::net::IpAddr>().is_ok()
        };
        let route = match self.store.get(instance_id).filter(matches) {
            Some(route) if self.store.ready() => route,
            _ => self.wait_for_route(instance_id, matches).await?,
        };
        Self::handle(route, port, AccessKind::PortForwarding, request_id)
    }

    async fn subscribed_route(&self, instance_id: &str) -> Result<RouteInfo, ResolveError> {
        let arrival = self.wait_for_route(instance_id, |_| true);
        match tokio::time::timeout(ROUTE_ARRIVAL_WAIT, arrival).await {
            Ok(result) => result,
            Err(_) => Err(ResolveError::Unavailable(
                "route absent from synchronized cache".into(),
            )),
        }
    }

    pub async fn resolve(
        &self,
        instance_id: &str,
        target_port: u16,
        access_kind: AccessKind,
        request_id: impl Into<String>,
    ) -> Result<RouteHandle, ResolveError> {
        let request_id = request_id.into();
        if !self.store.ready() {
            return Err(ResolveError::NotReady);
        }
        let route = match self.store.get(instance_id) {
            Some(route) => route,
            None => match &self.point_getter {
                Some(point_getter) => point_getter
                    .point_get(instance_id)
                    .await
                    .map_err(|error| ResolveError::Unavailable(error.to_string()))?
                    .ok_or(ResolveError::NotFound)?,
                None if self.stream_only => match self.subscribed_route(instance_id).await {
                    Ok(route) => route,
                    Err(error) => match &self.demand {
                        Some(demand) => {
                            return demand
                                .describe(instance_id, target_port, access_kind, request_id)
                                .await
                        }
                        None => return Err(error),
                    },
                },
                None => return Err(ResolveError::NotFound),
            },
        };
        Self::handle(route, target_port, access_kind, request_id)
    }

    fn handle(
        route: RouteInfo,
        target_port: u16,
        access_kind: AccessKind,
        request_id: String,
    ) -> Result<RouteHandle, ResolveError> {
        if !is_connectable(&route.environment_status) {
            return Err(ResolveError::EnvironmentStatus {
                code: route.environment_status.code,
                msg: route.environment_status.msg.clone(),
                err_code: route.environment_status.err_code,
                exit_code: route.environment_status.exit_code,
                kind: route.environment_status.kind,
            });
        }
        if route.relay_address.is_empty() {
            return Err(ResolveError::MissingEndpoint);
        }
        let target = route
            .connect_target(target_port, request_id)
            .ok_or(ResolveError::MissingEndpoint)?;
        let port_forward_auth_mode = route.port_forward_auth_mode(target_port);
        Ok(RouteHandle {
            needs_resume: false,
            processing: None,
            access_kind,
            relay_address: route.relay_address,
            tenant_id: route.tenant_id,
            tunnel_security_mode: route.tunnel_security_mode,
            port_forward_auth_mode,
            private_service_ports: route.private_service_ports,
            e2b: route.e2b,
            target,
        })
    }
}

// The control-plane RUNNING status is the only connectable state. This module
// consumes that state and does not create a second lifecycle state machine.
fn is_connectable(status: &EnvironmentStatus) -> bool {
    status.code == 3
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::route::RouteInfo;

    fn route(status: i32) -> RouteInfo {
        RouteInfo {
            instance_id: "i".into(),
            environment_status: EnvironmentStatus {
                code: status,
                msg: "failed".into(),
                ..Default::default()
            },
            tenant_id: "tenant-a".into(),
            environment_id: "s".into(),
            relay_address: "relay:8443".into(),
            environment_ip: "10.88.0.2".into(),
            tunnel_security_mode: DataPlaneSecurityMode::Inherit,
            port_forward_security_mode: DataPlaneSecurityMode::Inherit,
            port_forward_routes: Vec::new(),
            private_service_ports: Vec::new(),
            e2b: None,
        }
    }

    struct NoLookup;

    #[async_trait]
    impl DemandResolver for NoLookup {
        async fn describe(
            &self,
            _: &str,
            _: u16,
            _: AccessKind,
            _: String,
        ) -> Result<RouteHandle, ResolveError> {
            panic!("pinned routing must not call GetEnvironment")
        }

        async fn ensure_running(&self, _: &RouteHandle) -> Result<String, ResolveError> {
            panic!("pinned routing must not wake the Environment")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn pinned_route_waits_past_normal_grace_for_the_exact_running_runtime() {
        let store = Arc::new(RouteStore::new());
        store.set_ready(true);
        let resolver = IngressRouteResolver::new(store.clone())
            .stream_only()
            .with_demand_resolver(Arc::new(NoLookup));
        let resolve = resolver.resolve_pinned("i", "s", 8080, "request".into());
        tokio::pin!(resolve);
        let mut old = route(3);
        old.environment_id = "old".into();
        for update in [None, Some(old), Some(route(5))] {
            if let Some(info) = update {
                store.put(info);
            }
            assert!(tokio::time::timeout(ROUTE_ARRIVAL_WAIT * 2, &mut resolve)
                .await
                .is_err());
        }
        store.put(route(3));
        let handle = tokio::time::timeout(Duration::from_secs(1), resolve)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(handle.target.workload_id, "s");
        assert_eq!(handle.target.request_id, "request");
        assert!(!handle.needs_resume);
        assert!(resolver.route_is_current(&handle));
    }

    #[tokio::test]
    async fn all_access_kinds_share_one_l4_target() {
        let store = Arc::new(RouteStore::new());
        store.put(route(3));
        store.set_ready(true);
        let resolver = IngressRouteResolver::new(store);
        for kind in [
            AccessKind::Direct,
            AccessKind::Tunnel,
            AccessKind::PortForwarding,
            AccessKind::Ssh,
        ] {
            let handle = resolver.resolve("i", 22, kind, "req").await.unwrap();
            assert_eq!(handle.target.socket_addr().port(), 22);
            assert_eq!(handle.access_kind, kind);
        }
    }

    #[tokio::test]
    async fn preserves_environment_status_error() {
        let store = Arc::new(RouteStore::new());
        store.put(route(5));
        store.set_ready(true);
        let resolver = IngressRouteResolver::new(store);
        assert!(matches!(
            resolver.resolve("i", 22, AccessKind::Ssh, "req").await,
            Err(ResolveError::EnvironmentStatus { code: 5, .. })
        ));
    }

    #[tokio::test]
    async fn service_exposure_change_invalidates_previous_route_handles() {
        let store = Arc::new(RouteStore::new());
        store.put(route(3));
        store.set_ready(true);
        let resolver = IngressRouteResolver::new(store.clone());
        let previous = resolver
            .resolve("i", 8081, AccessKind::PortForwarding, "old")
            .await
            .unwrap();
        let mut protected = route(3);
        protected.private_service_ports = vec![8081];
        store.put(protected);
        assert!(!resolver.route_is_current(&previous));
        let current = resolver
            .resolve("i", 8081, AccessKind::PortForwarding, "new")
            .await
            .unwrap();
        assert_eq!(current.private_service_ports, vec![8081]);
        assert!(resolver.route_is_current(&current));
    }

    #[tokio::test]
    async fn unchanged_route_refresh_keeps_the_previous_handle_current() {
        let store = Arc::new(RouteStore::new());
        store.put(route(3));
        store.set_ready(true);
        let resolver = IngressRouteResolver::new(store.clone());
        let previous = resolver
            .resolve("i", 22, AccessKind::Direct, "old")
            .await
            .unwrap();
        store.put(route(3));
        assert!(resolver.route_is_current(&previous));
    }
}
