//! `[hixl]`: the HIXL transport for buffered OwnerFs remote file operations.
//!
//! The section is parsed with the rest of the file and validated once every
//! other setting is merged, because its checks need the role, the enabled
//! filesystems, the data mode and the TLS material.

use super::{
    AuthMode, DataMode, MAX_OWNERFS_HIXL_READ_GROUP_BYTES, MAX_OWNERFS_HIXL_WINDOWS_PER_HOME, Role,
    invalid,
};
use afs_error::Result;
use afs_transport::hixl::{
    FabricMemOptions, FabricMemUnfold, GroupHostBudget, MAX_DIRECT_REGISTRATIONS,
    MAX_READER_ASYNC_DEPTH, WINDOW_BYTES,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};

/// How the peer-side HIXL runtime moves bytes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HixlTransport {
    #[default]
    Roce,
    /// Select one fixed direct mode at startup; never authorize extra memory.
    Auto,
    Hccs,
    UbCtp,
}

/// Local preference among available Device UB CTP links.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HixlLinkPriority {
    #[serde(rename = "PEER2NET")]
    Peer2Net,
    #[serde(rename = "PEER2PEER")]
    Peer2Peer,
}

/// One HIXL lane's device identity and administrator-managed endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HixlDeviceConfig {
    pub device_id: i32,
    #[serde(default, deserialize_with = "explicit_engine_id")]
    pub engine_id: String,
    /// Optional listener override for classic HIXL; unsupported for FabricMem or UB CTP.
    /// If unset on a RoCE or HCCS relay lane, the port is derived from its engine port.
    pub device_listen_port: Option<u16>,
}

fn explicit_engine_id<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<String, D::Error> {
    let value = String::deserialize(input)?;
    if value.is_empty() {
        return Err(serde::de::Error::custom(
            "engine_id must not be empty when specified",
        ));
    }
    Ok(value)
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HixlFabricMemUnfold {
    Aicpu,
    Host,
}

/// Fixed Host-memory pools and the administrator-managed HIXL device set.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HixlConfig {
    pub transport: HixlTransport,
    pub link_priority: Option<HixlLinkPriority>,
    /// Local lanes in configured order; an empty list disables the Auto candidate.
    pub devices: Vec<HixlDeviceConfig>,
    /// Address reachable by peers when a device does not override its engine ID.
    pub engine_ip: Option<IpAddr>,
    /// First engine port; each device adds its local device ID.
    pub engine_base_port: u16,
    pub receive_slots: usize,
    /// Maximum in-flight direct Reader submissions per lane; zero keeps reads synchronous.
    pub reader_async_depth: usize,
    /// Export slots per configured session, multiplied per device lane.
    pub export_slots_per_session: usize,
    /// Relay through device memory instead of registering Host slots directly.
    pub buffer_pool: bool,
    /// Use Host Fabric windows over HCCS, without a Device relay pool.
    pub fabric_mem: bool,
    pub fabric_mem_unfold: Option<HixlFabricMemUnfold>,
    pub fabric_mem_task_streams: Option<u16>,
    pub fabric_mem_max_capacity_tb: Option<u16>,
    pub fabric_mem_start_address_tb: Option<u16>,
    pub fabric_mem_max_transfer_count_per_batch: Option<u16>,
    pub buffer_pool_count: usize,
    pub buffer_pool_size_mib: usize,
    /// Total Host window pool budget across all HIXL lanes on this Node.
    pub node_host_pool_budget_bytes: u64,
    /// Target upper bound for one OwnerFs read-ahead window. The negotiated
    /// capacity is `min(4 MiB, advertised Home slot size) * shared slots`,
    /// so a smaller Home window shortens prepares below this value. Defaults to
    /// 32 MiB, eight 4 MiB windows, so the next prepare overlaps the current
    /// one; the comparison is recorded in the deployment guide.
    pub ownerfs_read_group_bytes: usize,
    /// Process budget for cached and prefetching OwnerFs windows and resident
    /// directory batches. Defaults to 1 GiB, which holds thirty-two 32 MiB
    /// batches, so several directories can be read concurrently.
    pub ownerfs_read_group_host_budget_bytes: u64,
    /// Enable cross-request caching only for immutable, long-lived read grants.
    pub ownerfs_snapshot_reads: bool,
    /// Nodes explicitly trusted to share this runtime's HIXL slots.
    pub trusted_peers: Vec<String>,
    /// Total in-flight OwnerFs read and buffered write windows per Home across
    /// all lanes. Defaults to 8 and sizes each lane's export pool.
    pub ownerfs_sessions_per_home: usize,
}

/// Maximum number of receive or total export slots on a lane.
pub(crate) const MAX_OWNERFS_HIXL_SLOTS_PER_POOL: usize =
    afs_transport::hixl::MAX_HOST_SLOTS_PER_POOL;

/// Maximum number of control sessions a Home accepts per peer.
#[cfg(feature = "ownerfs")]
pub(crate) const MAX_OWNERFS_HIXL_SESSIONS_PER_HOME: usize = 32;

impl Default for HixlConfig {
    fn default() -> Self {
        let budget = GroupHostBudget::default();
        Self {
            transport: HixlTransport::Roce,
            link_priority: None,
            devices: Vec::new(),
            engine_ip: None,
            engine_base_port: 20_000,
            receive_slots: afs_transport::hixl::DEFAULT_RECEIVE_SLOTS,
            reader_async_depth: 0,
            export_slots_per_session: 32,
            buffer_pool: false,
            fabric_mem: false,
            fabric_mem_unfold: None,
            fabric_mem_task_streams: None,
            fabric_mem_max_capacity_tb: None,
            fabric_mem_start_address_tb: None,
            fabric_mem_max_transfer_count_per_batch: None,
            buffer_pool_count: 4,
            buffer_pool_size_mib: 8,
            node_host_pool_budget_bytes: budget.host_bytes,
            ownerfs_read_group_bytes: 32 * 1024 * 1024,
            ownerfs_read_group_host_budget_bytes: 1024 * 1024 * 1024,
            ownerfs_snapshot_reads: false,
            trusted_peers: Vec::new(),
            ownerfs_sessions_per_home: 8,
        }
    }
}

/// Deployment facts that decide whether a Node may enable HIXL.
#[derive(Clone, Copy)]
struct HixlDeployment {
    ownerfs: bool,
    dfs: bool,
    data_mode: DataMode,
    mutual_tls: bool,
    bound_peers: bool,
}

fn derived_listener(endpoint: SocketAddr) -> u16 {
    const SHIFT: u16 = 10_000;
    let port = endpoint.port();
    match port.checked_add(SHIFT) {
        Some(shifted) => shifted,
        None => port - SHIFT,
    }
}

impl HixlConfig {
    /// Classic transports persist their derived port in the resolved config. For
    /// auto the port is only a RoCE candidate; UB CTP must never advertise it.
    pub(crate) fn listener_candidate(&self, device: &HixlDeviceConfig) -> Option<u16> {
        if self.transport == HixlTransport::Auto && !self.fabric_mem {
            return device
                .engine_id
                .parse::<SocketAddr>()
                .ok()
                .map(derived_listener);
        }
        device.device_listen_port
    }

    fn uses_device_listener(&self) -> bool {
        !self.fabric_mem && self.transport != HixlTransport::UbCtp
    }

    pub(crate) fn enabled(&self, mode: DataMode, ownerfs: bool) -> bool {
        ownerfs && matches!(mode, DataMode::Auto | DataMode::Hixl) && !self.devices.is_empty()
    }

    /// Resolve endpoints once so startup, peer negotiation and health use identical values.
    /// Disabled HIXL may retain lanes whose engine address cannot be inferred.
    pub(super) fn resolve_endpoints(
        &mut self,
        advertised: Option<&str>,
        grpc_listen: SocketAddr,
        enabled: bool,
    ) -> Result<()> {
        if self.engine_base_port == 0 {
            return Err(invalid("hixl.engine_base_port must be nonzero"));
        }
        let uses_listener = self.uses_device_listener() && self.transport != HixlTransport::Auto;
        for device in &mut self.devices {
            if device.engine_id.is_empty() {
                let ip = match (self.engine_ip, advertised) {
                    (Some(ip), _) => Some(ip),
                    (None, None) => Some(grpc_listen.ip()),
                    (None, Some(address)) => address
                        .parse::<axum::http::Uri>()
                        .ok()
                        .filter(|uri| matches!(uri.scheme_str(), Some("http" | "https")))
                        .and_then(|uri| {
                            uri.host()?.trim_matches(['[', ']']).parse::<IpAddr>().ok()
                        }),
                };
                let id = u16::try_from(device.device_id)
                    .map_err(|_| invalid("HIXL device_id must fit an engine port offset"))?;
                let port = self
                    .engine_base_port
                    .checked_add(id)
                    .ok_or_else(|| invalid("hixl.engine_base_port + device_id exceeds 65535"))?;
                let ip = match ip {
                    Some(ip) if !ip.is_unspecified() => ip,
                    _ if !enabled && self.engine_ip.is_none() => continue,
                    None => {
                        return Err(invalid(
                            "set hixl.engine_ip when advertise_endpoint does not contain a literal IP",
                        ));
                    }
                    Some(_) => {
                        return Err(invalid(
                            "set hixl.engine_ip to a reachable address when the node listens on a wildcard",
                        ));
                    }
                };
                device.engine_id = SocketAddr::new(ip, port).to_string();
            }
            if uses_listener && device.device_listen_port.is_none() {
                let endpoint = device
                    .engine_id
                    .parse::<SocketAddr>()
                    .map_err(|_| invalid("hixl device engine_id must be an explicit IP:port"))?;
                device.device_listen_port = Some(derived_listener(endpoint));
            }
        }
        Ok(())
    }

    /// Keep room for a full read group while retaining another snapshot group.
    pub(crate) fn reader_shared_slots(&self) -> bool {
        self.ownerfs_snapshot_reads
            && !self.fabric_mem
            && self.receive_slots / 2 >= self.ownerfs_read_group_bytes.div_ceil(WINDOW_BYTES)
    }

    /// A second window is useful only if both windows fit in the cache budget.
    pub(crate) fn read_group_max_inflight(&self) -> usize {
        if u64::try_from(self.ownerfs_read_group_bytes)
            .is_ok_and(|bytes| bytes <= self.ownerfs_read_group_host_budget_bytes / 2)
        {
            2
        } else {
            1
        }
    }

    fn checked_host_pool_slots(&self) -> Result<usize> {
        if !(1..=MAX_OWNERFS_HIXL_WINDOWS_PER_HOME).contains(&self.ownerfs_sessions_per_home) {
            return Err(invalid(format!(
                "hixl.ownerfs_sessions_per_home must be 1..={MAX_OWNERFS_HIXL_WINDOWS_PER_HOME}"
            )));
        }
        if !(1..=MAX_OWNERFS_HIXL_SLOTS_PER_POOL).contains(&self.receive_slots) {
            return Err(invalid(format!(
                "hixl.receive_slots must be in 1..={MAX_OWNERFS_HIXL_SLOTS_PER_POOL} per lane (got {})",
                self.receive_slots
            )));
        }
        if self.reader_async_depth > MAX_READER_ASYNC_DEPTH.min(self.receive_slots) {
            return Err(invalid(format!(
                "hixl.reader_async_depth must be in 0..={MAX_READER_ASYNC_DEPTH} and not exceed receive_slots"
            )));
        }
        if self.reader_async_depth != 0
            && (self.buffer_pool || (self.transport == HixlTransport::Hccs && !self.fabric_mem))
        {
            return Err(invalid(
                "hixl.reader_async_depth requires direct RoCE, UB CTP or HCCS FabricMem",
            ));
        }
        let export_slots = self
            .export_slots_per_session
            .checked_mul(self.ownerfs_sessions_per_home)
            .filter(|slots| (1..=MAX_OWNERFS_HIXL_SLOTS_PER_POOL).contains(slots))
            .ok_or_else(|| invalid(format!(
                "hixl.export_slots_per_session ({}) times ownerfs_sessions_per_home ({}) must be in 1..={MAX_OWNERFS_HIXL_SLOTS_PER_POOL} per lane",
                self.export_slots_per_session, self.ownerfs_sessions_per_home
            )))?;
        if !self.fabric_mem
            && !self.buffer_pool
            && self.receive_slots + export_slots > MAX_DIRECT_REGISTRATIONS
        {
            return Err(invalid(format!(
                "HIXL direct Host pool exceeds {MAX_DIRECT_REGISTRATIONS} SDK registrations per lane"
            )));
        }
        Ok(export_slots)
    }

    fn validate(&self, role: Role, deployment: HixlDeployment) -> Result<()> {
        self.fabric_mem_options()
            .validate(self.fabric_mem)
            .map_err(invalid)?;
        let HixlDeployment {
            ownerfs,
            dfs,
            data_mode,
            mutual_tls,
            bound_peers,
        } = deployment;
        if self.transport == HixlTransport::Auto
            && (!matches!(data_mode, DataMode::Auto | DataMode::Hixl) || self.buffer_pool)
        {
            return Err(invalid(
                "hixl.transport = auto requires data_mode = auto or hixl and buffer_pool = false; select a relay explicitly",
            ));
        }
        if self.transport == HixlTransport::UbCtp {
            if !matches!(data_mode, DataMode::Auto | DataMode::Hixl)
                || self.buffer_pool
                || self.fabric_mem
            {
                return Err(invalid(
                    "ub-ctp requires data_mode = auto or hixl, buffer_pool = false and fabric_mem = false",
                ));
            }
        } else if self.link_priority.is_some() {
            return Err(invalid("hixl.link_priority requires transport = ub-ctp"));
        }
        if self.fabric_mem
            && (!matches!(self.transport, HixlTransport::Hccs | HixlTransport::Auto)
                || self.buffer_pool)
        {
            return Err(invalid(
                "hixl.fabric_mem requires transport = hccs or auto and buffer_pool = false",
            ));
        }
        if self.transport == HixlTransport::Hccs && !self.fabric_mem && !self.buffer_pool {
            return Err(invalid(
                "HIXL transport hccs requires either fabric_mem or buffer_pool",
            ));
        }
        let lanes = self.devices.len();
        let buffer_pool_bytes = self
            .buffer_pool_count
            .checked_mul(self.buffer_pool_size_mib)
            .and_then(|mib| mib.checked_mul(2))
            .and_then(|pools| pools.checked_mul(1024 * 1024));
        if self.buffer_pool_count == 0
            || self.buffer_pool_count > 64
            || self.buffer_pool_size_mib == 0
            || self.buffer_pool_size_mib > 64
            || buffer_pool_bytes.is_none_or(|bytes| bytes > 512 * 1024 * 1024)
        {
            return Err(invalid(
                "HIXL requires 1..=64 HBM buffer-pool count and size, <=512 MiB HBM per lane",
            ));
        }
        let enabled = self.enabled(data_mode, ownerfs);
        self.validate_device_set(enabled)?;
        self.group_host_budget()
            .validate(&self.runtime_options_per_device()?)
            .map_err(|error| invalid(error.to_string()))?;

        if !enabled && data_mode != DataMode::Hixl {
            return Ok(());
        }
        if role != Role::Node || !ownerfs {
            return Err(invalid("data_mode = hixl requires Node OwnerFs"));
        }
        if data_mode == DataMode::Hixl && dfs {
            return Err(invalid("data_mode = hixl is unsupported for DFS"));
        }
        if data_mode == DataMode::Hixl && !cfg!(feature = "ownerfs") {
            return Err(invalid("HIXL requires an OwnerFs build"));
        }
        if lanes == 0 {
            return Err(Self::missing_devices());
        }
        if self.ownerfs_sessions_per_home < lanes {
            return Err(invalid(format!(
                "hixl.ownerfs_sessions_per_home must be at least the configured device count ({lanes}) when HIXL is enabled"
            )));
        }
        self.validate_ownerfs()?;
        if !mutual_tls || !bound_peers {
            return Err(invalid(
                "HIXL requires encrypted mTLS and a non-empty cluster_nodes list",
            ));
        }
        if data_mode == DataMode::Hixl && !cfg!(feature = "hixl") {
            return Err(invalid("required HIXL feature is not compiled in"));
        }
        Ok(())
    }

    /// OwnerFs windows are bounded by both local slot pools: one prepare
    /// exports at most one window per remote export slot, and one native batch
    /// READ occupies one receive slot per window. Pooled sessions of one Home
    /// can each hold a window at once, so they split the export pool.
    fn validate_ownerfs(&self) -> Result<()> {
        let slot_capacity = self
            .receive_slots
            .min(self.export_slots_per_session)
            .checked_mul(WINDOW_BYTES);
        if self.ownerfs_read_group_bytes < WINDOW_BYTES
            || self.ownerfs_read_group_bytes > MAX_OWNERFS_HIXL_READ_GROUP_BYTES
            || !self.ownerfs_read_group_bytes.is_multiple_of(WINDOW_BYTES)
            || slot_capacity.is_none_or(|capacity| self.ownerfs_read_group_bytes > capacity)
            || u64::try_from(self.ownerfs_read_group_bytes)
                .ok()
                .is_none_or(|bytes| self.ownerfs_read_group_host_budget_bytes < bytes)
        {
            return Err(invalid(
                "hixl.ownerfs_read_group_bytes must be a multiple of 4 MiB up to 128 MiB, fit both slot pools and be covered by ownerfs_read_group_host_budget_bytes",
            ));
        }
        Ok(())
    }

    pub(crate) fn missing_devices() -> afs_error::Error {
        invalid("enabled HIXL requires at least one entry in hixl.devices")
    }

    fn validate_device_set(&self, enabled: bool) -> Result<()> {
        const MAX_HIXL_DEVICES: usize = 16;

        let device_count = self.devices.len();
        if device_count > MAX_HIXL_DEVICES {
            return Err(invalid(format!(
                "hixl supports at most {MAX_HIXL_DEVICES} devices"
            )));
        }
        let multiple_devices = device_count > 1;
        let mut device_ids = HashSet::with_capacity(device_count);
        let mut engine_ids = HashSet::with_capacity(device_count);
        let mut listener_ports = HashSet::with_capacity(device_count);
        for (index, device) in self.devices.iter().enumerate() {
            if device.device_id < 0 {
                return Err(invalid(format!(
                    "hixl device at index {index} must have device_id >= 0"
                )));
            }
            if !device_ids.insert(device.device_id) {
                return Err(invalid(format!(
                    "hixl device_id {} is configured more than once",
                    device.device_id
                )));
            }

            if self.transport == HixlTransport::Auto && device.device_listen_port.is_some() {
                return Err(invalid(
                    "hixl.transport = auto does not allow an explicit device_listen_port",
                ));
            }
            if device.device_listen_port == Some(0) {
                return Err(invalid(format!(
                    "hixl device at index {index} listener port must be in 1..=65535"
                )));
            }
            if self.transport == HixlTransport::UbCtp && device.device_listen_port.is_some() {
                return Err(invalid("UB CTP does not support device_listen_port"));
            }
            if self.fabric_mem && device.device_listen_port.is_some() {
                return Err(invalid(
                    "HIXL FabricMem does not support device_listen_port",
                ));
            }
            let unresolved = !enabled && device.engine_id.is_empty();
            let listener = self.listener_candidate(device);
            if !unresolved && multiple_devices && self.uses_device_listener() && listener.is_none()
            {
                return Err(invalid(
                    "device_listen_port must be set for every device in a multi-device config",
                ));
            }
            if let Some(port) = listener
                && !listener_ports.insert(port)
            {
                return Err(invalid(format!(
                    "hixl device_listen_port {port} is configured more than once"
                )));
            }

            if unresolved {
                continue;
            }
            let endpoint: SocketAddr = device.engine_id.parse().map_err(|_| {
                invalid(format!(
                    "hixl device at index {index} engine_id must be an explicit IP:port"
                ))
            })?;
            if endpoint.port() == 0
                || endpoint.ip().is_unspecified()
                || endpoint.ip().is_multicast()
                || matches!(endpoint.ip(), std::net::IpAddr::V4(address) if address.is_broadcast())
            {
                return Err(invalid(format!(
                    "hixl device at index {index} engine_id must be a non-zero unicast IP:port"
                )));
            }
            if !engine_ids.insert(endpoint) {
                return Err(invalid(format!(
                    "hixl engine_id {} is configured more than once",
                    device.engine_id
                )));
            }
        }
        if engine_ids
            .iter()
            .any(|engine| listener_ports.contains(&engine.port()))
        {
            return Err(invalid(
                "hixl device_listen_port conflicts with a configured engine port",
            ));
        }
        Ok(())
    }

    fn fabric_mem_options(&self) -> FabricMemOptions {
        FabricMemOptions {
            unfold: self.fabric_mem_unfold.map(|unfold| match unfold {
                HixlFabricMemUnfold::Aicpu => FabricMemUnfold::Aicpu,
                HixlFabricMemUnfold::Host => FabricMemUnfold::Host,
            }),
            task_streams: self.fabric_mem_task_streams,
            max_capacity_tb: self.fabric_mem_max_capacity_tb,
            start_address_tb: self.fabric_mem_start_address_tb,
            max_transfer_count_per_batch: self.fabric_mem_max_transfer_count_per_batch,
        }
    }

    fn runtime_options_for_device(
        &self,
        device: &HixlDeviceConfig,
        export_slots: usize,
    ) -> afs_transport::hixl::RuntimeOptions {
        afs_transport::hixl::RuntimeOptions {
            device_id: device.device_id,
            engine_id: device.engine_id.clone(),
            device_listen_port: self.listener_candidate(device),
            receive_slots: self.receive_slots,
            reader_async_depth: self.reader_async_depth,
            reader_shared_slots: self.reader_shared_slots(),
            export_slots,
            transport: match self.transport {
                HixlTransport::Roce => afs_transport::hixl::ReadTransport::Roce,
                HixlTransport::UbCtp => afs_transport::hixl::ReadTransport::UbCtp,
                // Until mixed endpoint registration and both data paths are qualified,
                // Fabric permission selects the existing same-domain contract only.
                HixlTransport::Auto | HixlTransport::Hccs if self.fabric_mem => {
                    afs_transport::hixl::ReadTransport::HccsFabric
                }
                HixlTransport::Auto => afs_transport::hixl::ReadTransport::AutoDirect,
                HixlTransport::Hccs => afs_transport::hixl::ReadTransport::Hccs,
            },
            link_priority: self.link_priority.map(|priority| match priority {
                HixlLinkPriority::Peer2Net => afs_transport::hixl::LinkPriority::Peer2Net,
                HixlLinkPriority::Peer2Peer => afs_transport::hixl::LinkPriority::Peer2Peer,
            }),
            fabric_mem_options: self.fabric_mem_options(),
            buffer_pool: self.buffer_pool,
            buffer_pool_count: self.buffer_pool_count,
            buffer_pool_size_mib: self.buffer_pool_size_mib,
        }
    }

    pub fn group_host_budget(&self) -> GroupHostBudget {
        GroupHostBudget {
            host_bytes: self.node_host_pool_budget_bytes,
        }
    }

    /// Builds one runtime configuration per device lane.
    ///
    /// Returns an error if the session count or either Host pool slot count is out of range.
    pub fn runtime_options_per_device(&self) -> Result<Vec<afs_transport::hixl::RuntimeOptions>> {
        let total = self.checked_host_pool_slots()?;
        Ok(self
            .devices
            .iter()
            .map(|device| self.runtime_options_for_device(device, total))
            .collect())
    }
}

/// Checks the `[hixl]` table against the merged configuration.
pub(super) fn validate(role: Role, cfg: &super::Config) -> Result<()> {
    cfg.hixl.validate(
        role,
        HixlDeployment {
            ownerfs: cfg.ownerfs,
            dfs: cfg.dfs,
            data_mode: cfg.data_mode,
            mutual_tls: cfg.auth_mode == AuthMode::Mtls
                && cfg.tls_encryption_enabled
                && cfg.tls_ca_certificate.is_some()
                && cfg.tls_identity_certificate.is_some()
                && cfg.tls_identity_private_key.is_some(),
            bound_peers: !cfg.cluster_nodes.is_empty(),
        },
    )?;
    if cfg.hixl.enabled(cfg.data_mode, cfg.ownerfs)
        && (cfg.hixl.trusted_peers.is_empty()
            || cfg.hixl.trusted_peers.iter().any(|peer| {
                peer.is_empty()
                    || !cfg
                        .cluster_nodes
                        .iter()
                        .any(|ip| super::tls::node_id_for_ipv4(*ip) == *peer)
            }))
    {
        return Err(invalid(
            "hixl.trusted_peers must name at least one node from cluster_nodes",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod hixl_config_tests {
    use super::super::FileConfig;
    use super::{DataMode, HixlConfig, HixlDeployment, HixlDeviceConfig, HixlTransport, Role};
    use afs_transport::hixl::WINDOW_BYTES;

    fn ownerfs_deployment() -> HixlDeployment {
        HixlDeployment {
            ownerfs: true,
            dfs: false,
            data_mode: DataMode::Auto,
            mutual_tls: true,
            bound_peers: true,
        }
    }

    fn validate_hixl_disabled(config: &HixlConfig) -> afs_error::Result<()> {
        config.validate(
            Role::Node,
            HixlDeployment {
                ownerfs: false,
                dfs: false,
                data_mode: DataMode::Grpc,
                mutual_tls: false,
                bound_peers: false,
            },
        )
    }

    fn ownerfs_config() -> HixlConfig {
        HixlConfig {
            devices: vec![HixlDeviceConfig {
                device_id: 0,
                engine_id: "127.0.0.1:7920".into(),
                device_listen_port: None,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn snapshot_sharing_requires_two_full_groups_without_fabric_mem() {
        for (transport, buffer_pool, fabric_mem) in [
            (HixlTransport::Roce, false, false),
            (HixlTransport::UbCtp, false, false),
            (HixlTransport::Roce, true, false),
            (HixlTransport::Hccs, true, false),
            (HixlTransport::Hccs, false, true),
        ] {
            let mut config = HixlConfig {
                transport,
                buffer_pool,
                fabric_mem,
                ownerfs_read_group_bytes: 8 * WINDOW_BYTES,
                receive_slots: 16,
                ..ownerfs_config()
            };
            assert!(!config.reader_shared_slots());
            config.ownerfs_snapshot_reads = true;
            for (budget_mib, depth) in [(32, 1), (64, 2)] {
                config.ownerfs_read_group_host_budget_bytes = budget_mib * 1024 * 1024;
                assert_eq!(config.read_group_max_inflight(), depth);
                for slots in 8..=15 {
                    config.receive_slots = slots;
                    assert!(!config.reader_shared_slots());
                }
                for slots in [16, 24] {
                    config.receive_slots = slots;
                    assert_eq!(config.reader_shared_slots(), !fabric_mem);
                }
            }
        }
    }

    #[test]
    fn read_group_depth_depends_on_the_number_of_whole_groups_in_budget() {
        let mut config = HixlConfig {
            ownerfs_read_group_bytes: 4 * WINDOW_BYTES,
            ..ownerfs_config()
        };
        let group = u64::try_from(config.ownerfs_read_group_bytes).unwrap();
        config.ownerfs_read_group_host_budget_bytes = group - 1;
        assert!(config.validate(Role::Node, ownerfs_deployment()).is_err());
        for (budget, depth) in [
            (group, 1),
            (2 * group - 1, 1),
            (2 * group, 2),
            (3 * group, 2),
        ] {
            config.ownerfs_read_group_host_budget_bytes = budget;
            config.validate(Role::Node, ownerfs_deployment()).unwrap();
            assert_eq!(config.read_group_max_inflight(), depth);
        }
    }

    #[test]
    fn ownerfs_modes_only_enable_configured_devices() {
        for mode in [DataMode::Auto, DataMode::Hixl] {
            assert!(!HixlConfig::default().enabled(mode, true));
            assert!(!ownerfs_config().enabled(mode, false));
            assert!(ownerfs_config().enabled(mode, true));
        }
        let config = HixlConfig {
            transport: HixlTransport::UbCtp,
            ..ownerfs_config()
        };
        config.validate(Role::Node, ownerfs_deployment()).unwrap();
    }

    #[test]
    fn hixl_requires_node_ownerfs_and_mutual_tls() {
        let config = ownerfs_config();
        let ownerfs = ownerfs_deployment();
        assert!(
            config
                .validate(
                    Role::Node,
                    HixlDeployment {
                        ownerfs: false,
                        data_mode: DataMode::Hixl,
                        ..ownerfs
                    }
                )
                .is_err()
        );
        assert!(
            config
                .validate(
                    Role::Node,
                    HixlDeployment {
                        data_mode: DataMode::Hixl,
                        dfs: true,
                        ..ownerfs
                    }
                )
                .is_err()
        );
        assert!(
            config
                .validate(
                    Role::Node,
                    HixlDeployment {
                        bound_peers: false,
                        ..ownerfs
                    }
                )
                .is_err()
        );
        assert!(config.validate(Role::Meta, ownerfs).is_err());
        let unaddressed = HixlConfig {
            devices: vec![],
            ..config
        };
        assert!(
            unaddressed
                .validate(
                    Role::Node,
                    HixlDeployment {
                        data_mode: DataMode::Hixl,
                        ..ownerfs
                    }
                )
                .is_err()
        );
    }

    #[test]
    fn ownerfs_window_must_fit_both_slot_pools_and_the_budget() {
        let ownerfs = ownerfs_deployment();
        let valid = ownerfs_config();
        let explicit = HixlDeployment {
            data_mode: DataMode::Hixl,
            ..ownerfs
        };
        if cfg!(feature = "hixl") {
            assert!(valid.validate(Role::Node, explicit).is_ok());
        } else {
            assert!(valid.validate(Role::Node, explicit).is_err());
        }
        let auto = ownerfs_config();
        let cases = [
            HixlConfig {
                ownerfs_read_group_bytes: 6 * 1024 * 1024,
                ..auto.clone()
            },
            HixlConfig {
                ownerfs_read_group_bytes: 132 * 1024 * 1024,
                ..auto.clone()
            },
            HixlConfig {
                receive_slots: 2,
                ..auto.clone()
            },
        ];
        for config in cases {
            assert!(config.validate(Role::Node, ownerfs).is_err());
        }
        assert!(auto.validate(Role::Node, ownerfs).is_ok());
    }

    #[test]
    fn per_home_window_budget_scales_each_lane_export_pool() {
        let mut config = valid_multi_device_config();
        config.export_slots_per_session = 8;
        for windows in [8, 32, 33, 128] {
            config.ownerfs_sessions_per_home = windows;
            config.validate(Role::Node, ownerfs_deployment()).unwrap();
            let lanes = config.runtime_options_per_device().unwrap();
            assert_eq!(lanes.len(), 2);
            assert!(lanes.iter().all(|lane| {
                lane.export_slots == 8 * windows && lane.receive_slots == config.receive_slots
            }));
        }
    }

    #[test]
    fn host_slot_guard_applies_to_each_pool_after_session_scaling() {
        let at_limit = HixlConfig {
            ownerfs_sessions_per_home: 32,
            export_slots_per_session: 128,
            receive_slots: 4096,
            buffer_pool: true,
            node_host_pool_budget_bytes: 32 * 1024 * 1024 * 1024,
            ..ownerfs_config()
        };
        assert!(at_limit.validate(Role::Node, ownerfs_deployment()).is_ok());
        assert_eq!(
            at_limit.runtime_options_per_device().unwrap()[0].export_slots,
            4096
        );
        for (config, key) in [
            (
                HixlConfig {
                    receive_slots: 4097,
                    ..at_limit.clone()
                },
                "receive_slots",
            ),
            (
                HixlConfig {
                    export_slots_per_session: 129,
                    ..at_limit
                },
                "export_slots_per_session",
            ),
        ] {
            let err = config
                .validate(Role::Node, ownerfs_deployment())
                .unwrap_err();
            assert!(err.to_string().contains(key));
            assert!(config.runtime_options_per_device().is_err());
        }
    }

    #[test]
    fn slot_capacity_and_group_limits_are_independent_of_host_memory_size() {
        let config = HixlConfig {
            receive_slots: 256,
            export_slots_per_session: 32,
            ownerfs_sessions_per_home: 8,
            ownerfs_read_group_bytes: 128 * 1024 * 1024,
            ownerfs_read_group_host_budget_bytes: 8 * 1024 * 1024 * 1024,
            ..ownerfs_config()
        };
        assert!(config.validate(Role::Node, ownerfs_deployment()).is_ok());
        for invalid in [
            HixlConfig {
                export_slots_per_session: 31,
                ..config.clone()
            },
            HixlConfig {
                export_slots_per_session: 0,
                ..config.clone()
            },
            HixlConfig {
                ownerfs_sessions_per_home: 0,
                ..config.clone()
            },
        ] {
            assert!(invalid.validate(Role::Node, ownerfs_deployment()).is_err());
        }
        let overflowing = HixlConfig {
            export_slots_per_session: usize::MAX,
            ..config
        };
        assert!(overflowing.runtime_options_per_device().is_err());
    }

    #[test]
    fn eight_lanes_can_use_the_default_host_pools() {
        let config = HixlConfig {
            devices: (0..8)
                .map(|id| HixlDeviceConfig {
                    device_id: i32::from(id),
                    engine_id: format!("127.0.0.1:{}", 7920 + id),
                    device_listen_port: Some(30650 + id),
                })
                .collect(),
            ..ownerfs_config()
        };
        config.validate(Role::Node, ownerfs_deployment()).unwrap();
        assert_eq!(config.runtime_options_per_device().unwrap().len(), 8);
    }

    #[test]
    fn ownerfs_bounds_do_not_apply_while_ownerfs_mode_is_off() {
        let config = HixlConfig {
            receive_slots: 2,
            export_slots_per_session: 2,
            ..Default::default()
        };
        assert!(validate_hixl_disabled(&config).is_ok());
    }

    #[test]
    fn ownerfs_defaults_are_off_and_parse_from_toml() {
        let config = HixlConfig::default();
        assert!(!config.enabled(DataMode::Auto, true));
        assert_eq!(config.ownerfs_read_group_bytes, 32 * 1024 * 1024);
        assert_eq!(config.read_group_max_inflight(), 2);
        assert_eq!(
            config.ownerfs_read_group_host_budget_bytes,
            1024 * 1024 * 1024
        );
        assert!(!config.reader_shared_slots());
        let parsed: HixlConfig = toml::from_str(
            r#"
                devices = [{ device_id = 0, engine_id = "127.0.0.1:7920" }]
                ownerfs_read_group_bytes = 33554432
                ownerfs_read_group_host_budget_bytes = 33554432
            "#,
        )
        .unwrap();
        assert!(parsed.enabled(DataMode::Auto, true));
        assert_eq!(parsed.read_group_max_inflight(), 1);
        assert_eq!(parsed.ownerfs_read_group_bytes, 32 * 1024 * 1024);
        assert!(parsed.validate(Role::Node, ownerfs_deployment()).is_ok());
    }

    #[test]
    fn single_lane_uses_the_same_device_list_as_multiple_lanes() {
        let file: FileConfig =
            toml::from_str("[[hixl.devices]]\ndevice_id = 7\nengine_id = '127.0.0.1:7920'")
                .unwrap();
        let config = file.hixl.unwrap();
        assert!(config.validate(Role::Node, ownerfs_deployment()).is_ok());
        let lanes = config.runtime_options_per_device().unwrap();
        assert_eq!(lanes.len(), 1);
        assert_eq!(lanes[0].device_id, 7);
    }

    fn valid_multi_device_config() -> HixlConfig {
        HixlConfig {
            devices: vec![
                HixlDeviceConfig {
                    device_id: 3,
                    engine_id: "127.0.0.1:7920".into(),
                    device_listen_port: Some(17920),
                },
                HixlDeviceConfig {
                    device_id: 4,
                    engine_id: "127.0.0.1:7921".into(),
                    device_listen_port: Some(17921),
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn default_off_configuration_has_no_device_lanes() {
        let config = HixlConfig::default();

        assert!(validate_hixl_disabled(&config).is_ok());
        assert!(config.devices.is_empty());
        assert!(config.runtime_options_per_device().unwrap().is_empty());
    }

    #[test]
    fn device_options_keep_configured_order_and_copy_shared_runtime_budgets() {
        let config = valid_multi_device_config();
        let options = config.runtime_options_per_device().unwrap();

        assert_eq!(options.len(), 2);
        assert_eq!(options[0].device_id, 3);
        assert_eq!(options[0].engine_id, "127.0.0.1:7920");
        assert_eq!(options[1].device_id, 4);
        assert_eq!(options[1].engine_id, "127.0.0.1:7921");
        assert_eq!(options[0].receive_slots, options[1].receive_slots);
        assert_eq!(options[0].export_slots, options[1].export_slots);
        assert_eq!(options[0].buffer_pool_count, options[1].buffer_pool_count);
        assert_eq!(
            options[0].buffer_pool_size_mib,
            options[1].buffer_pool_size_mib
        );
    }

    #[test]
    fn device_set_rejects_duplicate_ids_engines_and_listener_ports() {
        type DeviceChange = fn(&mut HixlConfig);
        let cases: [(&str, DeviceChange); 3] = [
            ("device_id", |config| {
                config.devices[1].device_id = config.devices[0].device_id;
            }),
            ("engine_id", |config| {
                config.devices[1].engine_id = config.devices[0].engine_id.clone();
            }),
            ("device_listen_port", |config| {
                config.devices[1].device_listen_port = config.devices[0].device_listen_port;
            }),
        ];
        for (field, change) in cases {
            let mut config = valid_multi_device_config();
            change(&mut config);
            assert!(
                validate_hixl_disabled(&config).is_err(),
                "duplicate {field}"
            );
        }
    }

    #[test]
    fn resolved_multi_device_set_requires_nonzero_listener_ports() {
        for (first, second) in [
            (None, Some(17921)),
            (Some(17920), None),
            (Some(17920), Some(0)),
        ] {
            let mut config = valid_multi_device_config();
            config.devices[0].device_listen_port = first;
            config.devices[1].device_listen_port = second;
            assert!(
                validate_hixl_disabled(&config).is_err(),
                "listener ports: first={first:?}, second={second:?}"
            );
        }
    }

    #[test]
    fn device_set_is_limited_to_sixteen_devices() {
        let mut config = valid_multi_device_config();
        config.receive_slots = 8;
        config.export_slots_per_session = 4;
        config.devices = (0..16)
            .map(|device_id| HixlDeviceConfig {
                device_id,
                engine_id: format!("127.0.0.1:{}", 8000 + device_id),
                device_listen_port: Some((18_000 + device_id) as u16),
            })
            .collect();
        assert!(validate_hixl_disabled(&config).is_ok());

        config.devices.push(HixlDeviceConfig {
            device_id: 16,
            engine_id: "127.0.0.1:8016".into(),
            device_listen_port: Some(18016),
        });
        let error = validate_hixl_disabled(&config).unwrap_err();
        assert!(error.message().contains("at most 16 devices"));
    }

    #[test]
    fn off_configuration_accepts_an_unresolved_engine_address() {
        let config: HixlConfig = toml::from_str("devices = [{ device_id = 0 }]").unwrap();
        assert!(config.devices[0].engine_id.is_empty());
        validate_hixl_disabled(&config).unwrap();
    }

    #[test]
    fn explicitly_empty_engine_address_is_rejected_by_toml() {
        let error = toml::from_str::<HixlConfig>("devices = [{ device_id = 0, engine_id = '' }]")
            .unwrap_err();
        assert!(error.to_string().contains("engine_id must not be empty"));
    }

    #[test]
    fn off_configuration_still_rejects_invalid_nonempty_engine_addresses() {
        for (address, expected) in [
            ("not-an-ip-port", "explicit IP:port"),
            ("0.0.0.0:7920", "non-zero unicast IP:port"),
            ("224.0.0.1:7920", "non-zero unicast IP:port"),
            ("127.0.0.1:0", "non-zero unicast IP:port"),
        ] {
            let mut config = ownerfs_config();
            config.devices[0].engine_id = address.into();
            let error = validate_hixl_disabled(&config).unwrap_err();
            assert!(error.message().contains(expected), "{address}: {error}");
        }
    }
}
