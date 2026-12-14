//! `[hixl]`: the HIXL transport for buffered OwnerFs remote file operations.
//!
//! The section is parsed with the rest of the file and validated once every
//! other setting is merged, because its checks need the role, the enabled
//! filesystems, the data mode and the TLS material.

use super::{
    AuthMode, DataMode, MAX_OWNERFS_HIXL_READ_GROUP_BYTES, MAX_OWNERFS_HIXL_WINDOWS_PER_HOME, Role,
    invalid,
};
use crate::node::storage::MAX_TRANSFER_BYTES;
use afs_error::Result;
use afs_transport::hixl::{
    FabricMemOptions, FabricMemUnfold, GroupHostBudget, MAX_ASYNC_READ_DEPTH,
    MAX_DIRECT_REGISTRATIONS,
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
    Hccs,
}

/// One HIXL lane's device identity and administrator-managed endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HixlDeviceConfig {
    pub device_id: i32,
    #[serde(default, deserialize_with = "explicit_engine_id")]
    pub engine_id: String,
    /// Optional listener override for classic HIXL; unsupported for FabricMem.
    /// If unset on a classic lane, the port is derived from its engine port.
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

/// How the local Home waits for demand HIXL transfers to complete.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerfsDemandCompletion {
    #[default]
    Sync,
    Async,
}

/// Private OwnerFs snapshot transfer profile.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerfsSnapshotProfile {
    #[default]
    Off,
    FabricMemPush,
}

/// Fixed Host-memory pools and the administrator-managed HIXL device set.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HixlConfig {
    pub transport: HixlTransport,
    /// Local lanes in configured order; an empty list disables the Auto candidate.
    pub devices: Vec<HixlDeviceConfig>,
    /// Address reachable by peers when a device does not override its engine ID.
    pub engine_ip: Option<IpAddr>,
    /// First engine port; each device adds its local device ID.
    pub engine_base_port: u16,
    pub window_bytes: usize,
    pub receive_slots: usize,
    /// Export slots per configured session, multiplied per device lane.
    pub export_slots_per_session: usize,
    /// Idle peer control-session reuse limit, 1..=20000 ms. Sources close a
    /// session after 30 s without activity, so a reader never reuses one past
    /// 20 s.
    pub session_idle_ms: u64,
    /// Relay through device memory instead of registering Host slots directly.
    pub buffer_pool: bool,
    /// Use Host Fabric windows over HCCS, without a Device relay pool.
    pub fabric_mem: bool,
    /// Maximum in-flight async reads per direct FabricMem lane. Zero uses synchronous reads.
    pub fabric_mem_async_read_depth: usize,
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
    /// capacity is `min(local window_bytes, Home window_bytes) * shared slots`,
    /// so a smaller Home window shortens prepares below this value. Defaults to
    /// 32 MiB, eight 4 MiB windows, so the next prepare overlaps the current
    /// one; the comparison is recorded in the deployment guide.
    pub ownerfs_read_group_bytes: usize,
    /// 1 fetches windows on demand; 2 also prefetches the next window. Defaults
    /// to 2 so the next prepare overlaps the consumption of the current window;
    /// the comparison is recorded in the deployment guide.
    pub ownerfs_read_group_max_inflight: usize,
    /// Process budget for cached and prefetching OwnerFs windows and resident
    /// directory batches. Defaults to 1 GiB, which holds sixteen 32 MiB
    /// batches, so several directories can be read concurrently.
    pub ownerfs_read_group_host_budget_bytes: u64,
    /// Auto only enables windows for files at least this large at open.
    pub ownerfs_min_file_bytes: u64,
    /// Minimum size of one buffered write for Auto to try HIXL (inclusive).
    pub ownerfs_min_write_bytes: usize,
    /// Allow buffered HIXL writes on both ingress and Home.
    pub ownerfs_buffered_writes: bool,
    /// Home uses WRITE for demand reads and READ for enabled buffered writes.
    /// Direct RoCE and HCCS FabricMem support sync and async; BufferPool is sync only.
    pub ownerfs_demand_completion: OwnerfsDemandCompletion,
    /// Depth in async mode only, 1..=4 and bounded by local transfer slots.
    pub ownerfs_demand_async_depth: usize,
    /// Enable cross-request caching only for immutable, long-lived read grants.
    pub ownerfs_snapshot_reads: bool,
    #[serde(skip_serializing_if = "snapshot_profile_off")]
    pub ownerfs_snapshot_profile: OwnerfsSnapshotProfile,
    /// Nodes explicitly trusted to share this runtime's registered HIXL slots.
    pub trusted_peers: Vec<String>,
    /// Total in-flight OwnerFs read and buffered write windows per Home across
    /// all lanes. Defaults to 8 and sizes each lane's export pool.
    pub ownerfs_sessions_per_home: usize,
    /// Serves read-only opens of small files from directory batches: one Home
    /// prepare packs a run of files of one directory into the export slots.
    pub ownerfs_batch_read: bool,
    /// Largest file a directory batch packs, 4097..=4 MiB; above
    /// `window_bytes` the slot size applies, since files never span slots.
    pub ownerfs_batch_max_file_bytes: u64,
}

const MAX_OWNERFS_HIXL_MIN_FILE_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
const MAX_OWNERFS_DEMAND_ASYNC_DEPTH: usize = 4;
/// Maximum number of receive or total export slots on a lane.
pub(crate) const MAX_OWNERFS_HIXL_SLOTS_PER_POOL: usize =
    afs_transport::hixl::MAX_HOST_SLOTS_PER_POOL;

/// Maximum number of control sessions a Home accepts per peer.
#[cfg(feature = "ownerfs")]
pub(crate) const MAX_OWNERFS_HIXL_SESSIONS_PER_HOME: usize = 32;

/// Files up to the OwnerFs OPEN prefetch limit arrive inside the OPEN reply.
const MIN_OWNERFS_HIXL_BATCH_FILE_BYTES: u64 = 4096 + 1;
const MAX_OWNERFS_HIXL_BATCH_FILE_BYTES: u64 = 4 * 1024 * 1024;

impl Default for HixlConfig {
    fn default() -> Self {
        let budget = GroupHostBudget::default();
        Self {
            transport: HixlTransport::Roce,
            devices: Vec::new(),
            engine_ip: None,
            engine_base_port: 20_000,
            window_bytes: afs_transport::hixl::DEFAULT_WINDOW_BYTES,
            receive_slots: afs_transport::hixl::DEFAULT_RECEIVE_SLOTS,
            export_slots_per_session: 32,
            session_idle_ms: 20_000,
            buffer_pool: false,
            fabric_mem: false,
            fabric_mem_async_read_depth: 0,
            fabric_mem_unfold: None,
            fabric_mem_task_streams: None,
            fabric_mem_max_capacity_tb: None,
            fabric_mem_start_address_tb: None,
            fabric_mem_max_transfer_count_per_batch: None,
            buffer_pool_count: 4,
            buffer_pool_size_mib: 8,
            node_host_pool_budget_bytes: budget.host_bytes,
            ownerfs_read_group_bytes: 32 * 1024 * 1024,
            ownerfs_read_group_max_inflight: 2,
            ownerfs_read_group_host_budget_bytes: 1024 * 1024 * 1024,
            ownerfs_min_file_bytes: 1024 * 1024,
            ownerfs_min_write_bytes: 512 * 1024,
            ownerfs_buffered_writes: false,
            ownerfs_demand_completion: OwnerfsDemandCompletion::Sync,
            ownerfs_demand_async_depth: 1,
            ownerfs_snapshot_reads: false,
            ownerfs_snapshot_profile: OwnerfsSnapshotProfile::Off,
            trusted_peers: Vec::new(),
            ownerfs_sessions_per_home: 8,
            ownerfs_batch_read: true,
            ownerfs_batch_max_file_bytes: MAX_OWNERFS_HIXL_BATCH_FILE_BYTES,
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

impl From<&super::Config> for HixlDeployment {
    fn from(cfg: &super::Config) -> Self {
        Self {
            ownerfs: cfg.ownerfs,
            dfs: cfg.dfs,
            data_mode: cfg.data_mode,
            mutual_tls: cfg.auth_mode == AuthMode::Mtls
                && cfg.tls_encryption_enabled
                && cfg.tls_ca_certificate.is_some()
                && cfg.tls_identity_certificate.is_some()
                && cfg.tls_identity_private_key.is_some(),
            bound_peers: !cfg.cluster_nodes.is_empty(),
        }
    }
}

impl super::Config {
    /// Effective Home-initiated directions for demand reads and buffered writes,
    /// respectively. Both ends advertise this policy during HIXL negotiation.
    #[must_use]
    pub fn ownerfs_hixl_reverse_policy(&self) -> (bool, bool) {
        self.hixl.reverse_policy(self.into())
    }
}

fn snapshot_profile_off(value: &OwnerfsSnapshotProfile) -> bool {
    *value == OwnerfsSnapshotProfile::Off
}

impl HixlConfig {
    pub(crate) fn snapshot_profile_requested(&self) -> bool {
        !snapshot_profile_off(&self.ownerfs_snapshot_profile)
    }

    fn validate_snapshot_profile(&self, deployment: HixlDeployment) -> Result<()> {
        if self.snapshot_profile_requested()
            && (!self.home_demand_eligible(deployment)
                || !self.ownerfs_snapshot_reads
                || self.transport != HixlTransport::Hccs
                || !self.fabric_mem
                || self.buffer_pool
                || self.fabric_mem_async_read_depth != 0
                || self.ownerfs_demand_completion != OwnerfsDemandCompletion::Sync)
        {
            return Err(invalid(
                "hixl.ownerfs_snapshot_profile = fabric_mem_push requires enabled OwnerFs snapshot reads, eligible HCCS FabricMem without BufferPool, and synchronous transfers",
            ));
        }
        Ok(())
    }

    pub(crate) fn enabled(&self, mode: DataMode, ownerfs: bool) -> bool {
        mode == DataMode::Hixl || (mode == DataMode::Auto && ownerfs && !self.devices.is_empty())
    }

    fn home_demand_eligible(&self, deployment: HixlDeployment) -> bool {
        deployment.ownerfs
            && self.enabled(deployment.data_mode, deployment.ownerfs)
            && !(deployment.data_mode == DataMode::Hixl && deployment.dfs)
            && deployment.mutual_tls
            && deployment.bound_peers
            && !self.devices.is_empty()
            && match self.transport {
                HixlTransport::Roce => !self.fabric_mem,
                HixlTransport::Hccs => self.fabric_mem != self.buffer_pool,
            }
    }

    fn reverse_policy(&self, deployment: HixlDeployment) -> (bool, bool) {
        let eligible = self.home_demand_eligible(deployment);
        (eligible, eligible && self.ownerfs_buffered_writes)
    }

    fn validate_home_demand(&self, deployment: HixlDeployment) -> Result<()> {
        if !(1..=MAX_OWNERFS_DEMAND_ASYNC_DEPTH).contains(&self.ownerfs_demand_async_depth) {
            return Err(invalid(format!(
                "hixl.ownerfs_demand_async_depth must be in 1..={MAX_OWNERFS_DEMAND_ASYNC_DEPTH}"
            )));
        }
        if self.ownerfs_demand_completion == OwnerfsDemandCompletion::Async {
            if !self.home_demand_eligible(deployment) {
                return Err(invalid(
                    "hixl.ownerfs_demand_completion = async requires an eligible Home-initiated OwnerFs HIXL deployment",
                ));
            }
            if self.buffer_pool {
                return Err(invalid(
                    "hixl.ownerfs_demand_completion = async requires buffer_pool = false",
                ));
            }
            if self.ownerfs_demand_async_depth > self.receive_slots {
                return Err(invalid(format!(
                    "hixl.ownerfs_demand_async_depth must not exceed the lane's receive_slots ({})",
                    self.receive_slots
                )));
            }
        }
        Ok(())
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
            if !self.fabric_mem && device.device_listen_port.is_none() {
                let port = device
                    .engine_id
                    .parse::<SocketAddr>()
                    .map_err(|_| invalid("hixl device engine_id must be an explicit IP:port"))?
                    .port();
                const SHIFT: u16 = 10_000;
                device.device_listen_port = Some(match port.checked_add(SHIFT) {
                    Some(shifted) => shifted,
                    None => port - SHIFT,
                });
            }
        }
        Ok(())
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
        let export_slots = self
            .export_slots_per_session
            .checked_mul(self.ownerfs_sessions_per_home)
            .filter(|slots| (1..=MAX_OWNERFS_HIXL_SLOTS_PER_POOL).contains(slots))
            .ok_or_else(|| invalid(format!(
                "hixl.export_slots_per_session ({}) times ownerfs_sessions_per_home ({}) must be in 1..={MAX_OWNERFS_HIXL_SLOTS_PER_POOL} per lane",
                self.export_slots_per_session, self.ownerfs_sessions_per_home
            )))?;
        if self.transport == HixlTransport::Roce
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
        self.validate_home_demand(deployment)?;
        self.validate_snapshot_profile(deployment)?;
        let max_async_read_depth = self.receive_slots.min(MAX_ASYNC_READ_DEPTH);
        if self.fabric_mem_async_read_depth > max_async_read_depth {
            return Err(invalid(format!(
                "hixl.fabric_mem_async_read_depth must be in 0..={max_async_read_depth}"
            )));
        }
        if self.fabric_mem_async_read_depth > 0
            && (self.transport != HixlTransport::Hccs || !self.fabric_mem || self.buffer_pool)
        {
            return Err(invalid(
                "hixl.fabric_mem_async_read_depth requires transport = hccs, fabric_mem = true, and buffer_pool = false",
            ));
        }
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
        if self.fabric_mem && (self.transport != HixlTransport::Hccs || self.buffer_pool) {
            return Err(invalid(
                "hixl.fabric_mem requires transport = hccs and buffer_pool = false",
            ));
        }
        if self.transport == HixlTransport::Hccs && !self.fabric_mem && !self.buffer_pool {
            return Err(invalid(
                "HIXL transport hccs requires either fabric_mem or buffer_pool",
            ));
        }
        if self.ownerfs_min_write_bytes > MAX_TRANSFER_BYTES {
            return Err(invalid(format!(
                "hixl.ownerfs_min_write_bytes must be in 0..={MAX_TRANSFER_BYTES}"
            )));
        }
        let lanes = self.devices.len();
        let buffer_pool_bytes = self
            .buffer_pool_count
            .checked_mul(self.buffer_pool_size_mib)
            .and_then(|mib| mib.checked_mul(2))
            .and_then(|pools| pools.checked_mul(1024 * 1024));
        if self.window_bytes == 0
            || self.window_bytes > 4 * 1024 * 1024
            || !(1..=20_000).contains(&self.session_idle_ms)
            || self.buffer_pool_count == 0
            || self.buffer_pool_count > 64
            || self.buffer_pool_size_mib == 0
            || self.buffer_pool_size_mib > 64
            || buffer_pool_bytes.is_none_or(|bytes| bytes > 512 * 1024 * 1024)
        {
            return Err(invalid(
                "HIXL requires nonzero windows up to 4 MiB, 1..=64 HBM buffer-pool count and size, <=512 MiB HBM per lane, and session_idle_ms in 1..=20000",
            ));
        }
        let enabled = self.enabled(data_mode, ownerfs);
        self.validate_device_set(enabled)?;
        self.group_host_budget()
            .validate(&self.runtime_options_per_device()?)
            .map_err(|error| invalid(error.to_string()))?;

        if !enabled {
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
            .checked_mul(self.window_bytes);
        let inflight_bytes = u64::try_from(self.ownerfs_read_group_bytes)
            .ok()
            .and_then(|bytes| {
                u64::try_from(self.ownerfs_read_group_max_inflight)
                    .ok()
                    .and_then(|inflight| bytes.checked_mul(inflight))
            });
        if self.ownerfs_read_group_bytes < self.window_bytes
            || self.ownerfs_read_group_bytes > MAX_OWNERFS_HIXL_READ_GROUP_BYTES
            || !self
                .ownerfs_read_group_bytes
                .is_multiple_of(self.window_bytes)
            || slot_capacity.is_none_or(|capacity| self.ownerfs_read_group_bytes > capacity)
            || !(1..=2).contains(&self.ownerfs_read_group_max_inflight)
            || inflight_bytes.is_none_or(|bytes| self.ownerfs_read_group_host_budget_bytes < bytes)
            || self.ownerfs_min_file_bytes > MAX_OWNERFS_HIXL_MIN_FILE_BYTES
        {
            return Err(invalid(
                "hixl.ownerfs_read_group_bytes must be a multiple of window_bytes up to 128 MiB and min(receive_slots, export_slots_per_session) windows, ownerfs_read_group_max_inflight must be 1 or 2, ownerfs_read_group_host_budget_bytes must cover every in-flight window, and ownerfs_min_file_bytes must be <= 1 TiB",
            ));
        }
        if !(MIN_OWNERFS_HIXL_BATCH_FILE_BYTES..=MAX_OWNERFS_HIXL_BATCH_FILE_BYTES)
            .contains(&self.ownerfs_batch_max_file_bytes)
        {
            return Err(invalid(
                "hixl.ownerfs_batch_max_file_bytes must be 4097..=4194304",
            ));
        }
        Ok(())
    }

    fn validate_device_set(&self, enabled: bool) -> Result<()> {
        const MAX_HIXL_DEVICES: usize = 16;

        let device_count = self.devices.len();
        if enabled && device_count == 0 {
            return Err(invalid(
                "enabled HIXL requires at least one entry in hixl.devices",
            ));
        }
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

            if device.device_listen_port == Some(0) {
                return Err(invalid(format!(
                    "hixl device at index {index} listener port must be in 1..=65535"
                )));
            }
            if self.fabric_mem && device.device_listen_port.is_some() {
                return Err(invalid(
                    "HIXL FabricMem does not support device_listen_port",
                ));
            }
            let unresolved = !enabled && device.engine_id.is_empty();
            if !unresolved
                && multiple_devices
                && !self.fabric_mem
                && device.device_listen_port.is_none()
            {
                return Err(invalid(
                    "device_listen_port must be set for every device in a multi-device config",
                ));
            }
            if let Some(port) = device.device_listen_port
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
            device_listen_port: device.device_listen_port,
            window_bytes: self.window_bytes,
            receive_slots: self.receive_slots,
            export_slots,
            transport: match self.transport {
                HixlTransport::Roce => afs_transport::hixl::ReadTransport::Roce,
                HixlTransport::Hccs if self.fabric_mem => {
                    afs_transport::hixl::ReadTransport::HccsFabric
                }
                HixlTransport::Hccs => afs_transport::hixl::ReadTransport::Hccs,
            },
            fabric_mem_options: self.fabric_mem_options(),
            fabric_mem_async_read_depth: self.fabric_mem_async_read_depth,
            ownerfs_demand_async_depth: match self.ownerfs_demand_completion {
                OwnerfsDemandCompletion::Sync => 0,
                OwnerfsDemandCompletion::Async => self.ownerfs_demand_async_depth,
            },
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
    cfg.hixl.validate(role, cfg.into())?;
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

    #[test]
    fn snapshot_profile_is_typed_and_requires_the_tested_sync_fabric_mode() {
        let mut config = ownerfs_config();
        assert!(!config.snapshot_profile_requested());
        config.ownerfs_snapshot_profile =
            toml::from_str::<HixlConfig>("ownerfs_snapshot_profile = 'fabric_mem_push'")
                .unwrap()
                .ownerfs_snapshot_profile;
        assert!(
            config
                .validate_snapshot_profile(ownerfs_deployment())
                .is_err()
        );
        config.transport = HixlTransport::Hccs;
        config.fabric_mem = true;
        config.ownerfs_snapshot_reads = true;
        assert!(
            config
                .validate_snapshot_profile(ownerfs_deployment())
                .is_ok()
        );
        config.buffer_pool = true;
        assert!(
            config
                .validate_snapshot_profile(ownerfs_deployment())
                .is_err()
        );
        config.buffer_pool = false;
        config.fabric_mem_async_read_depth = 1;
        assert!(
            config
                .validate_snapshot_profile(ownerfs_deployment())
                .is_err()
        );
        assert!(toml::from_str::<HixlConfig>("ownerfs_snapshot_profile = true").is_err());
    }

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
    fn async_demand_rejects_ineligible_profiles() {
        let profile = HixlConfig {
            transport: HixlTransport::Hccs,
            fabric_mem: true,
            ownerfs_demand_completion: super::OwnerfsDemandCompletion::Async,
            ..ownerfs_config()
        };
        assert!(profile.validate(Role::Node, ownerfs_deployment()).is_ok());
        let invalid_memory_mode = HixlConfig {
            buffer_pool: true,
            ..profile.clone()
        };
        assert_eq!(
            invalid_memory_mode.reverse_policy(ownerfs_deployment()),
            (false, false)
        );
        assert!(
            invalid_memory_mode
                .validate_home_demand(ownerfs_deployment())
                .is_err()
        );
        for deployment in [
            HixlDeployment {
                data_mode: DataMode::Grpc,
                ..ownerfs_deployment()
            },
            HixlDeployment {
                mutual_tls: false,
                ..ownerfs_deployment()
            },
            HixlDeployment {
                bound_peers: false,
                ..ownerfs_deployment()
            },
        ] {
            assert!(profile.validate_home_demand(deployment).is_err());
            assert_eq!(profile.reverse_policy(deployment), (false, false));
        }
        let explicit = HixlDeployment {
            data_mode: DataMode::Hixl,
            ..ownerfs_deployment()
        };
        assert_eq!(profile.reverse_policy(explicit), (true, false));
        assert!(
            profile
                .validate_home_demand(HixlDeployment {
                    dfs: true,
                    ..explicit
                })
                .is_err()
        );
    }

    #[test]
    fn fabric_mem_async_read_depth_defaults_to_sync() {
        let file: FileConfig = toml::from_str("[hixl]").unwrap();
        assert_eq!(file.hixl.unwrap().fabric_mem_async_read_depth, 0);
        assert_eq!(HixlConfig::default().fabric_mem_async_read_depth, 0);

        let lanes = ownerfs_config().runtime_options_per_device().unwrap();
        assert_eq!(lanes[0].fabric_mem_async_read_depth, 0);
    }

    #[test]
    fn fabric_mem_async_read_depth_round_trips_and_maps_to_every_lane() {
        let file: FileConfig = toml::from_str(
            r#"
                [hixl]
                transport = "hccs"
                fabric_mem = true
                buffer_pool = false
                receive_slots = 8
                fabric_mem_async_read_depth = 8
                devices = [
                    { device_id = 0, engine_id = "127.0.0.1:7920" },
                    { device_id = 1, engine_id = "127.0.0.1:7921" },
                ]
            "#,
        )
        .unwrap();
        let config = file.hixl.unwrap();
        let serialized = toml::to_string(&config).unwrap();
        assert!(serialized.contains("fabric_mem_async_read_depth = 8"));
        let round_trip: HixlConfig = toml::from_str(&serialized).unwrap();
        round_trip
            .validate(Role::Node, ownerfs_deployment())
            .unwrap();
        let lanes = round_trip.runtime_options_per_device().unwrap();
        assert_eq!(lanes.len(), 2);
        assert!(
            lanes
                .iter()
                .all(|lane| lane.fabric_mem_async_read_depth == 8)
        );
    }

    #[test]
    fn fabric_mem_async_read_depth_is_bounded_by_64_and_receive_slots() {
        let mut config = HixlConfig {
            transport: HixlTransport::Hccs,
            fabric_mem: true,
            ..ownerfs_config()
        };
        for (receive_slots, max_depth) in [(8, 8), (65, 64)] {
            config.receive_slots = receive_slots;
            for depth in [0, 1, max_depth] {
                config.fabric_mem_async_read_depth = depth;
                config.validate(Role::Node, ownerfs_deployment()).unwrap();
            }
            config.fabric_mem_async_read_depth = max_depth + 1;
            let error = config
                .validate(Role::Node, ownerfs_deployment())
                .unwrap_err();
            assert!(error.to_string().contains(&format!(
                "hixl.fabric_mem_async_read_depth must be in 0..={max_depth}"
            )));
        }
        assert!(toml::from_str::<FileConfig>("[hixl]\nfabric_mem_async_read_depth = -1").is_err());
    }

    #[test]
    fn nonzero_fabric_mem_async_read_depth_requires_direct_hccs_fabric_mem() {
        for (transport, fabric_mem, buffer_pool) in [
            (HixlTransport::Roce, true, false),
            (HixlTransport::Hccs, false, false),
            (HixlTransport::Hccs, true, true),
            (HixlTransport::Roce, false, false),
            (HixlTransport::Roce, false, true),
            (HixlTransport::Hccs, false, true),
        ] {
            let config = HixlConfig {
                transport,
                fabric_mem,
                buffer_pool,
                fabric_mem_async_read_depth: 1,
                ..ownerfs_config()
            };
            let error = validate_hixl_disabled(&config).unwrap_err();
            assert!(error.to_string().contains(
                "hixl.fabric_mem_async_read_depth requires transport = hccs, fabric_mem = true, and buffer_pool = false"
            ));
        }
    }

    #[test]
    fn auto_write_threshold_defaults_to_512_kib_and_accepts_the_full_request_range() {
        assert_eq!(HixlConfig::default().ownerfs_min_write_bytes, 512 * 1024);
        for size in [0, 512 * 1024, 1024 * 1024, 1024 * 1024 + 1] {
            let config = HixlConfig {
                ownerfs_min_write_bytes: size,
                ..ownerfs_config()
            };
            assert_eq!(
                config.validate(Role::Node, ownerfs_deployment()).is_ok(),
                size <= 1024 * 1024
            );
        }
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
            HixlConfig {
                ownerfs_read_group_max_inflight: 3,
                ..auto.clone()
            },
            HixlConfig {
                ownerfs_read_group_max_inflight: 2,
                ownerfs_read_group_host_budget_bytes: 16 * 1024 * 1024,
                ..auto.clone()
            },
            HixlConfig {
                ownerfs_min_file_bytes: 2 * 1024 * 1024 * 1024 * 1024,
                ..auto.clone()
            },
            HixlConfig {
                ownerfs_batch_max_file_bytes: 4096,
                ..auto.clone()
            },
            HixlConfig {
                ownerfs_batch_max_file_bytes: 4 * 1024 * 1024 + 1,
                ..auto.clone()
            },
        ];
        for config in cases {
            assert!(config.validate(Role::Node, ownerfs).is_err());
        }
        let prefetch = HixlConfig {
            ownerfs_read_group_max_inflight: 2,
            ..auto
        };
        assert!(prefetch.validate(Role::Node, ownerfs).is_ok());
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
        assert_eq!(config.ownerfs_read_group_max_inflight, 2);
        assert_eq!(
            config.ownerfs_read_group_host_budget_bytes,
            1024 * 1024 * 1024
        );
        assert!(config.ownerfs_batch_read);
        assert_eq!(config.ownerfs_batch_max_file_bytes, 4 * 1024 * 1024);
        let parsed: HixlConfig = toml::from_str(
            r#"
                devices = [{ device_id = 0, engine_id = "127.0.0.1:7920" }]
                ownerfs_read_group_bytes = 33554432
                ownerfs_read_group_max_inflight = 2
                ownerfs_batch_read = false
                ownerfs_batch_max_file_bytes = 1048576
            "#,
        )
        .unwrap();
        assert!(parsed.enabled(DataMode::Auto, true));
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
    fn session_idle_stays_below_the_source_session_ttl() {
        assert_eq!(HixlConfig::default().session_idle_ms, 20_000);
        for (idle_ms, valid) in [(0, false), (1, true), (20_000, true), (20_001, false)] {
            let mut config = valid_multi_device_config();
            config.session_idle_ms = idle_ms;
            assert_eq!(
                validate_hixl_disabled(&config).is_ok(),
                valid,
                "session_idle_ms = {idle_ms}"
            );
        }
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
        assert_eq!(options[0].window_bytes, options[1].window_bytes);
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
        config.window_bytes = 4 * 1024 * 1024;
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
