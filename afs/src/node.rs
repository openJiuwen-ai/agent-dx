//! afs-node：近计算部署的单一节点进程。
//!
//! FUSE、SDK/REST、节点间 RPC 接入同一个 Node，内容经 P2P 直达数据节点。
//! 不另建 Home 进程，不保留 NFS 后端。OwnerFs/DFS 共用 Backend 与 FUSE 实现，
//! 但使用独立 mount、session、数据表示、缓存、一致性与恢复语义。
//! 阻塞 I/O/设备等待不可占住异步执行线程；调度和局部保护归各业务模块。

//!
//! 阅读启动顺序：`assembly`（`run_node` 的编排与各段装配）→ `registration`（Meta 注册与心跳）
//! → `readiness`（就绪观测）→ `background`（有名的后台任务）→ `assembly::shutdown`（关闭顺序）。
//! gRPC 的控制与数据 service 共用 TCP listener；SDK 使用另一条本机 UDS listener。
//! OwnerFs 与 DFS 都通过 FUSE→Backend 进入各自的真实文件路径；
//! REST diagnostics/SDK→Storage 仍是独立诊断链，不属于任何文件系统的数据面。

pub mod api;
mod assembly;
mod background;
pub(crate) mod bridge;
#[cfg(feature = "dfs")]
pub(crate) mod call_deadline;
pub mod chunk;
pub(crate) mod chunk_crc32c;
pub mod connectors;
mod data_plane;
pub mod diagnostics;
#[cfg(feature = "dfs")]
pub mod external_chunk;
pub(crate) mod fault;
pub mod fuse;
#[cfg(feature = "dfs")]
pub mod gc;
pub mod metrics;
#[cfg(feature = "ownerfs")]
pub mod outlet;
pub mod read;
mod readiness;
mod registration;
#[cfg(feature = "dfs")]
pub mod replication;
pub mod rpc;
pub mod storage;
pub mod vfs;

pub(crate) use readiness::current_visible_afs_mount_id_in_mountinfo;
pub use readiness::{AfsMountIdentity, NodeReadiness, ReadinessObservation, sample_rdma_sysfs_at};
pub use registration::SessionLiveness;
// Only the OwnerFs outlet reads mountinfo lines outside `readiness`.
#[cfg(feature = "ownerfs")]
pub(crate) use readiness::parse_exact_mountinfo_line;

use crate::{
    config::Config,
    runtime::{BoxError, Observability},
};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Process-wide Node shutdown budget, including services and native cleanup.
pub const SHUTDOWN_BUDGET: Duration = Duration::from_secs(15);

/// Immutable startup diagnostics, separate from live lane counters.
#[derive(Clone, Default)]
pub struct HixlStartup {
    capabilities: Vec<afs_transport::hixl::HixlCapabilities>,
    fallback_phase: Option<afs_transport::hixl::HixlPhase>,
    fallback_reason: Option<afs_transport::hixl::StartupFallback>,
    native_status: Option<u32>,
}

impl HixlStartup {
    /// Only retain public fields: native messages can include paths and credentials.
    #[cfg(feature = "ownerfs")]
    pub fn fallback(error: &afs_transport::hixl::HixlError) -> Self {
        Self {
            fallback_phase: Some(error.phase),
            fallback_reason: error.startup_fallback,
            native_status: error.native_status,
            ..Self::default()
        }
    }

    fn lane_capabilities(&self, index: usize) -> serde_json::Value {
        let unknown = afs_transport::hixl::HixlCapabilities::default();
        let caps = self.capabilities.get(index).unwrap_or(&unknown);
        serde_json::json!({
            "linux_kernel": caps.linux_kernel,
            "hdk": caps.hdk,
            "cann_runtime": caps.cann_runtime,
            "hixl": caps.hixl,
            "soc": caps.soc,
            "auto_connect": caps.auto_connect,
            "client_server_comm": caps.client_server_comm,
            "allocator": caps.allocator,
        })
    }
}

/// REST 持有的进程级共享对象，不是另一个 Home 服务进程。
/// OwnerFs 和 DFS 分别绑定自己的 FUSE session；诊断 Storage 与 RDMA 会话表独立。
pub struct Node {
    pub config: Config,
    pub observability: Observability,
    /// 每次进程启动生成的新会话，旧远端句柄不能跨此边界复用。
    pub session_id: String,
    /// Whether the Meta session is still valid, by this Node's own clock.
    /// Renewed by each successful heartbeat; a restarted Meta asks for it.
    pub session_liveness: Arc<SessionLiveness>,
    pub readiness: Arc<NodeReadiness>,
    #[cfg(feature = "dfs")]
    pub read_work_metrics: metrics::work::ReadWorkMetrics,
    #[cfg(feature = "ownerfs")]
    pub ownerfs: Option<Arc<vfs::ownerfs::OwnerFs>>,
    #[cfg(feature = "dfs")]
    pub dfs: Option<Arc<vfs::dfs::DistributedFs>>,
    /// Shared HIXL runtimes; `None` when HIXL is unconfigured or unavailable in auto mode.
    #[cfg(feature = "ownerfs")]
    pub hixl_runtime: Option<Arc<afs_transport::hixl::HixlRuntimeGroup>>,
    #[cfg(feature = "ownerfs")]
    pub hixl_reader: Option<std::sync::Weak<rpc::peer::owner_hixl::OwnerHixlReader>>,
    #[cfg(feature = "ownerfs")]
    pub hixl_startup: HixlStartup,
    #[cfg(feature = "ownerfs")]
    pub hixl_metrics: Option<crate::node::data_plane::hixl::HixlMetrics>,
}

/// 组装并持有 Node 的所有入口。启动失败清理已经建立的资源，正常退出卸载本进程挂载。
pub async fn run(cfg: Config, obs: Observability) -> Result<(), BoxError> {
    assembly::run_node(cfg, obs, || Instant::now() + SHUTDOWN_BUDGET).await
}

pub async fn run_with_shutdown(
    cfg: Config,
    obs: Observability,
    shutdown: crate::runtime::ShutdownTrigger,
) -> Result<(), BoxError> {
    assembly::run_node(cfg, obs, move || shutdown.arm_and_get_deadline()).await
}

#[cfg(all(test, feature = "dfs"))]
mod shutdown_order_tests;
