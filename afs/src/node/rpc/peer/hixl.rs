//! HIXL reader plumbing shared by the OwnerFs read-ahead windows.
//!
//! This module keeps the lane, deadline and engine-binding helpers the OwnerFs
//! reader needs, without any of its window state.

use super::protocol_error;
use crate::config::MAX_OWNERFS_HIXL_SLOTS_PER_POOL;
use crate::node::data_plane::hixl::{TransferRuntime, runtime_error};
use crate::node::rpc::hixl::{TransportParameters, transport_parameters};
use afs_protocol::node_data::HixlLane;
use afs_transport::hixl::{EngineInfo, WINDOW_BYTES};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) fn remaining(deadline: Instant) -> afs_error::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|value| !value.is_zero())
        .ok_or_else(|| {
            afs_error::Error::coded(
                afs_error::CLIENT_DEADLINE_EXCEEDED,
                "HIXL read deadline expired",
            )
        })
}

/// One negotiated lane's identity, capacity and endpoint, unique in its reply.
pub(super) fn lane_is_valid(
    lane: &HixlLane,
    index: usize,
    endpoints: &mut HashSet<SocketAddr>,
) -> bool {
    let Ok(endpoint) = lane.engine_id.parse::<SocketAddr>() else {
        return false;
    };
    usize::try_from(lane.lane_id).ok() == Some(index)
        && lane.engine_generation != 0
        && (1..=WINDOW_BYTES as u64).contains(&lane.window_bytes)
        && usize::try_from(lane.export_slots)
            .is_ok_and(|slots| (1..=MAX_OWNERFS_HIXL_SLOTS_PER_POOL).contains(&slots))
        && endpoint.port() != 0
        && !endpoint.ip().is_unspecified()
        && !endpoint.ip().is_multicast()
        && !matches!(endpoint.ip(), std::net::IpAddr::V4(address) if address.is_broadcast())
        && endpoints.insert(endpoint)
}

/// Connects only the device lane that owns this grant.
pub(super) async fn connect_lane(
    native: Arc<dyn TransferRuntime>,
    index: usize,
    endpoint: String,
    deadline: Instant,
) -> afs_error::Result<()> {
    tokio::task::spawn_blocking(move || {
        native
            .lane(index)
            .ok_or_else(|| protocol_error("HIXL local lane disappeared"))?
            .connect(&endpoint, deadline)
            .map_err(runtime_error)
    })
    .await
    .map_err(|error| afs_error::Error::coded(afs_error::CLIENT_WORKER_FAILED, error.to_string()))?
}

pub(super) fn engine_transport_parameters(
    info: &EngineInfo,
) -> afs_error::Result<TransportParameters> {
    transport_parameters(info).map_err(protocol_error)
}

/// A native connection outlives its grant: its endpoint must keep the same owner.
pub(super) fn bind_engine(
    engines: &mut HashMap<SocketAddr, (String, u64)>,
    engine_id: &str,
    identity: (String, u64),
    max_engines: usize,
) -> afs_error::Result<()> {
    let endpoint = engine_id
        .parse::<SocketAddr>()
        .map_err(|_| protocol_error("HIXL engine address is invalid"))?;
    if let Some(previous) = engines.get(&endpoint) {
        if *previous != identity {
            return Err(afs_error::Error::coded(
                afs_error::NODE_TRANSFER_DRAIN_INCOMPLETE,
                "HIXL engine address was reused by a different peer generation",
            ));
        }
    } else {
        if engines.len() >= max_engines {
            return Err(afs_error::Error::coded(
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                "HIXL native connection budget exhausted",
            ));
        }
        engines.insert(endpoint, identity);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{HashSet, HixlLane, WINDOW_BYTES, lane_is_valid};

    #[test]
    fn advertised_export_pool_must_fit_supported_slot_bounds() {
        let mut lane = HixlLane {
            lane_id: 0,
            engine_id: "127.0.0.1:7920".to_owned(),
            engine_generation: 1,
            window_bytes: WINDOW_BYTES as u64,
            export_slots: 4096,
        };
        assert!(lane_is_valid(&lane, 0, &mut HashSet::new()));
        for bytes in [0, WINDOW_BYTES as u64 + 1, u64::MAX] {
            lane.window_bytes = bytes;
            assert!(!lane_is_valid(&lane, 0, &mut HashSet::new()));
        }
        // A smaller peer can still negotiate shorter transfer segments.
        lane.window_bytes = WINDOW_BYTES as u64 / 2;
        assert!(lane_is_valid(&lane, 0, &mut HashSet::new()));
        for invalid in [0, 4097, u32::MAX] {
            lane.export_slots = invalid;
            assert!(!lane_is_valid(&lane, 0, &mut HashSet::new()));
        }
    }
}
