//! A UB link outlives its file grants. Pin before Connect and acknowledge only
//! after the serialized device owner has finished Disconnect.
use super::{
    Channel, OwnerFilesClient, OwnerHixlReader, OwnerNegotiateHixlReply, TransferRuntime,
    connect_lane, protocol_error, remaining,
};
use afs_protocol::node_data::{OwnerHixlLinkRequest, owner_hixl_link_request::Action};
use afs_transport::grpc::error_status::status_to_error;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, watch};

#[derive(Default)]
pub(super) struct Outbound {
    stop: watch::Sender<bool>,
    failed: Arc<std::sync::atomic::AtomicBool>,
    links: Mutex<HashMap<(usize, String), watch::Receiver<bool>>>,
}

impl OwnerHixlReader {
    pub(crate) fn uses_ub_ctp(&self) -> bool {
        self.native.info().transport == afs_transport::hixl::ReadTransport::UbCtp
    }

    pub(crate) async fn drain_links(&self, deadline: Instant) -> afs_error::Result<()> {
        self.links.stop.send_replace(true);
        tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            self.links.stop.closed(),
        )
        .await
        .map_err(|_| {
            afs_error::Error::coded(
                afs_error::NODE_TRANSFER_DRAIN_INCOMPLETE,
                "UB CTP outbound disconnect deadline exceeded",
            )
        })?;
        if self.links.failed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(afs_error::Error::coded(
                afs_error::NODE_TRANSFER_DRAIN_INCOMPLETE,
                "UB CTP disconnect was not confirmed",
            ));
        }
        Ok(())
    }
}

impl Outbound {
    pub(super) async fn connect(
        &self,
        native: Arc<dyn TransferRuntime>,
        client: OwnerFilesClient<Channel>,
        reply: &OwnerNegotiateHixlReply,
        lane: usize,
        deadline: Instant,
    ) -> afs_error::Result<()> {
        let remote = &reply.lanes[lane];
        let stop = self.stop.subscribe();
        if *stop.borrow() {
            return Err(protocol_error("UB CTP reader is stopping"));
        }
        let key = (lane, remote.engine_id.clone());
        let (active, state) = watch::channel(false);
        {
            let mut links = self
                .links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // A failed admission can be retried after the previous owner has
            // finished cleanup. Never overlap two owners of one SDK channel.
            if let Some(current) = links.get(&key)
                && current.has_changed().is_ok()
            {
                if *current.borrow() {
                    return Ok(());
                }
                return Err(afs_error::Error::coded(
                    afs_error::NODE_TRANSFER_UNAVAILABLE,
                    "UB CTP link not active",
                ));
            }
            links.insert(key, state);
        }
        let request = OwnerHixlLinkRequest {
            action: Action::Pin as i32,
            session_id: reply.session_id,
            lane_id: remote.lane_id,
            engine_generation: remote.engine_generation,
            home_session_id: reply.home_session_id.clone(),
        };
        let (ready, result) = oneshot::channel();
        let link = Link {
            native,
            client,
            request,
            lane,
            peer: remote.engine_id.clone(),
        };
        // Cancellation of an open or warm must never orphan a submitted Connect.
        let failed = self.failed.clone();
        tokio::spawn(async move {
            let mut stop = stop;
            if let Err(error) = link.run(&mut stop, active, ready, deadline).await {
                failed.store(true, std::sync::atomic::Ordering::Release);
                afs_logging::error!("ownerfs.hixl_disconnect_failed"; "lane" => lane, "error" => error.to_string());
            }
        });
        tokio::time::timeout(remaining(deadline)?, result)
            .await
            .map_err(|_| {
                afs_error::Error::coded(afs_error::IO_TIMEOUT, "UB CTP link admission timed out")
            })?
            .map_err(|_| protocol_error("UB CTP link owner exited"))?
    }
}

struct Link {
    native: Arc<dyn TransferRuntime>,
    client: OwnerFilesClient<Channel>,
    request: OwnerHixlLinkRequest,
    lane: usize,
    peer: String,
}

impl Link {
    async fn rpc(&mut self, action: Action, timeout: Duration) -> afs_error::Result<bool> {
        self.request.action = action as i32;
        let mut request = afs_tracing::request_with_current_context(self.request.clone());
        request.set_timeout(timeout);
        Ok(
            tokio::time::timeout(timeout, self.client.control_hixl_link(request))
                .await
                .map_err(|_| {
                    afs_error::Error::coded(afs_error::IO_TIMEOUT, "UB CTP link control timed out")
                })?
                .map_err(status_to_error)?
                .into_inner()
                .disconnect,
        )
    }

    async fn run(
        mut self,
        stop: &mut watch::Receiver<bool>,
        active: watch::Sender<bool>,
        ready: oneshot::Sender<afs_error::Result<()>>,
        deadline: Instant,
    ) -> afs_error::Result<()> {
        let mut pinned = false;
        let admission = async {
            let draining = self.rpc(Action::Pin, remaining(deadline)?).await?;
            pinned = true;
            if draining || *stop.borrow() {
                return Err(protocol_error("UB CTP link is draining"));
            }
            connect_lane(self.native.clone(), self.lane, self.peer.clone(), deadline).await
        }
        .await;
        let connected = admission.is_ok();
        active.send_replace(connected);
        let _ = ready.send(admission);
        if !pinned {
            // No SDK call was submitted. A lost Pin response can still have
            // created a Home record, so retire that exact grant if present.
            let _ = self.rpc(Action::Disconnected, Duration::from_secs(1)).await;
            return Ok(());
        }
        if connected {
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    result = self.rpc(Action::Watch, Duration::from_secs(8)) => match result {
                        Ok(true) => break,
                        Ok(false) => (),
                        Err(error) => {
                            afs_logging::warn!("ownerfs.hixl_link_watch_failed"; "error" => error.to_string());
                            tokio::select! {
                                _ = stop.changed() => break,
                                _ = tokio::time::sleep(Duration::from_millis(250)) => (),
                            }
                        }
                    },
                }
            }
        }
        active.send_replace(false);
        let lane = self
            .native
            .lane(self.lane)
            .ok_or_else(|| protocol_error("missing UB CTP lane"))?;
        let peer = self.peer.clone();
        tokio::task::spawn_blocking(move || {
            lane.disconnect(&peer, Instant::now() + Duration::from_secs(4))
        })
        .await
        .map_err(|error| {
            afs_error::Error::coded(afs_error::CLIENT_WORKER_FAILED, error.to_string())
        })?
        .map_err(crate::node::data_plane::hixl::runtime_error)?;
        self.rpc(Action::Disconnected, Duration::from_secs(2))
            .await?;
        afs_logging::info!("ownerfs.hixl_link_disconnected"; "lane" => self.lane, "peer_engine" => self.peer.as_str());
        Ok(())
    }
}
