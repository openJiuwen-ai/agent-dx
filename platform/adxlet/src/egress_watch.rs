//! Node-side access watch: the Coordinator's resolved access
//! configuration stream, forwarded to the Egress data plane of this node.
//!
//! [`AccessWatch::run`] consumes [`WatchAccessConfig`] frames through the
//! production RPC sink and hands each one to the data plane with one
//! [`EgressControl::push_access_frame`] call; the data plane maintains the
//! installed configurations and its own frame lease, and answers with the
//! confirmations the frame produced, which the client reports to the
//! Coordinator.
//!
//! Every watch session rebuilds the data plane's state before its first
//! frame. The Coordinator's first frame of a session is full and the
//! following ones carry changes only, and a frame maintains existing
//! entries without creating any: an execution registered on the data
//! plane outside a frame is completed only by a full frame sent after
//! that registration. A session therefore starts with the node's replay
//! of the runtime bindings it holds, then opens the stream. The session
//! ends — and the next one rebuilds — when the stream ends, when a frame
//! is not delivered, when the node adopts an execution outside this loop,
//! or when the data plane serving the control socket is replaced: a data
//! plane that restarted holds no entry, and the control socket it binds
//! identifies it. A data plane that went away is waited for like a stream
//! that ended: every later session's replay retries until it is back.
//!
//! Stream interruption never surfaces: the watch reconnects with a bounded
//! delay. A frame the node cannot accept is dropped whole and ends the
//! session; the next session's replay and full first frame resynchronize
//! the data plane.

use std::sync::Arc;
use std::time::Duration;

use adx_protocol::control as pb;

use crate::egress_control::{DataPlaneInstance, EgressControl};
use crate::rpc::CoordinatorStateSink;
use crate::Adxlet;

/// The production watch loop over one node's access configuration stream.
pub struct AccessWatch {
    control: Arc<EgressControl>,
    node: Arc<Adxlet>,
    sink: Arc<CoordinatorStateSink>,
    reconnect_delay: Duration,
}

impl AccessWatch {
    /// Watch for `node`: its `control` client drives the data plane, its
    /// replay re-registers the runtime bindings the node holds.
    pub fn new(
        control: Arc<EgressControl>,
        node: Arc<Adxlet>,
        sink: Arc<CoordinatorStateSink>,
        reconnect_delay: Duration,
    ) -> Self {
        Self {
            control,
            node,
            sink,
            reconnect_delay,
        }
    }

    /// Run watch sessions until the task is dropped. A session that ended
    /// because the data plane was replaced is followed by the next one at
    /// once; every other end waits for the bounded reconnect delay, and
    /// the next session's replay and full first frame resynchronize the
    /// data plane. The data plane's lease timer owns fail-closed expiry
    /// while no frame is delivered.
    pub async fn run(&self) {
        loop {
            if self.session().await {
                continue;
            }
            tokio::time::sleep(self.reconnect_delay).await;
        }
    }

    /// One watch session: replay the node's runtime bindings onto the data
    /// plane, then forward every frame until the stream ends. Returns
    /// whether the session ended because the data plane was replaced.
    async fn session(&self) -> bool {
        // The replay precedes the stream: the frame that completes the
        // replayed bindings must be a full one, and that is the first
        // frame of the stream opened here. A failed replay ends the session
        // before the stream opens so the first frame is not consumed and
        // discarded; the bounded reconnect delay retries it.
        let instance = match self.rebuild().await {
            Ok(instance) => instance,
            Err(error) => {
                adx_observability::warn!(
                    %error,
                    "Egress data plane state was not rebuilt; retrying"
                );
                return false;
            }
        };
        let stream = match self.sink.watch_access_config().await {
            Ok(stream) => stream,
            Err(error) => {
                adx_observability::warn!(%error, "access configuration watch connect failed");
                return false;
            }
        };
        tokio::pin!(stream);
        let mut resync = self.control.resync_requests();
        let _ = resync.borrow_and_update();
        let mut first = true;
        loop {
            let message = tokio::select! {
                message = stream.message() => message,
                _ = resync.changed() => {
                    adx_observability::info!(
                        "access configuration watch restarts: the node registered an execution"
                    );
                    return false;
                }
            };
            match message {
                Ok(Some(frame)) => {
                    // A data plane that restarted holds no entry. Its
                    // control socket identifies it, so the change is seen
                    // whether or not a frame caught the interruption.
                    let current = self.control.instance();
                    if current != instance {
                        if instance.is_some() && current.is_none() {
                            return false;
                        }
                        adx_observability::info!(
                            "Egress data plane replaced; rebuilding its state"
                        );
                        return true;
                    }
                    let full_snapshot = first;
                    if self.forward(frame, full_snapshot).await.is_err() {
                        return false;
                    }
                    first = false;
                }
                Ok(None) => return false,
                Err(error) => {
                    adx_observability::warn!(%error, "access configuration watch stream ended");
                    return false;
                }
            }
        }
    }

    /// Replay the node's runtime bindings onto the data plane and report
    /// the instance that took them; `None` when no socket file exists.
    async fn rebuild(&self) -> std::result::Result<Option<DataPlaneInstance>, adx_core::Error> {
        let instance = self.control.instance();
        self.node.replay_egress_adoption().await?;
        Ok(instance)
    }

    /// Forward one frame. The data plane validates it before installing
    /// anything; a rejected or undelivered frame fails the session, so the
    /// next session's full first frame resynchronizes the data plane.
    async fn forward(
        &self,
        frame: pb::AccessConfigFrame,
        full_snapshot: bool,
    ) -> Result<(), adx_core::Error> {
        let lease = frame.session_valid_until_unix_ms;
        match self
            .control
            .push_access_frame(lease, frame.environments, full_snapshot)
            .await
        {
            Ok((entries, released)) => {
                self.node.observe_access_entries(&entries, &released);
                Ok(())
            }
            Err(error) => {
                adx_observability::warn!(
                    %error,
                    "access configuration frame rejected; reconnecting for a full frame"
                );
                Err(error)
            }
        }
    }
}
