//! Build one coalesced node directory for all WatchNodes subscribers.
use super::*;

type DirectoryStream =
    tokio_stream::wrappers::ReceiverStream<std::result::Result<pb::NodeDirectory, Status>>;

#[derive(Clone)]
pub(super) struct Published {
    at: tokio::time::Instant,
    frame: std::result::Result<Arc<pb::NodeDirectory>, Box<Status>>,
}

fn build(
    state: &State,
    timeout: Duration,
) -> std::result::Result<Arc<pb::NodeDirectory>, Box<Status>> {
    state.healthy().map_err(status)?;
    Ok(Arc::new(pb::NodeDirectory {
        epoch: state.session.epoch(),
        valid_for_millis: 2500,
        nodes: state
            .nodes
            .values()
            .filter(|node| {
                node.session.as_ref().is_some_and(|session| {
                    state
                        .live_claimant(&node.node.id, &session.id, timeout)
                        .is_ok()
                })
            })
            .filter_map(|node| {
                let (capacity, allocatable) = state.scheduler.node_resources(&node.node.id)?;
                let (capacity_devices, allocatable_devices) =
                    state.scheduler.node_devices(&node.node.id)?;
                Some(pb::NodeEndpoint {
                    capabilities: state.live.get(&node.node.id)?.report.capabilities.clone(),
                    node_id: node.node.id.clone(),
                    address: node.address.clone(),
                    relay_address: node.proxy_address.clone(),
                    session_id: node.session.as_ref()?.id.clone(),
                    capacity: Some(capacity.into()),
                    allocatable: Some(allocatable.into()),
                    labels: node.node.labels.clone().into_iter().collect(),
                    accepting_allocations: node.node.available && state.scale_open(&node.node.id),
                    capacity_devices: capacity_devices.into_iter().map(Into::into).collect(),
                    allocatable_devices: allocatable_devices.into_iter().map(Into::into).collect(),
                })
            })
            .collect(),
    }))
}

pub(super) fn start(owner: std::sync::Weak<Inner>) {
    tokio::spawn(async move {
        loop {
            let Some(owner) = owner.upgrade() else { break };
            let mut closing = owner.closing.subscribe();
            if *closing.borrow() {
                break;
            }
            let publish = async {
                if owner.node_directory.receiver_count() != 0 {
                    let state = owner.state.lock().await;
                    let frame = build(&state, owner.heartbeat_timeout);
                    drop(state);
                    owner.node_directory.send_replace(Some(Published {
                        at: tokio::time::Instant::now(),
                        frame,
                    }));
                }
                let next = tokio::time::Instant::now() + Duration::from_millis(100);
                tokio::select! {
                    _ = owner.changed.notified() => (),
                    _ = tokio::time::sleep(Duration::from_secs(1)) => (),
                }
                tokio::time::sleep_until(next).await;
            };
            tokio::select! {
                _ = closing.wait_for(|value| *value) => break,
                _ = publish => (),
            }
            // The task only owns a Weak handle between iterations.
            drop(owner);
        }
    });
}

pub(super) fn subscribe(
    owner: &Arc<Inner>,
) -> std::result::Result<Response<DirectoryStream>, Box<Status>> {
    let mut closing = owner.closing.subscribe();
    if *closing.borrow() {
        return Err(Box::new(Status::unavailable("Coordinator shutting down")));
    }
    let mut published = owner.node_directory.subscribe();
    // A new subscriber needs a publication after subscription, not a cached
    // frame from before registration. All join the same coalesced refresh.
    published.borrow_and_update();
    owner.changed.notify_waiters();
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        let forward = async {
            loop {
                tokio::select! {
                    _ = tx.closed() => break,
                    result = published.changed() => { if result.is_err() { break; } },
                }
                let current = published.borrow_and_update().clone();
                if let Some(current) = current {
                    let frame = current.frame.and_then(|frame| {
                        let age =
                            u64::try_from(current.at.elapsed().as_millis()).unwrap_or(u64::MAX);
                        if age >= frame.valid_for_millis {
                            return Err(Box::new(Status::unavailable("node directory expired")));
                        }
                        let mut frame = (*frame).clone();
                        frame.valid_for_millis -= age;
                        Ok(frame)
                    });
                    let failed = frame.is_err();
                    if tx.send(frame.map_err(|error| *error)).await.is_err() || failed {
                        break;
                    }
                }
            }
        };
        tokio::select! {
            _ = closing.wait_for(|value| *value) => (),
            _ = forward => (),
        }
    });
    Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
        rx,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_stream::StreamExt;

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn capabilities_follow_only_the_current_live_report() {
        use pb::coordinator_service_server::CoordinatorService;
        let (_redis, rpc) = crate::rpc::inspect_node_tests::fixture(false).await;
        rpc.0
            .state
            .lock()
            .await
            .live
            .get_mut("node")
            .unwrap()
            .inspected = true;
        for (sequence, advertised) in [(2, vec!["inline-access-v1".to_owned()]), (3, vec![])] {
            let mut heartbeat = node_failure_tests::report("node");
            heartbeat.heartbeat_sequence = sequence;
            heartbeat.capabilities.clone_from(&advertised);
            rpc.register_node(node_failure_tests::request("node", heartbeat))
                .await
                .unwrap();
            let mut state = rpc.0.state.lock().await;
            let frame = build(&state, rpc.0.heartbeat_timeout).unwrap();
            assert_eq!(frame.nodes[0].capabilities, advertised);
            state.live.get_mut("node").unwrap().session = "replacement".into();
            assert!(build(&state, rpc.0.heartbeat_timeout)
                .unwrap()
                .nodes
                .is_empty());
            state.live.get_mut("node").unwrap().session = "boot".into();
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn subscribers_share_publication_and_do_not_rebuild_under_state() {
        let (_redis, rpc) = crate::rpc::inspect_node_tests::fixture(false).await;
        let mut published = rpc.0.node_directory.subscribe();
        while published.borrow().is_none() {
            published.changed().await.unwrap();
        }
        let current = published.borrow().clone().unwrap();
        let state = rpc.0.state.lock().await;
        let receivers: Vec<_> = (0..8).map(|_| rpc.0.node_directory.subscribe()).collect();
        for receiver in receivers {
            assert!(Arc::ptr_eq(
                current.frame.as_ref().unwrap(),
                receiver.borrow().as_ref().unwrap().frame.as_ref().unwrap()
            ));
        }
        // State stays held while every RPC subscriber receives this frame.
        for _ in 0..8 {
            let mut stream = subscribe(&rpc.0).unwrap().into_inner();
            rpc.0.node_directory.send_replace(Some(current.clone()));
            let frame = tokio::time::timeout(Duration::from_secs(1), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(frame.nodes, current.frame.as_ref().unwrap().nodes);
        }
        let mut stream = subscribe(&rpc.0).unwrap().into_inner();
        rpc.0.node_directory.send_replace(Some(Published {
            at: tokio::time::Instant::now() - Duration::from_secs(3),
            frame: current.frame,
        }));
        assert_eq!(
            stream.next().await.unwrap().unwrap_err().code(),
            tonic::Code::Unavailable
        );
        drop(state);
    }
}
