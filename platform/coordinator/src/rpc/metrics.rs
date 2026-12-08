use super::*;

/// Incremental Node observations plus shared scheduler publication handles.
/// Scrapes never acquire State or ask a background task to copy it.
pub(super) struct Published {
    scheduler: std::sync::RwLock<Arc<crate::PublishedSchedulerMetrics>>,
    nodes: crate::published_metrics::PublishedMap<NodeObservation>,
}

struct NodeObservation {
    shard_id: usize,
    live: Option<(bool, tokio::time::Instant)>,
    unconfirmed_since: Option<tokio::time::Instant>,
}

type NodeMetrics = (String, usize, bool, Option<(bool, u64)>);

impl Published {
    pub(super) fn new(scheduler: &Coordinator) -> Self {
        Self {
            scheduler: std::sync::RwLock::new(scheduler.published_metrics()),
            nodes: Default::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn replace_scheduler(&self, scheduler: &Coordinator) -> Result<()> {
        let retired = std::mem::replace(
            &mut *self.scheduler.write().map_err(|_| {
                Error::Unavailable("scheduler metrics publication unavailable".into())
            })?,
            scheduler.published_metrics(),
        );
        drop(retired);
        Ok(())
    }

    pub(super) fn install(&self, prepared: &Self) -> Result<()> {
        {
            let mut current = self.scheduler.write().map_err(|_| {
                Error::Unavailable("scheduler metrics publication unavailable".into())
            })?;
            let mut next = prepared
                .scheduler
                .write()
                .map_err(|_| Error::Unavailable("prepared scheduler metrics unavailable".into()))?;
            std::mem::swap(&mut *current, &mut *next);
            self.nodes.swap(&prepared.nodes);
        }
        Ok(())
    }

    pub(super) fn observe_node(
        &self,
        id: &str,
        node: &StoredNode,
        live: Option<&LiveNode>,
        recovering: Option<&RecoveryWatch>,
    ) {
        self.nodes.insert(
            id.to_owned(),
            NodeObservation {
                shard_id: node.shard_id,
                live: live.map(|live| (live.expired, live.last_seen)),
                unconfirmed_since: recovering.map(|watch| watch.since),
            },
        );
    }

    pub(super) fn remove_node(&self, id: &str) {
        self.nodes.remove(id);
    }

    fn scheduler(&self) -> Result<Arc<crate::PublishedSchedulerMetrics>> {
        self.scheduler
            .read()
            .map(|view| Arc::clone(&view))
            .map_err(|_| Error::Unavailable("scheduler metrics publication unavailable".into()))
    }

    fn nodes(&self, timeout: Duration) -> Vec<NodeMetrics> {
        self.nodes
            .snapshot()
            .into_iter()
            .map(|(id, node)| {
                let heartbeat = node.live.map(|(expired, seen)| {
                    (
                        expired || seen.elapsed() >= timeout,
                        seen.elapsed().as_secs(),
                    )
                });
                let unavailable = heartbeat.is_none_or(|(expired, _)| expired)
                    || node
                        .unconfirmed_since
                        .is_some_and(|since| since.elapsed() >= timeout);
                (id, node.shard_id, unavailable, heartbeat)
            })
            .collect()
    }
}

fn verify_recovery(lifecycle: &lifecycle::Lifecycle, epoch: u64, generation: u64) -> Result<()> {
    let view = lifecycle.recovery_view()?;
    if !view.healthy || view.epoch != epoch || view.generation != generation {
        return Err(Error::Unavailable(
            "Coordinator metrics crossed authoritative recovery".into(),
        ));
    }
    Ok(())
}

impl CoordinatorRpc {
    /// Current per-Environment inventory for the optional short-retention store.
    pub async fn environment_metrics(&self) -> Result<String> {
        let lifecycle = Arc::clone(&self.0.lifecycle);
        let recovery = lifecycle.recovery_view()?;
        verify_recovery(&lifecycle, recovery.epoch, recovery.generation)?;
        tokio::task::spawn_blocking(move || {
            let mut out = adx_observability::metrics::Text::default();
            for stored in lifecycle.environments.values() {
                let name = if stored.invalidated {
                    "Invalidated".to_owned()
                } else if stored
                    .recovery
                    .as_ref()
                    .is_some_and(|recovery| recovery.pending)
                {
                    "Recovering".to_owned()
                } else {
                    stored
                        .result
                        .as_ref()
                        .map_or("Reserved".to_owned(), |record| {
                            format!("{:?}", record.state)
                        })
                };
                out.gauge(
                    "adx_environment_info",
                    &[
                        ("environment_id", stored.spec.id.clone()),
                        ("node_id", stored.assignment.node_id.clone()),
                        ("state", name),
                    ],
                    1,
                );
            }
            verify_recovery(&lifecycle, recovery.epoch, recovery.generation)?;
            Ok(out.finish())
        })
        .await
        .map_err(|_| Error::Unavailable("Coordinator inventory metrics task failed".into()))?
    }

    /// Read the current in-memory committed directory and scheduler ledgers.
    /// Never query Redis or block lifecycle RPCs waiting for a metrics scrape.
    pub async fn metrics(&self) -> Result<String> {
        let lifecycle = Arc::clone(&self.0.lifecycle);
        let recovery = lifecycle.recovery_view()?;
        verify_recovery(&lifecycle, recovery.epoch, recovery.generation)?;
        let session = self.0.session.clone();
        let service = self.clone();
        tokio::task::spawn_blocking(move || {
            let published = service.0.metrics.scheduler()?;
            let scheduler = published.snapshot();
            let queued = published.pending_times();
            let nodes = service.0.metrics.nodes(service.0.heartbeat_timeout);
            let unavailable = nodes
                .iter()
                .filter(|(_, _, unavailable, _)| *unavailable)
                .map(|(id, _, _, _)| id.clone())
                .collect();
            let mut out = scheduler.metrics_excluding(&unavailable);
            let states = [
                "Pending",
                "Reserved",
                "Starting",
                "Running",
                "Pausing",
                "Paused",
                "Resuming",
                "Deleting",
                "Failed",
                "Invalidated",
                "Recovering",
            ];
            let mut counts: BTreeMap<(usize, String, String), u64> = BTreeMap::new();
            for (id, shard_id, unavailable, heartbeat) in &nodes {
                for name in states {
                    counts.insert((*shard_id, id.clone(), name.into()), 0);
                }
                let labels = [("shard_id", shard_id.to_string()), ("node_id", id.clone())];
                out.gauge(
                    "adx_coordinator_node_reachable",
                    &labels,
                    u64::from(!*unavailable),
                );
                if let Some((expired, age)) = heartbeat {
                    out.gauge(
                        "adx_coordinator_node_heartbeat_timeout",
                        &labels,
                        u64::from(*expired),
                    );
                    out.gauge("adx_coordinator_node_heartbeat_age_seconds", &labels, *age);
                }
            }
            for environment in lifecycle.environments.values() {
                let name = if environment.invalidated {
                    "Invalidated".into()
                } else if environment.recovery.as_ref().is_some_and(|r| r.pending) {
                    "Recovering".into()
                } else {
                    environment
                        .result
                        .as_ref()
                        .map_or("Reserved".into(), |r| format!("{:?}", r.state))
                };
                *counts
                    .entry((
                        environment.assignment.shard_id,
                        environment.assignment.node_id.clone(),
                        name,
                    ))
                    .or_default() += 1;
            }
            for ((shard, node, state), count) in counts {
                out.gauge(
                    "adx_coordinator_environments",
                    &[
                        ("shard_id", shard.to_string()),
                        ("node_id", node),
                        ("state", state),
                    ],
                    count,
                );
            }
            let mut output = out.finish();
            output.push_str(&format!(
                "# TYPE adx_environment_created_total counter\nadx_environment_created_total {}\n",
                service.0.created.load(std::sync::atomic::Ordering::Relaxed)
            ));
            output.push_str(&service.business_metrics(&queued, &lifecycle)?);
            output.push_str(&session.publication_metrics()?);
            verify_recovery(&lifecycle, recovery.epoch, recovery.generation)?;
            Ok(output)
        })
        .await
        .map_err(|_| Error::Unavailable("Coordinator metrics task failed".into()))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn blocked_metrics_formatting_leaves_state_and_the_async_executor_available() {
        let redis = super::super::cancellation_test_redis::Redis::new().await;
        let store = crate::storage::RedisStore::connect(
            &redis.url,
            "metrics-blocking-boundary",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let rpc = CoordinatorRpc::new(
            store.begin(1).await.unwrap(),
            Placement::Spread,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let lifecycle = {
            let state = rpc.0.state.lock().await;
            tokio::time::timeout(Duration::from_secs(5), rpc.environment_metrics())
                .await
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), rpc.metrics())
                .await
                .unwrap()
                .unwrap();
            Arc::clone(&state.lifecycle)
        };
        for inventory in [true, false] {
            let directory = Arc::clone(&lifecycle);
            let (locked, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let holder = std::thread::spawn(move || {
                directory.environments.update("formatting-barrier", |_| {
                    locked.send(()).unwrap();
                    // Bound the failure case too: synchronous formatting on the
                    // current-thread runtime would otherwise deadlock this test.
                    let _ = wait.recv_timeout(Duration::from_secs(2));
                });
            });
            ready.await.unwrap();
            let service = rpc.clone();
            let mut scrape = tokio::spawn(async move {
                if inventory {
                    service.environment_metrics().await
                } else {
                    service.metrics().await
                }
            });
            tokio::select! {
                biased;
                result = &mut scrape => panic!("formatting passed the locked catalog: {result:?}"),
                _ = tokio::time::sleep(Duration::from_millis(20)) => (),
            }
            assert!(rpc.0.state.try_lock().is_ok(), "formatting retained State");
            release.send(()).unwrap();
            holder.join().unwrap();
            scrape.await.unwrap().unwrap();
        }
    }

    fn queued_spec(id: &str) -> EnvironmentSpec {
        serde_json::from_value(serde_json::json!({
            "id": id, "tenant_id": "tenant", "image": "image", "runtime_class": "runsc",
            "priority": 0, "resources": {"cpu_millis": 1, "memory_bytes": 1, "disk_bytes": 0}
        }))
        .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn metrics_scrape_large_published_queue_while_state_is_held_without_republication() {
        let redis = super::super::cancellation_test_redis::Redis::new().await;
        let rpc = CoordinatorRpc::new(
            redis.store().await.begin(1).await.unwrap(),
            Placement::Spread,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let mut state = rpc.0.state.lock().await;
        for index in 0..10_000 {
            state
                .scheduler
                .submit(queued_spec(&format!("queued-{index:05}")))
                .unwrap();
        }
        let published = rpc.0.metrics.scheduler().unwrap();
        let changes = published.pending_changes();
        assert_eq!(published.pending_times().len(), 10_000);
        for _ in 0..3 {
            let text = tokio::time::timeout(Duration::from_secs(10), rpc.metrics())
                .await
                .unwrap()
                .unwrap();
            assert!(text.contains("adx_coordinator_queued_requests{shard_id=\"0\"} 10000"));
            assert!(text.contains("adx_environment_creating{state=\"queued\"} 10000"));
            tokio::time::timeout(Duration::from_secs(5), rpc.environment_metrics())
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(
            published.pending_changes(),
            changes,
            "scrapes must never refresh the queue under State"
        );
        assert!(state.scheduler.cancel_pending("queued-05000"));
        assert_eq!(
            published.pending_changes(),
            changes + 1,
            "one cancellation publishes only one removal"
        );
        state.scheduler.submit(queued_spec("new-queued")).unwrap();
        assert_eq!(
            published.pending_changes(),
            changes + 2,
            "one admission publishes only one new queue time"
        );
        let times: BTreeMap<_, _> = published.pending_times().into_iter().collect();
        assert_eq!(times.len(), 10_000);
        assert!(!times.contains_key("queued-05000"));
        assert!(times["new-queued"] > 0);
        assert_eq!(state.scheduler.pending(0).unwrap(), times.len());
    }

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn metrics_reject_a_recovery_generation_change_during_inventory_formatting() {
        let redis = super::super::cancellation_test_redis::Redis::new().await;
        let rpc = CoordinatorRpc::new(
            redis.store().await.begin(1).await.unwrap(),
            Placement::Spread,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        for inventory in [true, false] {
            let lifecycle = rpc.0.lifecycle.clone();
            let (locked, ready) = oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let holder = std::thread::spawn(move || {
                lifecycle
                    .environments
                    .update("metrics-recovery-barrier", |_| {
                        locked.send(()).unwrap();
                        let _ = wait.recv_timeout(Duration::from_secs(5));
                    });
            });
            ready.await.unwrap();
            let service = rpc.clone();
            let mut scrape = tokio::spawn(async move {
                if inventory {
                    service.environment_metrics().await
                } else {
                    service.metrics().await
                }
            });
            tokio::select! {
                biased;
                result = &mut scrape => panic!("scrape passed a held inventory shard: {result:?}"),
                _ = tokio::time::sleep(Duration::from_millis(20)) => (),
            }
            let view = rpc.0.lifecycle.recovery_view().unwrap();
            rpc.0
                .lifecycle
                .publish_recovery_view(view.epoch, view.generation + 1, true);
            release.send(()).unwrap();
            holder.join().unwrap();
            assert!(matches!(scrape.await.unwrap(), Err(Error::Unavailable(_))));
        }
    }

    #[test]
    fn a_poisoned_scheduler_publication_fails_closed() {
        let scheduler = Coordinator::new(1, Placement::Spread).unwrap();
        let published = Arc::new(Published::new(&scheduler));
        let writer = published.clone();
        assert!(std::thread::spawn(move || {
            let _held = writer.scheduler.write().unwrap();
            panic!("poison scheduler publication");
        })
        .join()
        .is_err());
        assert!(matches!(
            published.replace_scheduler(&scheduler),
            Err(Error::Unavailable(_))
        ));
        assert!(matches!(published.scheduler(), Err(Error::Unavailable(_))));
    }
}
