mod inventory;
#[cfg(test)]
mod inventory_tests;

use super::*;
use crate::metrics::EnvironmentMetricsConfig;
use inventory::Inventory;

/// Incremental Node observations plus shared scheduler publication handles.
/// Scrapes never acquire State or ask a background task to copy it.
pub(super) struct Published {
    pub(super) scaling: crate::published_metrics::PublishedMap<crate::scaling::Gauges>,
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
            scaling: Default::default(),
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

pub(super) fn verify_recovery(
    lifecycle: &lifecycle::Lifecycle,
    epoch: u64,
    generation: u64,
) -> Result<()> {
    let view = lifecycle.recovery_view()?;
    if !view.healthy || view.epoch != epoch || view.generation != generation {
        return Err(Error::Unavailable(
            "Coordinator metrics crossed authoritative recovery".into(),
        ));
    }
    Ok(())
}

impl StoredEnvironment {
    /// Use the same state precedence in the inventory and the aggregate counts.
    pub(super) fn metric_state(&self) -> String {
        if self.invalidated {
            "Invalidated".into()
        } else if self.recovery.as_ref().is_some_and(|r| r.pending) {
            "Recovering".into()
        } else {
            self.result
                .as_ref()
                .map_or_else(|| "Reserved".into(), |r| format!("{:?}", r.state))
        }
    }
}

impl CoordinatorRpc {
    /// Current per-Environment inventory for the optional short-retention store.
    pub async fn environment_metrics(&self) -> Result<String> {
        self.environment_metrics_with(Default::default()).await
    }

    pub(crate) async fn environment_metrics_with(
        &self,
        config: EnvironmentMetricsConfig,
    ) -> Result<String> {
        let lifecycle = Arc::clone(&self.0.lifecycle);
        let recovery = lifecycle.recovery_view()?;
        verify_recovery(&lifecycle, recovery.epoch, recovery.generation)?;
        tokio::task::spawn_blocking(move || {
            let mut out = Inventory::new(config);
            for stored in lifecycle.environments.values() {
                out.push(&stored);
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
            let queued = published.pending_summary();
            let summary = lifecycle.environments.observation_summary();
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
            for (key, count) in &summary.states {
                *counts.entry(key.clone()).or_default() += count;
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
            output.push_str(&service.business_metrics(queued, &summary)?);
            let mut scaling = adx_observability::metrics::Text::default();
            let now = adx_core::observation::now_millis().unwrap_or_default();
            for (pool, sample) in service.0.metrics.scaling.snapshot() {
                sample.write(&mut scaling, &pool, now);
            }
            output.push_str(&scaling.finish());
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
        {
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
            tokio::time::timeout(Duration::from_secs(1), rpc.metrics())
                .await
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(1), rpc.interruption_details(""))
                .await
                .unwrap()
                .unwrap();
            let service = rpc.clone();
            let mut scrape = tokio::spawn(async move { service.environment_metrics().await });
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

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn future_creation_times_expose_clock_skew_without_inventing_age_counts() {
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
        let mut value =
            serde_json::to_value(super::super::observability_load_tests::environment(0)).unwrap();
        value["creation"] = serde_json::json!({
            "request_id":"request", "result":"unsettled", "reason":null,
            "settled_at_unix_millis":null, "started_at_unix_millis":u64::MAX
        });
        rpc.0.lifecycle.environments.insert(
            "bench-000000".into(),
            serde_json::from_value(value).unwrap(),
        );
        let snapshots = rpc.0.lifecycle.environments.snapshot_calls();
        let state = rpc.0.state.lock().await;
        let text = rpc.metrics().await.unwrap();
        assert!(text.contains("adx_environment_create_wait_clock_skew{state=\"starting\"} 1"));
        assert!(!text.contains("adx_environment_create_wait_age_unknown{state=\"starting\"}"));
        assert!(!text.contains("adx_environment_create_oldest_wait_seconds{state=\"starting\"}"));
        assert_eq!(rpc.0.lifecycle.environments.snapshot_calls(), snapshots);
        drop(state);
        rpc.0.lifecycle.environments.remove("bench-000000");
        let text = rpc.metrics().await.unwrap();
        assert!(text.contains("adx_environment_create_wait_clock_skew{state=\"starting\"} 0"));
        assert!(text.contains("adx_environment_create_wait_age_unknown{state=\"starting\"} 0"));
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
        {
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
            let mut scrape = tokio::spawn(async move { service.environment_metrics().await });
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
    fn scale_environment(index: usize) -> StoredEnvironment {
        let id = format!("scale-{index:06}");
        let mut value: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "spec": {"id": id, "tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
                "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}},
            "assignment":{"environment_id":id,"node_id":format!("node-{}",index%1000),"shard_id":0,"generation":1,"devices":[]},
            "creation_generation":1,"result":null
        })).unwrap();
        value.spec.scheduling.labels.insert(
            "jobid".into(),
            format!("00000000-0000-0000-0000-{:012}", index % 1000),
        );
        // All entries participate in the broad index; only one has reason oom.
        value.last_interruption = Some(serde_json::from_value(serde_json::json!({
            "event_id":format!("event-{index}"),"detected_at_unix_millis":1000,"assignment_generation":1,
            "runtime_id":"runtime","worker_id":value.assignment.node_id,"reason":if index==99999 {"oom"} else {"unknown"},
            "evidence_source":"coordinator","exit_code":null,"detail":"scale",
            "incident_id":null,"occurred_at_unix_millis":null,"recovery_state":"waiting","recovery_kind":"none",
            "recovery_worker_id":null,"recovery_runtime_id":null,"resolved_at_unix_millis":null
        })).unwrap());
        value
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn hundred_thousand_shared_observations_and_sparse_pages() {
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
        let catalog = &rpc.0.lifecycle.environments;
        let rss_before = super::super::observability_load_tests::rss_kib();
        let build = std::time::Instant::now();
        for i in 0..100_000 {
            catalog.insert(format!("scale-{i:06}"), scale_environment(i));
        }
        eprintln!(
            "observability populate_100k_ms={} rss_before_kib={rss_before:?} rss_after_kib={:?}",
            build.elapsed().as_millis(),
            super::super::observability_load_tests::rss_kib()
        );
        let calls = catalog.snapshot_calls();
        let state = rpc.0.state.lock().await;
        for readers in [1, 8] {
            let start = std::time::Instant::now();
            let mut tasks = Vec::new();
            for _ in 0..readers {
                let rpc = rpc.clone();
                tasks.push(tokio::spawn(async move {
                    for _ in 0..5 {
                        let text = rpc.metrics().await.unwrap();
                        assert!(
                            text.contains("adx_environment_creating{state=\"starting\"} 100000")
                        );
                    }
                }));
            }
            for task in tasks {
                task.await.unwrap();
            }
            eprintln!(
                "observability readers={readers} scrapes={} elapsed_us={}",
                readers * 5,
                start.elapsed().as_micros()
            );
        }
        let sparse = rpc
            .interruption_details("reason=oom&include_resolved=true")
            .await
            .unwrap();
        assert_eq!(sparse["items"].as_array().unwrap().len(), 1);
        assert_eq!(sparse["scanned_candidates"], 1);
        assert_eq!(sparse["total_environments"], 1);
        let first = rpc
            .interruption_details("worker_id=node-999&include_resolved=true&limit=9")
            .await
            .unwrap();
        let mut ids = BTreeSet::new();
        let mut next = first;
        loop {
            for item in next["items"].as_array().unwrap() {
                assert!(ids.insert(item["environment_id"].as_str().unwrap().to_owned()));
            }
            let Some(cursor) = next["next_cursor"].as_str() else {
                break;
            };
            let query = url::form_urlencoded::Serializer::new(String::new())
                .append_pair("worker_id", "node-999")
                .append_pair("include_resolved", "true")
                .append_pair("limit", "9")
                .append_pair("cursor", cursor)
                .finish();
            next = rpc.interruption_details(&query).await.unwrap();
        }
        assert_eq!(ids.len(), 100);

        let empty = rpc.interruption_details("since=999999").await.unwrap();
        assert_eq!(empty["items"].as_array().unwrap().len(), 0);
        assert_eq!(empty["scanned_candidates"], 1024);
        assert!(empty["next_cursor"].is_string());
        assert!(empty["total_environments"].is_null());
        assert_eq!(
            catalog.snapshot_calls(),
            calls,
            "scrapers must not snapshot the catalog"
        );
        let summary = catalog.observation_summary();
        assert_eq!(summary.starting, 100000);
        let start = std::time::Instant::now();
        for i in 0..1000 {
            catalog.insert(format!("scale-{i:06}"), scale_environment(i));
        }
        eprintln!(
            "observability duplicate_1000_us={}",
            start.elapsed().as_micros()
        );
        assert_eq!(catalog.observation_summary().starting, 100000);
        // Check cardinality and scrape cost with State still held.
        for (export_environment_labels, expected) in [(false, 0), (true, 100_000)] {
            let config = EnvironmentMetricsConfig {
                export_environment_labels,
                ..Default::default()
            };
            let start = std::time::Instant::now();
            let text = rpc.environment_metrics_with(config).await.unwrap();
            eprintln!(
                "inventory_100k labels={export_environment_labels} elapsed_us={} bytes={}",
                start.elapsed().as_micros(),
                text.len()
            );
            assert_eq!(text.matches("adx_environment_info{").count(), 100_000);
            assert_eq!(text.matches("label_jobid=").count(), expected);
        }
        drop(state);
        // A prepared authoritative rebuild replaces summaries with the directory.
        catalog.replace(BTreeMap::from([(
            "scale-000001".into(),
            scale_environment(1),
        )]));
        assert_eq!(catalog.observation_summary().starting, 1);
        assert_eq!(
            catalog
                .observation_totals(&("unresolved".into(), "".into()))
                .0,
            1
        );
    }
    #[tokio::test(flavor = "current_thread")]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn redis_outage_retains_counters_and_exposes_cache_age() {
        let mut redis = super::super::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let client = redis::Client::open(redis.url.as_str()).unwrap();
        let mut admin = client.get_multiplexed_async_connection().await.unwrap();
        let counters = crate::storage::BusinessCounters {
            creations: [7, 0, 0],
            ..Default::default()
        };
        redis::cmd("HSET")
            .arg("adx:{test}:control:v1:business")
            .arg("retired:00")
            .arg(serde_json::to_string(&counters).unwrap())
            .query_async::<()>(&mut admin)
            .await
            .unwrap();
        let rpc = CoordinatorRpc::new(
            session,
            Placement::Spread,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        drop(admin);
        redis.crash();
        let _state = rpc.0.state.lock().await;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let text = tokio::time::timeout(Duration::from_secs(5), rpc.metrics())
            .await
            .unwrap()
            .unwrap();
        assert!(
            text.contains("adx_environment_owned_creation_results_total{outcome=\"success\"} 7\n")
        );
        let age = text
            .lines()
            .find_map(|line| line.strip_prefix("adx_observability_snapshot_age_seconds "))
            .unwrap()
            .parse::<f64>()
            .unwrap();
        assert!(age >= 1.0, "failed refresh must not reset cache age: {age}");
        eprintln!("observability redis_outage_cache_age_seconds={age} retained_creation_count=7 state_held=true");
        // On the current-thread executor no background refresh can interleave
        // these synchronous checks. Missing history must not become counter zero.
        *rpc.0.business.write().unwrap() = None;
        let summary = rpc.0.lifecycle.environments.observation_summary();
        assert!(matches!(
            rpc.business_metrics((0, None, None, 0), &summary),
            Err(Error::Unavailable(_))
        ));
    }
}
