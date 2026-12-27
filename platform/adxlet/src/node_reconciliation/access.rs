//! Directed access configuration reconciliation over the node's controller
//! handles. InspectNode advertises the Coordinator's desired and applied
//! revisions; mismatches fetch resolved configurations through
//! BatchGetAccessConfig, apply them serially through the owning controller,
//! and report effective results through ReportAccessApplied.

use super::*;
use crate::{AccessAppliedReport, AccessConfigQuery};
use adx_core::{EnvironmentRecord, EnvironmentState};
use std::collections::BTreeMap;

async fn bounded<T>(
    timeout: Duration,
    future: impl Future<Output = adx_core::Result<T>>,
) -> Result<T, Status> {
    tokio::time::timeout(timeout, future)
        .await
        .map_err(|_| Status::deadline_exceeded("access reconciliation RPC timed out"))?
        .map_err(status)
}

struct PendingConfig {
    inspection: pb::NodeAccessInspection,
    handle: crate::EnvironmentHandle,
    record: EnvironmentRecord,
}

fn log_error(environment_id: &str, error: &adx_core::Error) {
    adx_observability::warn!(environment_id = %environment_id, %error, "access reconciliation apply deferred");
}

/// Supply resolved configurations to the data plane before startup recovery
/// runs each running policy-managed controller. The controller start gate
/// then installs from staged truth fail-closed.
pub(super) async fn stage_recovery_access(
    manager: &Adxlet,
    records: &[EnvironmentRecord],
    inspections: &[pb::NodeAccessInspection],
    timeout: Duration,
) -> Result<(), Status> {
    let Some(control) = manager.services.egress.as_ref() else {
        return Ok(());
    };
    let by_id: BTreeMap<&str, &pb::NodeAccessInspection> = inspections
        .iter()
        .map(|inspection| (inspection.environment_id.as_str(), inspection))
        .collect();
    let mut queries = Vec::new();
    for record in records {
        if record.state != adx_core::EnvironmentState::Running
            || record.spec.policy_access.is_none()
        {
            continue;
        }
        let Some(inspection) = by_id.get(record.spec.id.as_str()).copied() else {
            continue;
        };
        if inspection.creation_generation == 0 || inspection.creation_request_id.is_empty() {
            continue;
        }
        let state = bounded(timeout, control.access_state(&record.spec.id)).await?;
        if let Some(state) = state.as_ref() {
            if state.creation_generation > inspection.creation_generation {
                continue;
            }
            if state.creation_generation < inspection.creation_generation
                || state.creation_request_id != inspection.creation_request_id
            {
                let _ = control.drop_environment(&record.spec.id).await;
                manager.services.access_targets.remove(&record.spec.id);
                manager.services.clear_access_applied(&record.spec.id);
            }
        }
        let access_revision = state
            .as_ref()
            .filter(|state| {
                state.creation_generation == inspection.creation_generation
                    && state.creation_request_id == inspection.creation_request_id
            })
            .map_or(inspection.desired_revision, |state| {
                state.access_revision.max(inspection.desired_revision)
            });
        queries.push(AccessConfigQuery {
            environment_id: record.spec.id.clone(),
            creation_generation: inspection.creation_generation,
            creation_request_id: inspection.creation_request_id.clone(),
            access_revision,
        });
    }
    if queries.is_empty() {
        return Ok(());
    }
    let configs = bounded(
        timeout,
        manager
            .services
            .sink
            .batch_get_access_config(queries.clone()),
    )
    .await?;
    for config in configs {
        let Some(query) = queries
            .iter()
            .find(|query| query.environment_id == config.environment_id)
        else {
            continue;
        };
        if config.creation_generation != query.creation_generation
            || config.creation_request_id != query.creation_request_id
            || config.access_revision != query.access_revision
        {
            continue;
        }
        manager
            .services
            .set_access_anchor(&config)
            .map_err(status)?;
        let adopted = bounded(timeout, control.stage_access(config.clone())).await?;
        if adopted == config.access_revision {
            manager.services.access_targets.set_config(&config);
        }
    }
    Ok(())
}

/// Compare local data-plane/controller state with InspectNode access metadata
/// and converge through directed configuration application.
pub(super) async fn reconcile_access(
    manager: &Adxlet,
    inspections: &[pb::NodeAccessInspection],
) -> Result<(), Status> {
    let Some(control) = manager.services.egress.as_ref() else {
        return Ok(());
    };
    let timeout = manager.services.operation_timeout;
    let mut queries = Vec::new();
    let mut pending: BTreeMap<String, PendingConfig> = BTreeMap::new();
    let mut reports = Vec::new();
    for inspection in inspections {
        if inspection.creation_generation == 0 || inspection.creation_request_id.is_empty() {
            continue;
        }
        let controller = manager
            .environments
            .lock()
            .map_err(|_| Status::internal("environment registry unavailable"))?
            .get(&inspection.environment_id)
            .cloned();
        let Some((_, _, handle)) = controller else {
            continue;
        };
        let (record, _) = handle.view();
        if record.state != EnvironmentState::Running || record.spec.policy_access.is_none() {
            continue;
        }
        let state = bounded(timeout, control.access_state(&record.spec.id)).await?;
        let marker = manager.services.access_applied(&record.spec.id);
        let stale_anchor = state.as_ref().is_some_and(|state| {
            state.creation_generation < inspection.creation_generation
                || (state.creation_generation == inspection.creation_generation
                    && state.creation_request_id != inspection.creation_request_id)
        }) || marker.as_ref().is_some_and(|marker| {
            marker.generation < inspection.creation_generation
                || (marker.generation == inspection.creation_generation
                    && marker.request_id != inspection.creation_request_id)
        });
        if stale_anchor {
            let _ = control.drop_environment(&record.spec.id).await;
            manager.services.access_targets.remove(&record.spec.id);
            manager.services.clear_access_applied(&record.spec.id);
        }
        let state_ok = !stale_anchor
            && state.as_ref().is_some_and(|state| {
                state.active
                    && state.creation_generation == inspection.creation_generation
                    && state.creation_request_id == inspection.creation_request_id
                    && state.access_revision >= inspection.desired_revision
                    && state.applied_revision == state.access_revision
            });
        let marker_ok = !stale_anchor
            && marker.as_ref().is_some_and(|marker| {
                marker.generation == inspection.creation_generation
                    && marker.request_id == inspection.creation_request_id
                    && marker.runtime_id == record.runtime.id
                    && marker.ownership_generation == record.assignment.generation
                    && marker.access_revision
                        == state
                            .as_ref()
                            .map_or(marker.access_revision, |state| state.access_revision)
            });
        if state_ok && marker_ok {
            let applied_revision = state.as_ref().map_or(0, |state| state.applied_revision);
            let coordinator_current = inspection.applied_revision >= applied_revision
                && inspection.runtime_id.as_deref() == Some(record.runtime.id.as_str())
                && inspection.ownership_generation == record.assignment.generation;
            if !coordinator_current {
                reports.push(AccessAppliedReport {
                    environment_id: record.spec.id.clone(),
                    creation_generation: inspection.creation_generation,
                    creation_request_id: inspection.creation_request_id.clone(),
                    runtime_id: record.runtime.id.clone(),
                    ownership_generation: record.assignment.generation,
                    access_revision: applied_revision,
                });
            }
            continue;
        }
        let access_revision = state
            .as_ref()
            .filter(|state| {
                state.creation_generation == inspection.creation_generation
                    && state.creation_request_id == inspection.creation_request_id
                    && state.access_revision > inspection.desired_revision
            })
            .map_or(inspection.desired_revision, |state| state.access_revision);
        queries.push(AccessConfigQuery {
            environment_id: record.spec.id.clone(),
            creation_generation: inspection.creation_generation,
            creation_request_id: inspection.creation_request_id.clone(),
            access_revision,
        });
        pending.insert(
            record.spec.id.clone(),
            PendingConfig {
                inspection: inspection.clone(),
                handle,
                record,
            },
        );
    }
    if !queries.is_empty() {
        let configs = bounded(
            timeout,
            manager
                .services
                .sink
                .batch_get_access_config(queries.clone()),
        )
        .await?;
        for config in configs {
            let Some(meta) = pending.remove(&config.environment_id) else {
                continue;
            };
            if config.creation_generation != meta.inspection.creation_generation
                || config.creation_request_id != meta.inspection.creation_request_id
            {
                continue;
            }
            manager
                .services
                .set_access_anchor(&config)
                .map_err(status)?;
            let result = meta
                .handle
                .apply_access_config(crate::controller::AccessApplyRequest {
                    assignment: meta.record.assignment.clone(),
                    creation_generation: config.creation_generation,
                    creation_request_id: config.creation_request_id.clone(),
                    runtime_id: meta.record.runtime.id.clone(),
                    ownership_generation: meta.record.assignment.generation,
                    config: config.clone(),
                })
                .await;
            match result {
                Ok(result) if result.applied_revision == config.access_revision => {
                    reports.push(AccessAppliedReport {
                        environment_id: config.environment_id,
                        creation_generation: config.creation_generation,
                        creation_request_id: config.creation_request_id,
                        runtime_id: result.runtime_id,
                        ownership_generation: result.ownership_generation,
                        access_revision: result.applied_revision,
                    });
                }
                Ok(_) => {}
                Err(error) => log_error(&config.environment_id, &error),
            }
        }
    }
    if !reports.is_empty() {
        bounded(
            timeout,
            manager.services.sink.report_access_applied(reports),
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod access_reconcile_tests {
    use super::*;
    use crate::egress_config::EgressSection;
    use crate::egress_control::EgressControl;
    use crate::{Durability, Readiness, Routes, RuntimeDriver, RuntimeObservation, StateSink};
    use adx_core::access_control::{
        AccessConfigEnvironment, HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy,
    };
    use adx_core::{Assignment, EnvironmentSpec, Resources};
    use async_trait::async_trait;
    use data_plane_gateway::egress_host::{EgressHost, EgressService};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[derive(Default)]
    struct Runtime;
    #[async_trait]
    impl RuntimeDriver for Runtime {
        async fn start(
            &self,
            _: crate::RuntimeLaunch<'_>,
            _: &str,
            _: u64,
            _: &[adx_core::scheduling::DeviceAllocation],
        ) -> adx_core::Result<std::net::IpAddr> {
            Ok("10.233.16.20".parse().unwrap())
        }
        async fn is_running(&self, _: &str) -> adx_core::Result<bool> {
            Ok(true)
        }
        async fn apply_network(&self, _: &str, spec: &EnvironmentSpec) -> adx_core::Result<()> {
            assert!(spec.policy_access.is_some());
            Ok(())
        }
        async fn remove(&self, _: &str) -> adx_core::Result<()> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct Hooks;
    #[async_trait]
    impl Readiness for Hooks {
        async fn wait_ready(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
            Ok(())
        }
    }
    #[async_trait]
    impl Routes for Hooks {
        async fn activate(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
            Ok(())
        }
        async fn retire(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
            Ok(())
        }
        async fn retire_orphan(&self, _: &RuntimeObservation) -> adx_core::Result<()> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct Sink {
        configs: Mutex<Vec<AccessConfigEnvironment>>,
        queries: Mutex<Vec<Vec<AccessConfigQuery>>>,
        reports: Mutex<Vec<Vec<AccessAppliedReport>>>,
    }
    #[async_trait]
    impl StateSink for Sink {
        async fn commit(&self, _: &EnvironmentRecord) -> adx_core::Result<Durability> {
            Ok(Durability::Published)
        }
        async fn batch_get_access_config(
            &self,
            requests: Vec<AccessConfigQuery>,
        ) -> adx_core::Result<Vec<AccessConfigEnvironment>> {
            let configs = self.configs.lock().unwrap().clone();
            self.queries.lock().unwrap().push(requests.clone());
            Ok(configs
                .into_iter()
                .filter(|config| {
                    requests.iter().any(|query| {
                        query.environment_id == config.environment_id
                            && query.access_revision == config.access_revision
                            && query.creation_generation == config.creation_generation
                            && query.creation_request_id == config.creation_request_id
                    })
                })
                .collect())
        }
        async fn report_access_applied(
            &self,
            reports: Vec<AccessAppliedReport>,
        ) -> adx_core::Result<()> {
            self.reports.lock().unwrap().push(reports);
            Ok(())
        }
    }

    async fn egress() -> (Arc<EgressControl>, tempfile::TempDir) {
        let directory = tempfile::tempdir().unwrap();
        let section: EgressSection =
            serde_json::from_value(serde_json::json!({ "endpoint": "0.0.0.0:0" })).unwrap();
        let node = section
            .embedded(&directory.path().join("route.sock"), Vec::new())
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = EgressHost::from_service(
            EgressService::from_listener(node.data_plane().cloned().unwrap(), listener)
                .await
                .unwrap(),
        );
        let socket = node.control_socket().to_path_buf();
        tokio::spawn(async move {
            let _ = host.run(std::future::pending::<()>()).await;
        });
        let control = Arc::new(EgressControl::new(socket, Duration::from_secs(2)).unwrap());
        for _ in 0..100 {
            if control.listener().await.is_ok() {
                return (control, directory);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("egress host did not start");
    }

    fn config(env: &str, revision: u64) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: env.into(),
            access_revision: revision,
            policies: vec![ResolvedAccessPolicy {
                id: "p1".into(),
                version: 1,
                expires_at_unix_ms: None,
                definition: PolicyDefinition {
                    id: "p1".into(),
                    rules: vec![PolicyRule {
                        id: "r1".into(),
                        match_: HttpMatch {
                            scheme: "https".into(),
                            host: "api.example.com".into(),
                            port: 443,
                            method: None,
                            path_exact: Some("/v1".into()),
                        },
                        credential_binding_ref: None,
                        monitors: Vec::new(),
                    }],
                },
            }],
            bindings: Vec::new(),
            creation_generation: 1,
            creation_request_id: "create-rec".into(),
        }
    }

    fn spec(env: &str) -> EnvironmentSpec {
        serde_json::from_value(serde_json::json!({
            "id": env,
            "tenant_id": "tenant",
            "image": "image",
            "runtime_class": "runc",
            "priority": 0,
            "resources": {"cpu_millis": 100, "memory_bytes": 1048576, "disk_bytes": 0},
            "policy_access": {}
        }))
        .unwrap()
    }

    fn assignment(env: &str) -> Assignment {
        Assignment {
            environment_id: env.into(),
            node_id: "n".into(),
            shard_id: 0,
            generation: 1,
            devices: Vec::new(),
        }
    }

    fn stage_pb(config: &AccessConfigEnvironment) -> pb::AccessConfigEnvironment {
        config.clone().into()
    }

    async fn running_node(
        env: &str,
    ) -> (
        Adxlet,
        Arc<Sink>,
        Arc<EgressControl>,
        tempfile::TempDir,
        EnvironmentRecord,
    ) {
        let sink = Arc::new(Sink::default());
        let (control, guard) = egress().await;
        let hooks = Arc::new(Hooks);
        let node = Adxlet::new(
            "n".into(),
            Arc::new(Runtime),
            hooks.clone(),
            hooks.clone(),
            sink.clone(),
        )
        .with_egress(control.clone())
        .unwrap();
        node.update_capacity(
            Resources {
                cpu_millis: 10000,
                memory_bytes: 1 << 30,
                disk_bytes: 0,
            },
            Duration::from_secs(60),
        )
        .unwrap();
        let handle = node.environment(spec(env), assignment(env)).unwrap();
        node.stage_directive_access(env, true, Some(stage_pb(&config(env, 1))))
            .await
            .unwrap();
        handle.create().await.unwrap();
        let record = handle.sync().await.unwrap().record;
        assert_eq!(record.state, EnvironmentState::Running);
        (node, sink, control, guard, record)
    }

    fn inspection(
        record: &EnvironmentRecord,
        desired_revision: u64,
        applied_revision: u64,
    ) -> pb::NodeAccessInspection {
        pb::NodeAccessInspection {
            environment_id: record.spec.id.clone(),
            creation_generation: 1,
            creation_request_id: "create-rec".into(),
            desired_revision,
            applied_revision,
            runtime_id: Some(record.runtime.id.clone()),
            ownership_generation: record.assignment.generation,
        }
    }

    #[tokio::test]
    async fn reconcile_applies_desired_revision_reports_and_handles_coordinator_lag() {
        let env = "env-rec";
        let (node, sink, control, _guard, record) = running_node(env).await;
        let state = control.access_state(env).await.unwrap().unwrap();
        assert_eq!(state.applied_revision, 1);

        sink.configs.lock().unwrap().push(config(env, 2));
        let desired = inspection(&record, 2, 1);
        reconcile_access(&node, std::slice::from_ref(&desired))
            .await
            .unwrap();
        let state = control.access_state(env).await.unwrap().unwrap();
        assert_eq!(state.access_revision, 2);
        assert_eq!(state.applied_revision, 2);
        assert_eq!(
            sink.queries.lock().unwrap().last().unwrap()[0].access_revision,
            2
        );
        let reports = sink.reports.lock().unwrap().clone();
        let report = reports
            .iter()
            .flatten()
            .find(|report| report.access_revision == 2)
            .unwrap();
        assert_eq!(report.runtime_id, record.runtime.id);
        assert_eq!(report.ownership_generation, record.assignment.generation);

        // Coordinator still advertises the old applied revision: the node
        // reports the effective result without refetching configuration.
        sink.queries.lock().unwrap().clear();
        sink.reports.lock().unwrap().clear();
        reconcile_access(&node, &[desired]).await.unwrap();
        assert!(sink.queries.lock().unwrap().is_empty());
        let reports = sink.reports.lock().unwrap().clone();
        assert!(reports
            .iter()
            .flatten()
            .any(|report| report.access_revision == 2));

        // A stale Coordinator desired revision never downgrades Relay.
        sink.queries.lock().unwrap().clear();
        sink.reports.lock().unwrap().clear();
        reconcile_access(&node, &[inspection(&record, 1, 2)])
            .await
            .unwrap();
        assert!(sink.queries.lock().unwrap().is_empty());
        assert!(sink.reports.lock().unwrap().is_empty());
        assert_eq!(
            control
                .access_state(env)
                .await
                .unwrap()
                .unwrap()
                .applied_revision,
            2
        );
    }

    #[tokio::test]
    async fn startup_prestage_supplies_truth_before_controller_recovery() {
        let env = "env-stage";
        let sink = Arc::new(Sink::default());
        sink.configs.lock().unwrap().push(config(env, 2));
        let (control, _guard) = egress().await;
        let hooks = Arc::new(Hooks);
        let node = Adxlet::new(
            "n".into(),
            Arc::new(Runtime),
            hooks.clone(),
            hooks.clone(),
            sink.clone(),
        )
        .with_egress(control.clone())
        .unwrap();
        let mut record: EnvironmentRecord = serde_json::from_value(serde_json::json!({
            "spec": spec(env),
            "assignment": assignment(env),
            "state": "Running",
            "revision": 1,
            "runtime": {"id": format!("{env}-1"), "ip": "10.233.16.20"},
            "resources_held": true,
            "restart_attempts": 0,
            "restart_pending": false,
            "execution_artifacts": []
        }))
        .unwrap();
        record.spec = spec(env);
        let inspection = pb::NodeAccessInspection {
            environment_id: env.into(),
            creation_generation: 1,
            creation_request_id: "create-rec".into(),
            desired_revision: 2,
            applied_revision: 0,
            runtime_id: Some(format!("{env}-1")),
            ownership_generation: 1,
        };
        stage_recovery_access(&node, &[record], &[inspection], Duration::from_secs(2))
            .await
            .unwrap();
        let state = control.access_state(env).await.unwrap().unwrap();
        assert_eq!(state.access_revision, 2);
        assert_eq!(sink.queries.lock().unwrap().len(), 1);
        assert_eq!(sink.queries.lock().unwrap()[0][0].access_revision, 2);
    }
}
