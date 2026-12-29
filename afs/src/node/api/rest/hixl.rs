//! HIXL backend status rendered for the Node REST endpoints.

use super::{CheckResult, Node};
use afs_transport::hixl::{ReadTransport, RuntimeStatus};
use serde_json::json;

#[cfg(feature = "ownerfs")]
pub(super) fn snapshot_metrics(node: &Node) {
    if let (Some(metrics), Some(runtime)) = (&node.hixl_metrics, &node.hixl_runtime) {
        metrics.snapshot(&runtime.status());
    }
}

pub(super) fn health(node: &Node) -> CheckResult {
    #[cfg(feature = "ownerfs")]
    {
        let runtime = node.hixl_runtime.as_ref();
        let status = runtime.map(|runtime| runtime.status());
        let infos = runtime.map(|runtime| runtime.infos()).unwrap_or_default();
        let lane_statuses = runtime
            .map(|runtime| runtime.lane_statuses())
            .unwrap_or_default();
        let mut check = hixl_check(
            &node.config.hixl,
            node.config.data_mode,
            node.config.ownerfs,
            status.as_ref(),
            &node.hixl_startup,
            &infos,
            &lane_statuses,
        );
        if let Some(reader) = node.hixl_reader.as_ref().and_then(std::sync::Weak::upgrade) {
            check.body["ownerfs_routing"] = reader.route_status();
        }
        check
    }
    #[cfg(not(feature = "ownerfs"))]
    hixl_check(
        &node.config.hixl,
        node.config.data_mode,
        node.config.ownerfs,
        None,
        &crate::node::HixlStartup::default(),
        &[],
        &[],
    )
}

fn actual_mode(status: &RuntimeStatus) -> &'static str {
    match status.transport {
        ReadTransport::AutoDirect => "unresolved",
        ReadTransport::Roce if status.relay_hbm_budget_bytes != 0 => "roce_relay",
        ReadTransport::Roce => "roce_direct",
        ReadTransport::UbCtp => "ub_ctp_direct",
        ReadTransport::Hccs => "hccs_relay",
        ReadTransport::HccsFabric => "hccs_fabric",
    }
}

#[cfg(feature = "ownerfs")]
fn protocol_version(status: Option<&RuntimeStatus>) -> Option<u32> {
    status.map(|_| crate::node::rpc::hixl::HIXL_PROTOCOL_VERSION)
}

#[cfg(not(feature = "ownerfs"))]
fn protocol_version(_: Option<&RuntimeStatus>) -> Option<u32> {
    None
}

fn set_topology(
    body: &mut serde_json::Value,
    status: Option<&RuntimeStatus>,
    info: Option<&afs_transport::hixl::EngineInfo>,
    configured: crate::config::HixlTransport,
) {
    let transport = status
        .map(|s| s.transport)
        .or_else(|| info.map(|i| i.transport));
    let is_ub = transport.map_or(configured == crate::config::HixlTransport::UbCtp, |t| {
        t == ReadTransport::UbCtp
    });
    // The runtime stores both topology identifiers in the same field.
    let id = status
        .and_then(|s| s.hccs_domain_id)
        .or_else(|| info.and_then(|i| i.hccs_domain_id));
    if is_ub {
        body["ub_super_pod_id"] = json!(id);
        body["hccs_domain_id"] = serde_json::Value::Null;
    } else {
        body["hccs_domain_id"] = json!(id);
    }
}

fn hixl_check(
    config: &crate::config::HixlConfig,
    data_mode: crate::config::DataMode,
    ownerfs: bool,
    status: Option<&RuntimeStatus>,
    startup: &crate::node::HixlStartup,
    infos: &[afs_transport::hixl::EngineInfo],
    lane_statuses: &[RuntimeStatus],
) -> CheckResult {
    use crate::config::DataMode;
    use afs_transport::hixl::RuntimeState;
    // Explicit HIXL requires a live runtime even if validation failed before
    // the device list could be assembled. Auto without devices is simply off.
    let configured = data_mode == DataMode::Hixl || config.enabled(data_mode, ownerfs);
    let running = status.is_some_and(|status| status.state == RuntimeState::Running);
    let startup_fallback = configured && data_mode == DataMode::Auto && status.is_none();
    let ready = !configured || running || startup_fallback;
    let fallback_reason = startup_fallback.then(|| {
        let mut reason = json!({
            "phase": startup.fallback_phase.map(|phase| phase.to_string()),
            "native_status": startup.native_status,
            "reason": "unsupported",
        });
        if let Some(refusal) = startup.fallback_reason {
            reason["reason"] = refusal.reason().into();
            reason["step"] = refusal.step().into();
            reason["cleanup"] = refusal.cleanup().into();
        }
        reason
    });
    let devices = &config.devices;
    let lane_count = lane_statuses.len().max(infos.len());
    let lanes = (0..lane_count)
        .map(|index| {
            let device = devices.get(index);
            let info = infos.get(index);
            let lane_status = lane_statuses.get(index);
            let state = lane_status
                .map(|status| status.state.to_string())
                .unwrap_or_else(|| "unknown".into());
            let engine_id = info
                .map(|info| info.engine_id.as_str())
                .or_else(|| device.map(|device| device.engine_id.as_str()));
            let listener = device.and_then(|device| {
                if config.transport == crate::config::HixlTransport::Auto {
                    lane_status
                        .filter(|s| s.transport == ReadTransport::Roce)
                        .and_then(|_| config.listener_candidate(device))
                } else {
                    device.device_listen_port
                }
            });
            let mut lane = json!({
                "lane_id": index,
                "capabilities": startup.lane_capabilities(index),
                "device_id": device.map(|device| device.device_id),
                "device_listen_port": listener,
                "engine_id": engine_id,
                "engine_generation": info.map(|info| info.generation),
                "state": state,
                "actual_mode": lane_status.map(actual_mode),
                "fabric_mem": lane_status.is_some_and(|status| status.transport.is_fabric_mem()),
                "internal_protocol_version": protocol_version(lane_status),
                "allocated_bytes": lane_status.map_or(0, |status| status.allocated_bytes),
                "relay_hbm_budget_bytes": lane_status
                    .map_or(0, |status| status.relay_hbm_budget_bytes),
                "quarantined_bytes": lane_status.map_or(0, |status| status.quarantined_bytes),
                "receive_slots_in_use": lane_status.map_or(0, |status| status.receive_slots_in_use),
                "export_slots_in_use": lane_status.map_or(0, |status| status.export_slots_in_use),
            });
            set_topology(&mut lane, lane_status, info, config.transport);
            lane
        })
        .collect::<Vec<_>>();
    let mut body = json!({
        "configured": configured, "ready": ready, "data_mode": data_mode,
        "configured_link_priority": config.link_priority,
        "configured_reader_async_depth": config.reader_async_depth,
        "effective_reader_shared_slots": running && config.reader_shared_slots(),
        "effective_read_group_max_inflight": if running { config.read_group_max_inflight() } else { 0 },
        "transport": config.transport, "buffer_pool": config.buffer_pool,
        "relay_hbm_budget_bytes": status.map_or(0, |status| status.relay_hbm_budget_bytes),
        "lane_count": lane_count,
        "actual_mode": status.map(actual_mode),
        "fabric_mem": status.is_some_and(|status| status.transport.is_fabric_mem()),
        "internal_protocol_version": protocol_version(status),
        "lanes": lanes,
        "state": status
            .map(|status| status.state.to_string())
            .unwrap_or_else(|| if configured {"unsupported"} else {"off"}.into()),
        "startup_fallback": startup_fallback,
        "fallback_reason": fallback_reason,
        "engine_generation": status.map(|status| status.generation),
        "allocated_bytes": status.map_or(0, |status| status.allocated_bytes),
        "quarantined_bytes": status.map_or(0, |status| status.quarantined_bytes),
        "receive_slots_in_use": status.map_or(0, |status| status.receive_slots_in_use),
        "export_slots_in_use": status.map_or(0, |status| status.export_slots_in_use)
    });
    if config.transport == crate::config::HixlTransport::Auto {
        body["auto_selection_reason"] = json!(status.and_then(|status| match status.transport {
            ReadTransport::HccsFabric => Some("fabric_single_protocol_only"),
            ReadTransport::Roce => Some("soc_roce"),
            ReadTransport::UbCtp => Some("soc_ub_ctp"),
            ReadTransport::AutoDirect | ReadTransport::Hccs => None,
        }));
    }
    set_topology(&mut body, status, None, config.transport);
    CheckResult {
        configured,
        ready,
        body,
    }
}

#[cfg(test)]
mod hixl_health_tests {
    use super::hixl_check;
    use crate::config::{DataMode, HixlConfig, HixlDeviceConfig, HixlTransport};
    use crate::node::HixlStartup;
    use afs_transport::hixl::{
        EngineInfo, HixlCapabilities, ReadTransport, RuntimeState, RuntimeStatus,
    };

    const MIB: usize = 1024 * 1024;

    /// An idle running HCCS lane with a 64 MiB relay budget in domain 7.
    fn hccs_status() -> RuntimeStatus {
        RuntimeStatus {
            state: RuntimeState::Running,
            generation: 0,
            allocated_bytes: 0,
            quarantined_bytes: 0,
            export_slots: 16,
            receive_slots_in_use: 0,
            export_slots_in_use: 0,
            transport: ReadTransport::Hccs,
            relay_hbm_budget_bytes: 64 * MIB,
            hccs_domain_id: Some(7),
        }
    }

    #[test]
    fn quarantined_generation_is_degraded_in_auto_mode() {
        let status = RuntimeStatus {
            state: RuntimeState::Quarantined,
            generation: 7,
            allocated_bytes: 128,
            quarantined_bytes: 4,
            receive_slots_in_use: 1,
            transport: ReadTransport::Roce,
            relay_hbm_budget_bytes: 0,
            hccs_domain_id: None,
            ..hccs_status()
        };
        let config = HixlConfig {
            devices: vec![HixlDeviceConfig {
                device_id: 0,
                engine_id: "127.0.0.1:7920".into(),
                device_listen_port: None,
            }],
            ..Default::default()
        };
        let check = hixl_check(
            &config,
            DataMode::Auto,
            true,
            Some(&status),
            &HixlStartup::default(),
            &[],
            std::slice::from_ref(&status),
        );
        assert!(!check.ready);
        assert_eq!(check.body["quarantined_bytes"], 4);
        assert_eq!(check.body["startup_fallback"], false);
        assert!(!check.body.to_string().contains("address"));
    }

    #[test]
    fn hccs_health_reports_transport_and_separate_hbm_budget() {
        let status = RuntimeStatus {
            generation: 11,
            allocated_bytes: 32 * MIB,
            export_slots: 4,
            ..hccs_status()
        };
        let config = HixlConfig {
            transport: HixlTransport::Hccs,
            buffer_pool: true,
            ..Default::default()
        };
        let check = hixl_check(
            &config,
            DataMode::Hixl,
            true,
            Some(&status),
            &HixlStartup::default(),
            &[],
            std::slice::from_ref(&status),
        );
        assert!(check.ready);
        assert_eq!(check.body["transport"], "hccs");
        assert_eq!(check.body["buffer_pool"], true);
        assert_eq!(check.body["relay_hbm_budget_bytes"], 64 * MIB);
        assert_eq!(check.body["allocated_bytes"], 32 * MIB);
        assert_eq!(check.body["hccs_domain_id"], 7);
        assert!(check.body.get("ub_super_pod_id").is_none());
        assert!(check.body["lanes"][0].get("ub_super_pod_id").is_none());
    }

    #[test]
    fn health_reports_aggregate_runtime_status_and_each_configured_lane() {
        let config = HixlConfig {
            transport: HixlTransport::Hccs,
            buffer_pool: true,
            devices: vec![
                HixlDeviceConfig {
                    device_id: 5,
                    engine_id: "127.0.0.1:7920".into(),
                    device_listen_port: Some(17920),
                },
                HixlDeviceConfig {
                    device_id: 2,
                    engine_id: "127.0.0.1:7921".into(),
                    device_listen_port: Some(17921),
                },
            ],
            ..Default::default()
        };
        let lane_statuses = vec![
            RuntimeStatus {
                generation: 10,
                allocated_bytes: 24 * MIB,
                receive_slots_in_use: 1,
                export_slots_in_use: 1,
                ..hccs_status()
            },
            RuntimeStatus {
                generation: 11,
                allocated_bytes: 32 * MIB,
                quarantined_bytes: 4,
                receive_slots_in_use: 2,
                export_slots_in_use: 1,
                ..hccs_status()
            },
        ];
        let aggregate = RuntimeStatus {
            generation: 10,
            allocated_bytes: 56 * MIB,
            quarantined_bytes: 4,
            export_slots: 32,
            receive_slots_in_use: 3,
            export_slots_in_use: 2,
            relay_hbm_budget_bytes: 128 * MIB,
            ..hccs_status()
        };
        let infos =
            [("127.0.0.1:7920", 10), ("127.0.0.1:7921", 11)].map(|(engine_id, generation)| {
                EngineInfo {
                    engine_id: engine_id.into(),
                    generation,
                    window_bytes: 4 * MIB,
                    transport: ReadTransport::Hccs,
                    buffer_pool_count: 4,
                    buffer_pool_size_mib: 8,
                    hccs_domain_id: Some(7),
                }
            });

        let check = hixl_check(
            &config,
            DataMode::Hixl,
            true,
            Some(&aggregate),
            &HixlStartup {
                capabilities: vec![
                    HixlCapabilities {
                        linux_kernel: Some("6.6".into()),
                        hdk: Some("driver".into()),
                        cann_runtime: Some("runtime".into()),
                        hixl: Some("engine".into()),
                        soc: Some("chip".into()),
                        auto_connect: Some(false),
                        client_server_comm: Some(true),
                        allocator: None,
                    },
                    HixlCapabilities::default(),
                ],
                ..Default::default()
            },
            &infos,
            &lane_statuses,
        );

        assert!(check.ready);
        assert_eq!(check.body["lane_count"], 2);
        assert_eq!(
            check.body["lanes"][0]["capabilities"],
            serde_json::json!({
                "linux_kernel": "6.6", "hdk": "driver", "cann_runtime": "runtime",
                "hixl": "engine", "soc": "chip",
                "auto_connect": false, "client_server_comm": true, "allocator": null
            })
        );
        assert_eq!(
            check.body["lanes"][1]["capabilities"],
            serde_json::json!({
                "linux_kernel": null, "hdk": null, "cann_runtime": null,
                "hixl": null, "soc": null,
                "auto_connect": null, "client_server_comm": null, "allocator": null
            })
        );
        #[cfg(feature = "ownerfs")]
        assert_eq!(check.body["internal_protocol_version"], 1);
        assert_eq!(check.body["relay_hbm_budget_bytes"], 128 * MIB);
        assert_eq!(check.body["receive_slots_in_use"], 3);
        assert_eq!(check.body["export_slots_in_use"], 2);
        assert_eq!(check.body["allocated_bytes"], 56 * MIB);
        assert_eq!(check.body["quarantined_bytes"], 4);
        assert_eq!(check.body["lanes"].as_array().unwrap().len(), 2);
        assert_eq!(check.body["lanes"][0]["lane_id"], 0);
        assert_eq!(check.body["lanes"][0]["device_id"], 5);
        assert_eq!(check.body["lanes"][0]["device_listen_port"], 17920);
        assert_eq!(check.body["lanes"][0]["engine_id"], "127.0.0.1:7920");
        assert_eq!(check.body["lanes"][1]["device_id"], 2);
        assert_eq!(check.body["lanes"][1]["device_listen_port"], 17921);
        assert_eq!(check.body["lanes"][1]["engine_id"], "127.0.0.1:7921");
        assert_eq!(check.body["lanes"][1]["engine_generation"], 11);
        assert_eq!(check.body["lanes"][1]["allocated_bytes"], 32 * MIB);
        assert_eq!(check.body["lanes"][1]["hccs_domain_id"], 7);
        assert_eq!(check.body["lanes"][1]["actual_mode"], "hccs_relay");
        assert_eq!(check.body["lanes"][1]["fabric_mem"], false);
        assert!(!check.body.to_string().contains("\"address\""));
        assert!(!check.body.to_string().contains("virtual_address"));
        assert!(!check.body.to_string().contains("token"));
    }

    #[cfg(feature = "ownerfs")]
    #[test]
    fn health_reports_fabric_from_the_runtime_even_when_requested_mode_differs() {
        let status = RuntimeStatus {
            transport: ReadTransport::HccsFabric,
            relay_hbm_budget_bytes: 0,
            ..hccs_status()
        };
        let config = HixlConfig {
            devices: vec![HixlDeviceConfig {
                device_id: 0,
                engine_id: "127.0.0.1:7920".into(),
                device_listen_port: None,
            }],
            ..Default::default()
        };
        let check = hixl_check(
            &config,
            DataMode::Hixl,
            true,
            Some(&status),
            &HixlStartup {
                capabilities: vec![HixlCapabilities {
                    allocator: Some("acl_vmm"),
                    ..Default::default()
                }],
                ..Default::default()
            },
            &[],
            std::slice::from_ref(&status),
        );
        assert_eq!(
            check.body["lanes"][0]["capabilities"]["allocator"],
            "acl_vmm"
        );
        assert_eq!(check.body["transport"], "roce");
        assert_eq!(check.body["actual_mode"], "hccs_fabric");
        assert_eq!(check.body["internal_protocol_version"], 1);
        assert_eq!(check.body["lanes"][0]["fabric_mem"], true);
        assert_eq!(check.body["lanes"][0]["actual_mode"], "hccs_fabric");
        assert_eq!(check.body["lanes"][0]["internal_protocol_version"], 1);
        assert_eq!(check.body["lanes"][0]["relay_hbm_budget_bytes"], 0);
    }

    #[test]
    fn auto_transport_reports_only_the_selected_mode_and_effective_listener() {
        for (transport, mode, reason, port) in [
            (ReadTransport::Roce, "roce_direct", "soc_roce", Some(17920)),
            (ReadTransport::UbCtp, "ub_ctp_direct", "soc_ub_ctp", None),
            (
                ReadTransport::HccsFabric,
                "hccs_fabric",
                "fabric_single_protocol_only",
                None,
            ),
        ] {
            let config = HixlConfig {
                transport: HixlTransport::Auto,
                fabric_mem: transport.is_fabric_mem(),
                devices: vec![HixlDeviceConfig {
                    device_id: 3,
                    engine_id: "192.0.2.10:7920".into(),
                    device_listen_port: None,
                }],
                ..Default::default()
            };
            let status = RuntimeStatus {
                transport,
                relay_hbm_budget_bytes: 0,
                hccs_domain_id: (transport != ReadTransport::Roce).then_some(0),
                ..hccs_status()
            };
            let check = hixl_check(
                &config,
                DataMode::Auto,
                true,
                Some(&status),
                &HixlStartup::default(),
                &[],
                std::slice::from_ref(&status),
            );
            assert_eq!(check.body["transport"], "auto");
            assert_eq!(check.body["actual_mode"], mode);
            assert_eq!(check.body["auto_selection_reason"], reason);
            assert_eq!(
                check.body["lanes"][0]["device_listen_port"],
                serde_json::json!(port)
            );
            let off = hixl_check(
                &config,
                DataMode::Auto,
                true,
                None,
                &HixlStartup::default(),
                &[],
                &[],
            );
            assert!(off.body["auto_selection_reason"].is_null());
            assert!(off.body["actual_mode"].is_null());
        }
    }

    #[test]
    fn ub_ctp_reports_direct_mode_and_super_pod_instead_of_hccs_domain() {
        let status = RuntimeStatus {
            transport: ReadTransport::UbCtp,
            hccs_domain_id: Some(42),
            relay_hbm_budget_bytes: 0,
            ..hccs_status()
        };
        let config = HixlConfig {
            transport: HixlTransport::UbCtp,
            reader_async_depth: 2,
            link_priority: Some(crate::config::HixlLinkPriority::Peer2Peer),
            ..Default::default()
        };
        let check = hixl_check(
            &config,
            DataMode::Hixl,
            true,
            Some(&status),
            &HixlStartup::default(),
            &[],
            std::slice::from_ref(&status),
        );
        assert_eq!(check.body["transport"], "ub-ctp");
        assert_eq!(check.body["configured_reader_async_depth"], 2);
        assert_eq!(check.body["effective_reader_shared_slots"], false);
        assert_eq!(check.body["effective_read_group_max_inflight"], 2);
        assert!(check.body.get("reader_async_depth").is_none());
        assert_eq!(check.body["configured_link_priority"], "PEER2PEER");
        assert!(check.body.get("link_priority").is_none());
        assert_eq!(check.body["actual_mode"], "ub_ctp_direct");
        for entry in [&check.body, &check.body["lanes"][0]] {
            assert_eq!(entry["ub_super_pod_id"], 42);
            assert_eq!(entry.get("hccs_domain_id"), Some(&serde_json::Value::Null));
        }
    }

    #[test]
    fn ub_ctp_lane_uses_engine_super_pod_when_status_is_missing() {
        let info = EngineInfo {
            engine_id: "127.0.0.1:7920".into(),
            generation: 1,
            window_bytes: 4 * MIB,
            transport: ReadTransport::UbCtp,
            buffer_pool_count: 0,
            buffer_pool_size_mib: 0,
            hccs_domain_id: Some(42),
        };
        let check = hixl_check(
            &HixlConfig::default(),
            DataMode::Hixl,
            true,
            None,
            &HixlStartup::default(),
            &[info],
            &[],
        );
        let lane = &check.body["lanes"][0];
        assert_eq!(lane["ub_super_pod_id"], 42);
        assert_eq!(lane.get("hccs_domain_id"), Some(&serde_json::Value::Null));
    }

    #[test]
    fn off_health_has_zero_runtime_lanes_with_default_configuration() {
        let check = hixl_check(
            &HixlConfig::default(),
            DataMode::Grpc,
            true,
            None,
            &HixlStartup::default(),
            &[],
            &[],
        );

        assert!(check.ready);
        assert_eq!(check.body["lane_count"], 0);
        assert_eq!(
            check.body.get("configured_link_priority"),
            Some(&serde_json::Value::Null)
        );
        assert!(check.body.get("link_priority").is_none());
        assert!(check.body["internal_protocol_version"].is_null());
        assert_eq!(check.body["lanes"].as_array().unwrap().len(), 0);
        assert!(check.body["actual_mode"].is_null());
        assert_eq!(check.body["fabric_mem"], false);
        assert_eq!(check.body["data_mode"], "grpc");
    }
}
