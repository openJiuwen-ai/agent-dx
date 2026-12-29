use super::{GroupHostBudget, HixlErrorKind, ReadTransport, RuntimeOptions};
use crate::hixl::WINDOW_BYTES;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

fn validate_group_options(options: &[RuntimeOptions]) -> Result<(), super::HixlError> {
    super::validate_group_options(options, GroupHostBudget::default())
}

fn options(device_id: i32, port: u16) -> RuntimeOptions {
    RuntimeOptions {
        device_id,
        engine_id: format!("127.0.0.1:{}", 7920 + device_id),
        device_listen_port: Some(port),
        ..RuntimeOptions::default()
    }
}

#[test]
fn group_options_validate_listener_and_canonical_engine_identity() {
    let first = options(0, 27000);
    let mut second = options(1, 27001);
    second.device_listen_port = None;
    assert!(validate_group_options(&[first.clone(), second.clone()]).is_err());
    second.device_listen_port = Some(27001);
    let mut ipv6 = first;
    ipv6.engine_id = "[0:0:0:0:0:0:0:1]:7920".into();
    second.engine_id = "[::1]:7920".into();
    assert!(validate_group_options(&[ipv6, second]).is_err());
}

#[test]
fn fabric_lanes_require_distinct_engines_without_listener_overrides() {
    let mut first = options(0, 27000);
    let mut second = options(1, 27001);
    for lane in [&mut first, &mut second] {
        lane.transport = ReadTransport::HccsFabric;
        lane.device_listen_port = None;
    }
    assert!(validate_group_options(&[first.clone(), second.clone()]).is_ok());
    second.device_listen_port = Some(27001);
    let error = validate_group_options(&[first.clone(), second.clone()]).unwrap_err();
    assert!(error.message.contains("device_listen_port"));
    second.device_listen_port = None;
    second.engine_id = first.engine_id.clone();
    assert!(validate_group_options(&[first, second]).is_err());
}

#[test]
fn group_options_require_one_to_sixteen_lanes() {
    assert_eq!(
        validate_group_options(&[]).unwrap_err().kind,
        HixlErrorKind::InvalidArgument
    );
    let too_many = (0..17)
        .map(|device_id| options(device_id, 27000 + device_id as u16))
        .collect::<Vec<_>>();
    assert_eq!(
        validate_group_options(&too_many).unwrap_err().kind,
        HixlErrorKind::InvalidArgument
    );
}

#[test]
fn group_options_reject_duplicate_devices_engines_and_listener_ports() {
    let first = options(0, 27000);

    let duplicate_device = vec![first.clone(), options(0, 27001)];
    assert_eq!(
        validate_group_options(&duplicate_device).unwrap_err().kind,
        HixlErrorKind::InvalidArgument
    );

    let mut duplicate_engine = options(1, 27001);
    duplicate_engine.engine_id = first.engine_id.clone();
    assert_eq!(
        validate_group_options(&[first.clone(), duplicate_engine])
            .unwrap_err()
            .kind,
        HixlErrorKind::InvalidArgument
    );

    let duplicate_port = vec![first, options(1, 27000)];
    assert_eq!(
        validate_group_options(&duplicate_port).unwrap_err().kind,
        HixlErrorKind::InvalidArgument
    );
}

#[test]
fn group_options_require_matching_transport_and_pool_dimensions() {
    let first = options(0, 27000);

    let mut pooled_roce = options(1, 27001);
    pooled_roce.buffer_pool = true;
    assert!(validate_group_options(&[first.clone(), pooled_roce.clone()]).is_err());
    let pooled_first = RuntimeOptions {
        buffer_pool: true,
        ..first.clone()
    };
    assert!(validate_group_options(&[pooled_first.clone(), pooled_roce]).is_ok());

    let mut different_transport = options(1, 27001);
    different_transport.transport = ReadTransport::Hccs;
    different_transport.buffer_pool = true;
    assert_eq!(
        validate_group_options(&[pooled_first, different_transport])
            .unwrap_err()
            .kind,
        HixlErrorKind::InvalidArgument
    );

    let mut relay = first.clone();
    relay.transport = ReadTransport::Hccs;
    relay.buffer_pool = true;
    let mut different_pool = relay.clone();
    different_pool.device_id = 1;
    different_pool.engine_id = "127.0.0.1:7921".to_owned();
    different_pool.device_listen_port = Some(27001);
    different_pool.buffer_pool_count += 1;
    assert_eq!(
        validate_group_options(&[relay, different_pool])
            .unwrap_err()
            .kind,
        HixlErrorKind::InvalidArgument
    );
}

#[test]
fn direct_lanes_ignore_unused_pool_dimensions() {
    let first = options(0, 27000);
    let mut second = options(1, 27001);
    second.buffer_pool_count = 0;
    second.buffer_pool_size_mib = usize::MAX;
    assert!(validate_group_options(&[first, second]).is_ok());
}

#[test]
fn relay_and_direct_groups_use_the_same_host_budget() {
    let mut lanes = (0..16)
        .map(|id| options(id, 27000 + id as u16))
        .collect::<Vec<_>>();
    for lane in &mut lanes {
        lane.receive_slots = 64;
        lane.export_slots = 64;
    }
    let exact = GroupHostBudget {
        host_bytes: 8 * GIB,
    };
    let short = GroupHostBudget {
        host_bytes: exact.host_bytes - 1,
    };
    for transport in [ReadTransport::Roce, ReadTransport::Hccs] {
        for lane in &mut lanes {
            lane.transport = transport;
            lane.buffer_pool = transport == ReadTransport::Hccs;
            lane.buffer_pool_count = 32;
            lane.buffer_pool_size_mib = 8;
        }
        super::validate_group_options(&lanes, exact).unwrap();
        let error = super::validate_group_options(&lanes, short).unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
        assert!(error.message.contains("Host"));
    }
    lanes[0].buffer_pool_count += 1;
    let error = super::validate_group_options(&lanes, exact).unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
    assert!(error.message.contains("512 MiB"));
}

#[test]
fn default_budget_accepts_eight_default_lanes_and_rejects_a_ninth() {
    let lanes = (0..9)
        .map(|id| options(id, 27000 + id as u16))
        .collect::<Vec<_>>();
    assert_eq!(GroupHostBudget::default().host_bytes, 16 * GIB);
    validate_group_options(&lanes[..8]).unwrap();
    let error = validate_group_options(&lanes).unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
    assert!(error.message.contains("Host"));
}

#[test]
fn default_host_budget_rejects_a_512_gib_fabric_group() {
    let lane = RuntimeOptions {
        engine_id: String::new(),
        transport: ReadTransport::HccsFabric,
        receive_slots: 4096,
        export_slots: 4096,
        ..RuntimeOptions::default()
    };
    let lanes = vec![lane; 16];
    let error = GroupHostBudget::default().validate(&lanes).unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
    assert!(error.message.contains("Host"));
    GroupHostBudget {
        host_bytes: 512 * GIB,
    }
    .validate(&lanes)
    .unwrap();
}

#[test]
fn fabric_budget_rounds_each_pool_independently_without_charging_other_transports() {
    for (receive_slots, export_slots, gib) in
        [(32, 136, 2), (256, 256, 2), (257, 1, 3), (1, 257, 3)]
    {
        let lane = RuntimeOptions {
            receive_slots,
            export_slots,
            transport: ReadTransport::HccsFabric,
            ..RuntimeOptions::default()
        };
        let mut budget = GroupHostBudget {
            host_bytes: gib * GIB,
        };
        budget.validate(std::slice::from_ref(&lane)).unwrap();
        budget.host_bytes -= 1;
        let error = budget.validate(std::slice::from_ref(&lane)).unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
        let direct = RuntimeOptions {
            transport: ReadTransport::Roce,
            ..lane
        };
        assert_eq!(
            direct.host_pool_bytes(),
            Some((receive_slots + export_slots) as u64 * WINDOW_BYTES as u64)
        );
    }
}

#[test]
fn zero_host_budget_is_invalid() {
    let budget = GroupHostBudget { host_bytes: 0 };
    let error = budget.validate(&[RuntimeOptions::default()]).unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
}

#[cfg(target_pointer_width = "64")]
#[test]
fn unchecked_dimensions_cannot_overflow_host_accounting() {
    let budget = GroupHostBudget {
        host_bytes: u64::MAX,
    };
    let lane = RuntimeOptions {
        // Exactly 2^63 bytes: doubling the pool, lane or group must overflow.
        receive_slots: (usize::MAX / 2 + 1) / WINDOW_BYTES,
        export_slots: 0,
        ..RuntimeOptions::default()
    };
    budget.validate(std::slice::from_ref(&lane)).unwrap();
    let padded = RuntimeOptions {
        receive_slots: usize::MAX / WINDOW_BYTES,
        transport: ReadTransport::HccsFabric,
        ..lane.clone()
    };
    assert_eq!(padded.host_pool_bytes(), None);
    let huge_pool = RuntimeOptions {
        receive_slots: 2 * lane.receive_slots,
        ..lane.clone()
    };
    let huge_lane = RuntimeOptions {
        export_slots: lane.receive_slots,
        ..lane.clone()
    };
    for lanes in [vec![huge_pool], vec![huge_lane], vec![lane.clone(), lane]] {
        let error = budget.validate(&lanes).unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
        assert!(error.message.contains("Host") && error.message.contains("overflows"));
    }
}

#[cfg(not(feature = "hixl"))]
#[test]
fn disabled_runtime_enforces_the_budget_before_reporting_unsupported() {
    let budget = GroupHostBudget { host_bytes: 1 };
    let result = super::HixlRuntimeGroup::start(vec![RuntimeOptions::default()], budget);
    let Err(error) = result else {
        panic!("a group exceeding the Host budget must fail");
    };
    assert_eq!(error.phase, super::HixlPhase::Start);
    assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
    assert_eq!(error.startup_fallback, None);

    let result =
        super::HixlRuntimeGroup::start(vec![options(6, 27006)], GroupHostBudget::default());
    let Err(error) = result else {
        panic!("a build without HIXL cannot create a runtime");
    };
    assert_eq!(
        error.startup_fallback,
        Some(crate::hixl::StartupFallback::FeatureMissing)
    );
    assert_eq!(error.native_status, None);
}

#[cfg(feature = "hixl")]
mod lifecycle {
    use super::super::*;
    use crate::hixl::{Command, WINDOW_BYTES};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, RwLock, mpsc};

    fn options(device_id: i32, transport: ReadTransport) -> RuntimeOptions {
        RuntimeOptions {
            device_id,
            engine_id: format!("127.0.0.1:{}", 7920 + device_id),
            device_listen_port: matches!(transport, ReadTransport::Roce | ReadTransport::Hccs)
                .then_some(27000 + device_id as u16),
            transport,
            buffer_pool: transport == ReadTransport::Hccs,
            ..RuntimeOptions::default()
        }
    }

    fn fake_runtime(
        options: &RuntimeOptions,
        domain: Option<u64>,
        mut shutdown_error: Option<HixlError>,
        shutdown_calls: Arc<AtomicUsize>,
    ) -> Arc<HixlRuntime> {
        fake_runtime_with_shutdown(options, domain, move || {
            shutdown_calls.fetch_add(1, Ordering::SeqCst);
            shutdown_error.take().map_or(Ok(()), Err)
        })
    }

    fn fake_runtime_with_shutdown(
        options: &RuntimeOptions,
        domain: Option<u64>,
        shutdown: impl FnMut() -> Result<(), HixlError> + Send + 'static,
    ) -> Arc<HixlRuntime> {
        let host_bytes = WINDOW_BYTES * (options.receive_slots + options.export_slots);
        let (buffer_pool_count, buffer_pool_size_mib) = options.buffer_pool_dims();
        let info = EngineInfo {
            engine_id: options.engine_id.clone(),
            generation: 1 + options.device_id as u64,
            window_bytes: WINDOW_BYTES,
            transport: options.transport,
            buffer_pool_count,
            buffer_pool_size_mib,
            hccs_domain_id: domain,
        };
        let status = Arc::new(RwLock::new(RuntimeStatus {
            state: RuntimeState::Running,
            generation: info.generation,
            allocated_bytes: host_bytes,
            quarantined_bytes: 0,
            export_slots: options.export_slots,
            receive_slots_in_use: 0,
            export_slots_in_use: 0,
            transport: options.transport,
            relay_hbm_budget_bytes: options.relay_hbm_budget_bytes(),
            hccs_domain_id: domain,
        }));
        let (sender, receiver) = mpsc::sync_channel(4);
        let owner_status = Arc::clone(&status);
        let owner = std::thread::spawn(move || fake_owner(receiver, owner_status, shutdown));
        Arc::new(HixlRuntime {
            capabilities: Default::default(),
            info,
            sender,
            status,
            owner: Mutex::new(Some(owner)),
        })
    }

    fn fake_owner(
        receiver: mpsc::Receiver<Command>,
        status: Arc<RwLock<RuntimeStatus>>,
        mut shutdown: impl FnMut() -> Result<(), HixlError>,
    ) {
        while let Ok(command) = receiver.recv() {
            match command {
                Command::Shutdown { reply } => {
                    let result = shutdown();
                    if result.is_ok()
                        && let Ok(mut status) = status.write()
                    {
                        status.state = RuntimeState::Shutdown;
                    }
                    let should_stop = result.is_ok();
                    let _ = reply.send(result);
                    if should_stop {
                        break;
                    }
                }
                Command::Quarantine { reply } => {
                    if let Ok(mut status) = status.write() {
                        status.state = RuntimeState::Quarantined;
                    }
                    let _ = reply.send(Ok(()));
                }
                _ => {}
            }
        }
    }

    fn shutdown_error(message: &str) -> HixlError {
        HixlError::new(
            HixlPhase::Shutdown,
            HixlErrorKind::NativeFailure,
            None,
            message,
        )
    }

    #[test]
    fn budget_failure_prevents_every_lane_start() {
        let mut starts = 0;
        let budget = GroupHostBudget {
            host_bytes: 2 * super::GIB,
        };
        let result = HixlRuntimeGroup::start_with(
            vec![
                options(0, ReadTransport::Roce),
                options(1, ReadTransport::Roce),
            ],
            budget,
            |_| {
                starts += 1;
                Err(HixlError::new(
                    HixlPhase::Start,
                    HixlErrorKind::NativeFailure,
                    None,
                    "unexpected lane start",
                ))
            },
        );
        let Err(error) = result else {
            panic!("a group exceeding the Host budget must fail");
        };
        assert_eq!(error.phase, HixlPhase::Start);
        assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
        assert_eq!(starts, 0);
    }

    #[test]
    fn later_lane_start_failure_shuts_down_every_started_lane() {
        let calls = Arc::new(AtomicUsize::new(0));
        let closure_calls = Arc::clone(&calls);
        let options = vec![
            options(0, ReadTransport::Roce),
            options(1, ReadTransport::Roce),
        ];
        let result =
            HixlRuntimeGroup::start_with(options, GroupHostBudget::default(), move |options| {
                if options.device_id == 1 {
                    return Err(HixlError::new(
                        HixlPhase::Initialize,
                        HixlErrorKind::NativeFailure,
                        None,
                        "later lane failed",
                    ));
                }
                Ok(fake_runtime(
                    &options,
                    None,
                    None,
                    Arc::clone(&closure_calls),
                ))
            });
        let error = match result {
            Ok(_) => panic!("second lane startup should fail"),
            Err(error) => error,
        };
        assert_eq!(error.kind, HixlErrorKind::NativeFailure);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn incomplete_partial_start_cleanup_is_not_a_safe_fallback() {
        let calls = Arc::new(AtomicUsize::new(0));
        let closure_calls = Arc::clone(&calls);
        let result = HixlRuntimeGroup::start_with(
            vec![
                options(0, ReadTransport::Roce),
                options(1, ReadTransport::Roce),
                options(2, ReadTransport::Roce),
            ],
            GroupHostBudget::default(),
            move |options| {
                if options.device_id == 2 {
                    return Err(HixlError::unavailable(
                        HixlPhase::Initialize,
                        crate::hixl::StartupFallback::VersionUnsupported,
                        "second lane unavailable",
                    ));
                }
                Ok(fake_runtime(
                    &options,
                    None,
                    (options.device_id == 0).then(|| shutdown_error("first lane did not drain")),
                    Arc::clone(&closure_calls),
                ))
            },
        );
        let error = match result {
            Ok(_) => panic!("incomplete cleanup must fail group startup"),
            Err(error) => error,
        };
        assert_eq!(error.kind, HixlErrorKind::ShutdownIncomplete);
        assert_eq!(error.startup_fallback, None);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn auto_direct_rolls_back_different_resolved_transports_in_either_order() {
        for first_is_ub in [false, true] {
            let calls = Arc::new(AtomicUsize::new(0));
            let lanes = [0, 1].map(|id| RuntimeOptions {
                transport: ReadTransport::AutoDirect,
                ..options(id, ReadTransport::Roce)
            });
            let result = HixlRuntimeGroup::start_with(
                lanes.into(),
                GroupHostBudget::default(),
                |mut lane| {
                    let ub = (lane.device_id == 0) == first_is_ub;
                    lane.transport = if ub {
                        ReadTransport::UbCtp
                    } else {
                        ReadTransport::Roce
                    };
                    Ok(fake_runtime(
                        &lane,
                        ub.then_some(0),
                        None,
                        Arc::clone(&calls),
                    ))
                },
            );
            let Err(error) = result else {
                panic!("mixed direct lanes started")
            };
            assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
    }

    #[test]
    fn auto_lane_conflict_cannot_be_masked_by_a_later_fallback() {
        for (first, cleanup_fails) in [
            (ReadTransport::Roce, false),
            (ReadTransport::UbCtp, false),
            (ReadTransport::UbCtp, true),
        ] {
            let mut starts = 0;
            let calls = Arc::new(AtomicUsize::new(0));
            let lanes = [0, 1, 2].map(|id| RuntimeOptions {
                transport: ReadTransport::AutoDirect,
                ..options(id, ReadTransport::Roce)
            });
            let result = HixlRuntimeGroup::start_with(
                lanes.into(),
                GroupHostBudget::default(),
                |mut lane| {
                    starts += 1;
                    let domain = match lane.device_id {
                        0 => {
                            lane.transport = first;
                            (first == ReadTransport::UbCtp).then_some(7)
                        }
                        1 => {
                            lane.transport = ReadTransport::UbCtp;
                            Some(8)
                        }
                        _ => {
                            return Err(HixlError::unavailable(
                                HixlPhase::Initialize,
                                crate::hixl::StartupFallback::TransportUnsupported,
                                "unsupported third device",
                            ));
                        }
                    };
                    let failure = (cleanup_fails && lane.device_id == 1)
                        .then(|| shutdown_error("second lane did not drain"));
                    Ok(fake_runtime(&lane, domain, failure, Arc::clone(&calls)))
                },
            );
            let Err(error) = result else {
                panic!("accepted conflicting lanes");
            };
            let expected = if cleanup_fails {
                HixlErrorKind::ShutdownIncomplete
            } else {
                HixlErrorKind::InvalidArgument
            };
            assert_eq!(error.kind, expected);
            assert_eq!(error.phase, HixlPhase::Start);
            assert_eq!(error.startup_fallback, None);
            assert_eq!(starts, 2);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
    }

    #[test]
    fn hccs_domain_mismatch_cleans_all_started_lanes() {
        let calls = Arc::new(AtomicUsize::new(0));
        let closure_calls = Arc::clone(&calls);
        let result = HixlRuntimeGroup::start_with(
            vec![
                options(0, ReadTransport::Hccs),
                options(1, ReadTransport::Hccs),
            ],
            GroupHostBudget::default(),
            move |options| {
                Ok(fake_runtime(
                    &options,
                    Some(7 + options.device_id as u64),
                    None,
                    Arc::clone(&closure_calls),
                ))
            },
        );
        let error = match result {
            Ok(_) => panic!("different HCCS domains must fail group startup"),
            Err(error) => error,
        };
        assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn fabric_mem_requires_every_lane_in_the_same_verified_domain() {
        check_lane_domains(ReadTransport::HccsFabric);
    }

    #[test]
    fn ub_ctp_requires_every_lane_in_the_same_verified_domain() {
        check_lane_domains(ReadTransport::UbCtp);
    }

    fn check_lane_domains(transport: ReadTransport) {
        for (domains, valid) in [
            ([Some(7), Some(7)], true),
            ([Some(7), Some(8)], false),
            ([Some(7), None], false),
            ([None, Some(7)], false),
            ([None, None], false),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let result = HixlRuntimeGroup::start_with(
                vec![options(0, transport), options(1, transport)],
                GroupHostBudget::default(),
                |options| {
                    Ok(fake_runtime(
                        &options,
                        domains[options.device_id as usize],
                        None,
                        Arc::clone(&calls),
                    ))
                },
            );
            if valid {
                let group = result.unwrap();
                assert_eq!(
                    group.status().allocated_bytes as u64,
                    4 * 1024 * 1024 * 1024
                );
                assert_eq!(group.status().relay_hbm_budget_bytes, 0);
                group.shutdown().unwrap();
            } else {
                let Err(error) = result else {
                    panic!("accepted invalid {transport:?} domains: {domains:?}");
                };
                assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
            }
            let started = if domains[0].is_none() { 1 } else { 2 };
            assert_eq!(calls.load(Ordering::SeqCst), started);
        }
    }

    /// A lane that records each shutdown with its device id, in order.
    fn recording_runtime(
        options: &RuntimeOptions,
        order: Arc<Mutex<Vec<i32>>>,
    ) -> Arc<HixlRuntime> {
        let device_id = options.device_id;
        fake_runtime_with_shutdown(options, None, move || {
            order.lock().unwrap().push(device_id);
            Ok(())
        })
    }

    #[test]
    fn a_failed_start_rolls_back_started_lanes_newest_first() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let result = HixlRuntimeGroup::start_with(
            vec![
                options(0, ReadTransport::Roce),
                options(1, ReadTransport::Roce),
                options(2, ReadTransport::Roce),
            ],
            GroupHostBudget::default(),
            {
                let order = Arc::clone(&order);
                move |options| {
                    if options.device_id == 2 {
                        return Err(HixlError::new(
                            HixlPhase::Initialize,
                            HixlErrorKind::NativeFailure,
                            None,
                            "latest lane failed",
                        ));
                    }
                    Ok(recording_runtime(&options, Arc::clone(&order)))
                }
            },
        );
        assert!(result.is_err());
        assert_eq!(
            *order.lock().unwrap(),
            vec![1, 0],
            "rollback must shut down the newest started lane first"
        );
    }

    #[test]
    fn shutdown_attempts_every_lane_and_returns_the_first_error() {
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let group = HixlRuntimeGroup::start_with(
            vec![
                options(0, ReadTransport::Roce),
                options(1, ReadTransport::Roce),
            ],
            GroupHostBudget::default(),
            {
                let first_calls = Arc::clone(&first_calls);
                let second_calls = Arc::clone(&second_calls);
                move |options| {
                    let calls = if options.device_id == 0 {
                        Arc::clone(&first_calls)
                    } else {
                        Arc::clone(&second_calls)
                    };
                    let failure = (options.device_id == 0)
                        .then(|| shutdown_error("first lane shutdown failed"));
                    Ok(fake_runtime(&options, None, failure, calls))
                }
            },
        )
        .unwrap();
        let error = group.shutdown().unwrap_err();
        assert_eq!(error.message, "first lane shutdown failed");
        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn quarantine_attempts_every_lane_on_both_planes() {
        for transport in [
            ReadTransport::Roce,
            ReadTransport::Hccs,
            ReadTransport::HccsFabric,
            ReadTransport::UbCtp,
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let group = HixlRuntimeGroup::start_with(
                vec![options(0, transport), options(1, transport)],
                GroupHostBudget::default(),
                {
                    let calls = Arc::clone(&calls);
                    move |options| {
                        let domain = (transport != ReadTransport::Roce).then_some(7);
                        Ok(fake_runtime(&options, domain, None, Arc::clone(&calls)))
                    }
                },
            )
            .unwrap();
            group.lane(0).unwrap().quarantine().unwrap();
            assert_eq!(group.status().state, RuntimeState::Quarantined);
            group.quarantine().unwrap();
            assert!(
                group
                    .lane_statuses()
                    .iter()
                    .all(|status| status.state == RuntimeState::Quarantined)
            );
            assert_eq!(group.status().state, RuntimeState::Quarantined);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn from_single_preserves_lane_access_and_aggregate_status() {
        let runtime = fake_runtime(
            &options(0, ReadTransport::Roce),
            None,
            None,
            Arc::new(AtomicUsize::new(0)),
        );
        let group = HixlRuntimeGroup::from_single(Arc::clone(&runtime));
        assert_eq!(group.len(), 1);
        assert!(!group.is_empty());
        assert!(Arc::ptr_eq(&group.lane(0).unwrap(), &runtime));
        assert!(group.lane(1).is_none());
        assert_eq!(group.info(), runtime.info());
        assert_eq!(group.infos(), vec![runtime.info()]);
        assert_eq!(
            group.status().allocated_bytes,
            runtime.status().allocated_bytes
        );
        assert_eq!(group.lane_statuses(), vec![runtime.status()]);
    }

    #[test]
    fn status_aggregates_host_hbm_and_slot_capacity_across_lanes() {
        let group = HixlRuntimeGroup::start_with(
            vec![
                options(0, ReadTransport::Hccs),
                options(1, ReadTransport::Hccs),
            ],
            GroupHostBudget::default(),
            |options| {
                Ok(fake_runtime(
                    &options,
                    Some(7),
                    None,
                    Arc::new(AtomicUsize::new(0)),
                ))
            },
        )
        .unwrap();
        let status = group.status();
        assert_eq!(group.len(), 2);
        assert_eq!(group.infos().len(), 2);
        assert_eq!(status.allocated_bytes as u64, 4 * 1024 * 1024 * 1024);
        assert_eq!(status.relay_hbm_budget_bytes, 128 * 1024 * 1024);
        assert_eq!(status.export_slots, 512);
        assert_eq!(status.state, RuntimeState::Running);
    }
}

#[test]
fn ub_ctp_requires_direct_slots_without_listener_overrides() {
    let mut lanes = [options(0, 27000), options(1, 27001)];
    for lane in &mut lanes {
        lane.transport = ReadTransport::UbCtp;
        lane.device_listen_port = None;
        lane.link_priority = Some(crate::hixl::LinkPriority::Peer2Peer);
    }
    validate_group_options(&lanes).unwrap();
    lanes[1].device_listen_port = Some(27001);
    assert!(validate_group_options(&lanes).is_err());
    lanes[1].device_listen_port = None;
    lanes[1].buffer_pool = true;
    assert!(validate_group_options(&lanes).is_err());
    lanes[0].transport = ReadTransport::Roce;
    assert!(validate_group_options(&lanes[..1]).is_err());
}
