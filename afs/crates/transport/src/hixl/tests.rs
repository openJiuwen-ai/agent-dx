#[cfg(feature = "hixl")]
mod async_reads;
#[cfg(feature = "hixl")]
use super::{Command, HixlRuntime};
use super::{
    HIXL_UNSUPPORTED, HixlErrorKind, HixlPhase, NativeBackend, NativeCallError,
    NativeTransferWindow, PeerOp, RuntimeCore, RuntimeOptions, RuntimeState, WINDOW_BYTES,
    map_native_error, validate_options,
};
#[cfg(feature = "hixl")]
use std::sync::{Arc, Mutex, RwLock, mpsc};
use std::time::{Duration, Instant};

/// Bytes every fake receive slot holds once a READ completes.
static RECEIVED: [u8; 4] = *b"read";

#[derive(Default)]
struct FakeBackend {
    #[cfg(feature = "hixl")]
    async_control: Option<async_reads::Control>,
    missing_domain: bool,
    connect_delay: Option<Duration>,
    connect_error: Option<NativeCallError>,
    disconnect_error: Option<NativeCallError>,
    disconnected: Vec<String>,
    sync_timeout_ms: u32,
    sync_sdk_transfer: Option<Duration>,
    zero_receive_address: bool,
    released_receives: usize,
    #[cfg(feature = "hixl")]
    release_log: Option<mpsc::Sender<Vec<u64>>>,
    release_receive_error: Option<NativeCallError>,
    release_export_error: Option<NativeCallError>,
    sync_batches: Vec<Vec<NativeTransferWindow>>,
    writes: Vec<(Vec<NativeTransferWindow>, Vec<u8>)>,
    write_error: Option<NativeCallError>,
    sync_batch_error: Option<NativeCallError>,
    shutdown_calls: usize,
    shutdown_error: Option<NativeCallError>,
    reserve_error: Option<NativeCallError>,
    reserve_address: Option<u64>,
}

impl FakeBackend {
    fn fill_addresses(&self, addresses: &mut [u64]) {
        let address = if self.zero_receive_address {
            0
        } else {
            RECEIVED.as_ptr().expose_provenance() as u64
        };
        addresses.fill(address);
    }
}

impl NativeBackend for FakeBackend {
    #[cfg(feature = "hixl")]
    fn start(_: &mut RuntimeOptions) -> Result<Self, super::HixlError> {
        Ok(Self::default())
    }

    fn hccs_domain_id(&self) -> Option<u64> {
        (!self.missing_domain).then_some(7)
    }

    fn peer_op(&mut self, op: PeerOp, peer: &str, timeout_ms: u32) -> Result<(), NativeCallError> {
        assert!(timeout_ms > 0);
        match op {
            PeerOp::Connect => {
                if let Some(delay) = self.connect_delay {
                    std::thread::sleep(delay);
                }
                self.connect_error.take().map_or(Ok(()), Err)
            }
            PeerOp::Disconnect => {
                self.disconnected.push(peer.to_owned());
                self.disconnect_error.take().map_or(Ok(()), Err)
            }
        }
    }

    fn reserve_export(&mut self, _: u64, _: u64, _: usize) -> Result<u64, NativeCallError> {
        match self.reserve_error.clone() {
            Some(error) => Err(error),
            None => Ok(self.reserve_address.unwrap_or(0x1000)),
        }
    }

    fn release_export(&mut self, _: u64, _: u64) -> Result<(), NativeCallError> {
        self.release_export_error.take().map_or(Ok(()), Err)
    }

    fn release_receives(&mut self, slot_ids: &[u64]) -> Result<(), NativeCallError> {
        if let Some(error) = self.release_receive_error.take() {
            return Err(error);
        }
        assert!(slot_ids.len() <= super::MAX_BATCH_WINDOWS);
        #[cfg(feature = "hixl")]
        if let Some(log) = &self.release_log {
            log.send(slot_ids.to_vec()).unwrap();
        }
        self.released_receives += slot_ids.len();
        Ok(())
    }

    fn read_sync_batch(
        &mut self,
        windows: &[NativeTransferWindow],
        _peer: &str,
        addresses: &mut [u64],
        timeout_ms: u32,
    ) -> Result<super::NativeReadTiming, NativeCallError> {
        self.sync_batches.push(windows.to_vec());
        self.sync_timeout_ms = timeout_ms;
        if let Some(error) = self.sync_batch_error.take() {
            return Err(error);
        }
        self.fill_addresses(addresses);
        Ok(super::NativeReadTiming {
            sdk_transfer: self.sync_sdk_transfer,
        })
    }

    #[cfg(feature = "hixl")]
    fn submit_read(
        &mut self,
        windows: &[NativeTransferWindow],
        _: &str,
        _: u32,
    ) -> Result<u64, NativeCallError> {
        Ok(self
            .async_control
            .as_mut()
            .expect("unexpected async submit")
            .submit(windows))
    }

    #[cfg(feature = "hixl")]
    fn poll_read(
        &mut self,
        id: u64,
        addresses: &mut [u64],
    ) -> Result<Option<super::NativeReadTiming>, NativeCallError> {
        if !self
            .async_control
            .as_ref()
            .expect("unexpected async poll")
            .ready(id)?
        {
            return Ok(None);
        }
        self.fill_addresses(addresses);
        Ok(Some(super::NativeReadTiming {
            sdk_transfer: Some(Duration::from_micros(42)),
        }))
    }

    fn write_batch(
        &mut self,
        windows: &[NativeTransferWindow],
        _peer: &str,
        bytes: &[u8],
        _timeout_ms: u32,
    ) -> Result<(), NativeCallError> {
        self.writes.push((windows.to_vec(), bytes.to_vec()));
        self.write_error.take().map_or(Ok(()), Err)
    }

    fn shutdown(&mut self) -> Result<(), NativeCallError> {
        self.shutdown_calls += 1;
        match self.shutdown_error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

fn options() -> RuntimeOptions {
    RuntimeOptions {
        device_id: 0,
        engine_id: "127.0.0.1:7920".into(),
        receive_slots: 1,
        export_slots: 1,
        ..RuntimeOptions::default()
    }
}

#[test]
fn disconnect_only_forgets_the_successfully_closed_ub_peer() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut opts = options();
    opts.transport = super::ReadTransport::UbCtp;
    let mut core = RuntimeCore::new(FakeBackend::default(), opts).unwrap();
    core.connect("peer", deadline).unwrap();
    core.connect("other", deadline).unwrap();
    core.disconnect("peer", deadline).unwrap();
    core.disconnect("peer", deadline).unwrap();
    assert_eq!(core.backend.disconnected, ["peer"]);
    assert!(!core.connected_peers.contains("peer"));
    assert!(core.connected_peers.contains("other"));
    core.connect("peer", deadline).unwrap();
    assert!(core.connected_peers.contains("peer"));

    let mut core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    assert_eq!(
        core.disconnect("peer", deadline).unwrap_err().kind,
        HixlErrorKind::Unsupported
    );
}

#[test]
fn failed_ub_disconnect_retains_peer_and_blocks_teardown() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut opts = options();
    opts.transport = super::ReadTransport::UbCtp;
    let mut core = RuntimeCore::new(FakeBackend::default(), opts).unwrap();
    core.connect("peer", deadline).unwrap();
    core.backend.disconnect_error = Some(NativeCallError::new(None, "disconnect failed"));
    let error = core.disconnect("peer", deadline).unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::EnginePoisoned);
    assert!(core.connected_peers.contains("peer"));
    assert_eq!(core.status().state, RuntimeState::Quarantined);
    assert!(core.disconnect("missing", deadline).is_err());
    assert!(core.shutdown().is_err());
    assert_eq!(core.backend.shutdown_calls, 0);
}

#[test]
#[cfg(feature = "hixl")]
fn expired_ub_disconnect_fences_following_owner_commands() {
    let mut opts = options();
    opts.transport = super::ReadTransport::UbCtp;
    let runtime = runtime_with_fake_backend(FakeBackend::default(), opts);
    let err = runtime.disconnect("peer", Instant::now()).unwrap_err();
    assert_eq!(err.kind, HixlErrorKind::DeadlineExceeded);
    assert_eq!(runtime.status().state, RuntimeState::Quarantined);
    assert_eq!(
        read_one_slot(&runtime).unwrap_err().kind,
        HixlErrorKind::EnginePoisoned
    );
}

#[test]
#[cfg(feature = "hixl")]
fn lost_owner_refuses_new_connections_but_fences_an_admitted_close() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut opts = options();
    opts.transport = super::ReadTransport::UbCtp;
    let mut core = RuntimeCore::new(FakeBackend::default(), opts).unwrap();
    core.connect("peer", deadline).unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    let runtime = HixlRuntime {
        capabilities: Default::default(),
        info: core.info(),
        sender,
        status: Arc::new(RwLock::new(core.status())),
        owner: Mutex::new(None),
    };
    drop(receiver);

    let refused = runtime.connect("other", deadline).unwrap_err();
    assert_eq!(refused.phase, HixlPhase::Connect);
    assert_eq!(refused.kind, HixlErrorKind::InvalidState);
    assert_eq!(runtime.status().state, RuntimeState::Running);

    let uncertain = runtime.disconnect("peer", deadline).unwrap_err();
    assert_eq!(uncertain.phase, HixlPhase::Disconnect);
    assert_eq!(uncertain.kind, HixlErrorKind::EnginePoisoned);
    let status = runtime.status();
    assert_eq!(status.state, RuntimeState::Quarantined);
    assert_eq!(status.quarantined_bytes, status.allocated_bytes);
}

#[test]
#[cfg(feature = "hixl")]
fn queued_writes_observe_the_preceding_ub_disconnect_result() {
    for fail in [false, true] {
        let mut opts = options();
        opts.transport = super::ReadTransport::UbCtp;
        let backend = FakeBackend {
            disconnect_error: fail.then(|| NativeCallError::new(None, "disconnect failed")),
            ..FakeBackend::default()
        };
        let mut core = RuntimeCore::new(backend, opts).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        core.connect("peer", deadline).unwrap();
        let status = Arc::new(RwLock::new(core.status()));
        let (sender, receiver) = mpsc::sync_channel(2);
        let (close, closed) = mpsc::sync_channel(1);
        let (write, written) = mpsc::sync_channel(1);
        sender
            .send(Command::Peer {
                op: PeerOp::Disconnect,
                peer: "peer".into(),
                deadline,
                reply: close,
            })
            .unwrap();
        sender
            .send(Command::WriteBatch {
                peer: "peer".into(),
                windows: vec![(0xfeed, 4)],
                bytes: vec![0; 4],
                deadline,
                reply: write,
            })
            .unwrap();
        drop(sender);
        super::owner_loop(core, receiver, status);
        assert_eq!(closed.recv().unwrap().is_err(), fail);
        let expected = if fail {
            HixlErrorKind::EnginePoisoned
        } else {
            HixlErrorKind::InvalidState
        };
        assert_eq!(written.recv().unwrap().unwrap_err().kind, expected);
    }
}

#[cfg(feature = "hixl")]
fn runtime_with_fake_backend(backend: FakeBackend, options: RuntimeOptions) -> HixlRuntime {
    let mut core = RuntimeCore::new(backend, options).unwrap();
    core.connect("peer", Instant::now() + Duration::from_secs(1))
        .unwrap();
    let info = core.info();
    let status = Arc::new(RwLock::new(core.status()));
    let owner_status = Arc::clone(&status);
    let (sender, receiver) = mpsc::sync_channel(8);
    let owner = std::thread::spawn(move || {
        super::owner_loop(core, receiver, owner_status);
    });
    HixlRuntime {
        capabilities: Default::default(),
        info,
        sender,
        status,
        owner: Mutex::new(Some(owner)),
    }
}

#[cfg(feature = "hixl")]
fn read_one_slot(runtime: &HixlRuntime) -> Result<super::HixlReadOutcome, super::HixlError> {
    runtime.read_batch_timed_into(
        "peer",
        &[(0xfeed, RECEIVED.len())],
        Vec::with_capacity(RECEIVED.len()),
        Instant::now() + Duration::from_secs(1),
    )
}

#[test]
#[cfg(feature = "hixl")]
fn timed_hccs_read_returns_owner_queue_sdk_and_copy_durations() {
    let mut read_options = options();
    read_options.transport = super::ReadTransport::Hccs;
    read_options.buffer_pool = true;
    let runtime = runtime_with_fake_backend(
        FakeBackend {
            connect_delay: Some(Duration::from_millis(40)),
            sync_sdk_transfer: Some(Duration::from_millis(9)),
            ..FakeBackend::default()
        },
        read_options,
    );

    let (reply, _response) = mpsc::sync_channel(1);
    runtime
        .send(
            Command::Peer {
                op: PeerOp::Connect,
                peer: "queue-blocker".to_owned(),
                deadline: Instant::now() + Duration::from_secs(1),
                reply,
            },
            HixlPhase::Connect,
        )
        .unwrap();
    let outcome = read_one_slot(&runtime).unwrap();

    assert_eq!(outcome.bytes, b"read");
    assert!(outcome.timing.owner_queue >= Duration::from_millis(15));
    assert_eq!(outcome.timing.sdk_transfer, Some(Duration::from_millis(9)));
    assert!(outcome.timing.output_copy.is_some());
    assert_eq!(runtime.status().receive_slots_in_use, 0);
    runtime.shutdown().unwrap();
}

#[test]
#[cfg(feature = "hixl")]
fn timed_roce_read_returns_dispatch_completion_and_copy_durations() {
    let runtime = runtime_with_fake_backend(
        FakeBackend {
            sync_sdk_transfer: Some(Duration::from_millis(11)),
            ..FakeBackend::default()
        },
        options(),
    );
    let outcome = read_one_slot(&runtime).unwrap();

    assert_eq!(outcome.bytes, b"read");
    assert_eq!(outcome.timing.sdk_transfer, Some(Duration::from_millis(11)));
    assert!(outcome.timing.output_copy.is_some());
    assert_eq!(runtime.status().receive_slots_in_use, 0);
    runtime.shutdown().unwrap();
}

#[test]
#[cfg(feature = "hixl")]
fn timed_read_preserves_native_uncertainty_errors() {
    let mut read_options = options();
    read_options.transport = super::ReadTransport::Hccs;
    read_options.buffer_pool = true;
    let runtime = runtime_with_fake_backend(
        FakeBackend {
            sync_batch_error: Some(NativeCallError {
                status: Some(super::HIXL_TIMEOUT),
                message: "uncertain synchronous completion".to_owned(),
                accepted: true,
            }),
            ..FakeBackend::default()
        },
        read_options,
    );
    let error = read_one_slot(&runtime).unwrap_err();

    assert_eq!(error.kind, HixlErrorKind::DeadlineExceeded);
    assert!(error.read_may_be_in_flight);
    assert_eq!(runtime.status().state, RuntimeState::Quarantined);
}

#[test]
fn runtime_options_default_device_listen_port_is_unset() {
    assert_eq!(RuntimeOptions::default().device_listen_port, None);
}

#[test]
fn runtime_pool_limits_distinguish_slot_counts_from_registration_counts() {
    for (transport, buffer_pool) in [
        (super::ReadTransport::Roce, true),
        (super::ReadTransport::Hccs, true),
        (super::ReadTransport::HccsFabric, false),
    ] {
        let opts = RuntimeOptions {
            transport,
            buffer_pool,
            receive_slots: 4096,
            export_slots: 4096,
            ..options()
        };
        assert!(validate_options(&opts).is_ok());
        for (receive_slots, export_slots) in [(0, 1), (1, 0), (4097, 1), (1, 4097)] {
            assert_eq!(
                validate_options(&RuntimeOptions {
                    receive_slots,
                    export_slots,
                    ..opts.clone()
                })
                .unwrap_err()
                .kind,
                HixlErrorKind::InvalidArgument
            );
        }
    }
    for transport in [super::ReadTransport::Roce, super::ReadTransport::UbCtp] {
        let direct = RuntimeOptions {
            transport,
            receive_slots: 2000,
            export_slots: 2000,
            ..options()
        };
        assert!(validate_options(&direct).is_ok());
        assert_eq!(
            validate_options(&RuntimeOptions {
                receive_slots: 2001,
                ..direct
            })
            .unwrap_err()
            .kind,
            HixlErrorKind::ResourceExhausted
        );
    }
}

#[test]
fn runtime_options_reserve_two_gib_of_host_slots() {
    let reserved = RuntimeOptions::default();
    assert!(validate_options(&reserved).is_ok());
    assert_eq!(
        WINDOW_BYTES * (reserved.receive_slots + reserved.export_slots),
        2 * 1024 * 1024 * 1024
    );
}

#[test]
fn runtime_accepts_host_pools_larger_than_one_gib_and_128_slots_per_side() {
    let core = RuntimeCore::new(
        FakeBackend::default(),
        RuntimeOptions {
            receive_slots: 129,
            export_slots: 130,
            ..RuntimeOptions::default()
        },
    )
    .unwrap();
    assert_eq!(core.status().allocated_bytes, 1036 * MIB);
    assert_eq!(core.status().export_slots, 130);
}

#[test]
fn slot_state_capacity_overflow_is_a_structured_startup_error() {
    // usize::MAX u64 elements cannot fit in a Vec on any target. No memory
    // pressure is needed to exercise the fallible reservation error path.
    let error = super::reserve_slot_states::<u64>(usize::MAX, "export").unwrap_err();
    assert_eq!(error.phase, HixlPhase::Initialize);
    assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
}

#[test]
fn runtime_core_rejects_zero_device_listen_port_before_backend_entry() {
    let mut opts = options();
    opts.device_listen_port = Some(0);
    let error = match RuntimeCore::new(FakeBackend::default(), opts) {
        Ok(_) => panic!("zero device listen port must be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
    assert!(error.message.contains("device_listen_port"));
}

#[test]
fn runtime_core_preserves_max_device_listen_port() {
    let mut opts = options();
    opts.device_listen_port = Some(u16::MAX);
    let core = RuntimeCore::new(FakeBackend::default(), opts).unwrap();
    assert_eq!(core.options.device_listen_port, Some(u16::MAX));
}

#[test]
fn auto_direct_rejects_unresolved_startup_and_relay_options() {
    let options = RuntimeOptions {
        transport: super::ReadTransport::AutoDirect,
        device_listen_port: Some(17920),
        ..options()
    };
    assert!(RuntimeCore::new(FakeBackend::default(), options.clone()).is_err());
    assert!(
        validate_options(&RuntimeOptions {
            buffer_pool: true,
            ..options
        })
        .is_err()
    );
}

#[test]
fn runtime_core_uses_a_generation_created_before_native_startup() {
    let core =
        RuntimeCore::new_with_generation(|_| Ok(FakeBackend::default()), options(), 42).unwrap();
    assert_eq!(core.info().generation, 42);
}

#[test]
fn separate_runtime_instances_have_distinct_nonzero_generations() {
    let first = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    let second = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    assert_ne!(first.info().generation, 0);
    assert_ne!(first.info().generation, second.info().generation);
}

#[test]
fn pooled_links_budget_both_device_pools_and_publish_canonical_identity() {
    for transport in [super::ReadTransport::Roce, super::ReadTransport::Hccs] {
        let core = RuntimeCore::new(
            FakeBackend::default(),
            RuntimeOptions {
                transport,
                buffer_pool: true,
                buffer_pool_count: 4,
                buffer_pool_size_mib: 8,
                ..options()
            },
        )
        .unwrap();
        assert_eq!(core.status().relay_hbm_budget_bytes, 64 * MIB);
        assert_eq!(core.status().allocated_bytes, 2 * WINDOW_BYTES);
        assert_eq!(core.info().transport, transport);
        assert_eq!(core.info().buffer_pool_count, 4);
        assert_eq!(core.info().buffer_pool_size_mib, 8);
        assert_eq!(
            core.info().hccs_domain_id,
            (transport == super::ReadTransport::Hccs).then_some(7)
        );
    }
}

#[test]
fn direct_roce_ignores_unused_pool_dimensions() {
    let core = RuntimeCore::new(
        FakeBackend::default(),
        RuntimeOptions {
            buffer_pool_count: 0,
            buffer_pool_size_mib: usize::MAX,
            ..options()
        },
    )
    .unwrap();
    assert_eq!(core.status().transport, super::ReadTransport::Roce);
    assert_eq!(core.status().relay_hbm_budget_bytes, 0);
    assert_eq!(core.info().buffer_pool_count, 0);
    assert_eq!(core.info().buffer_pool_size_mib, 0);
    assert_eq!(core.info().hccs_domain_id, None);
}

#[test]
fn ub_ctp_requires_and_publishes_verified_domain() {
    let opts = RuntimeOptions {
        transport: super::ReadTransport::UbCtp,
        ..options()
    };
    let core = RuntimeCore::new(FakeBackend::default(), opts.clone()).unwrap();
    assert_eq!(core.info().hccs_domain_id, Some(7));
    assert_eq!(core.status().hccs_domain_id, Some(7));

    let backend = FakeBackend {
        missing_domain: true,
        ..FakeBackend::default()
    };
    let Err(error) = RuntimeCore::new(backend, opts) else {
        panic!("UB CTP started without a verified domain");
    };
    assert_eq!(error.kind, HixlErrorKind::Unsupported);
}

#[test]
fn fabric_mem_publishes_verified_domain_and_no_hbm_budget() {
    let opts = RuntimeOptions {
        transport: super::ReadTransport::HccsFabric,
        ..options()
    };
    let core = RuntimeCore::new(FakeBackend::default(), opts.clone()).unwrap();
    assert_eq!(core.info().transport, super::ReadTransport::HccsFabric);
    assert_eq!(core.info().hccs_domain_id, Some(7));
    assert_eq!(core.status().hccs_domain_id, Some(7));
    assert_eq!(core.info().buffer_pool_count, 0);
    assert_eq!(core.info().buffer_pool_size_mib, 0);
    assert_eq!(core.status().relay_hbm_budget_bytes, 0);
    assert_eq!(
        validate_options(&RuntimeOptions {
            buffer_pool: true,
            ..opts
        })
        .unwrap_err()
        .kind,
        HixlErrorKind::InvalidArgument
    );
}

#[test]
fn hccs_without_pool_is_rejected_during_validation() {
    let error = validate_options(&RuntimeOptions {
        transport: super::ReadTransport::Hccs,
        ..options()
    })
    .unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
    assert_eq!(error.phase, HixlPhase::Initialize);
}

#[test]
fn pooled_links_reject_invalid_dimensions_and_overbudget_hbm() {
    for transport in [super::ReadTransport::Roce, super::ReadTransport::Hccs] {
        for (count, size, kind) in [
            (0, 8, HixlErrorKind::InvalidArgument),
            (4, 0, HixlErrorKind::InvalidArgument),
            (65, 8, HixlErrorKind::InvalidArgument),
            (4, 65, HixlErrorKind::InvalidArgument),
            (64, 8, HixlErrorKind::ResourceExhausted),
            (usize::MAX, usize::MAX, HixlErrorKind::InvalidArgument),
        ] {
            let error = validate_options(&RuntimeOptions {
                transport,
                buffer_pool: true,
                buffer_pool_count: count,
                buffer_pool_size_mib: size,
                ..options()
            })
            .unwrap_err();
            assert_eq!(error.kind, kind);
        }
    }
}

#[test]
#[cfg(feature = "hixl")]
fn bounded_owner_queue_refuses_pressure_without_native_dispatch() {
    let core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    let (sender, _receiver) = mpsc::sync_channel(1);
    let runtime = HixlRuntime {
        capabilities: Default::default(),
        info: core.info(),
        sender,
        status: Arc::new(RwLock::new(core.status())),
        owner: Mutex::new(None),
    };
    let (reply, _response) = mpsc::sync_channel(1);
    runtime
        .send(Command::Quarantine { reply }, HixlPhase::Quarantine)
        .unwrap();
    let error = read_one_slot(&runtime).unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);
    assert!(!error.read_may_be_in_flight);
    assert_eq!(runtime.status().state, RuntimeState::Running);
    assert_eq!(core.backend.shutdown_calls, 0);
}

#[test]
#[cfg(feature = "hixl")]
fn completed_read_release_survives_full_owner_queue() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    core.connect("peer", deadline).unwrap();
    let pinned = core
        .read_batch(
            "peer",
            &[(0xfeed, 4)],
            super::ReadTarget::Copy(Vec::with_capacity(4)),
            deadline,
            Duration::ZERO,
        )
        .unwrap();
    assert_eq!(core.status().receive_slots_in_use, 1);
    let (sender, receiver) = mpsc::sync_channel(1);
    let runtime = HixlRuntime {
        capabilities: Default::default(),
        info: core.info(),
        sender,
        status: Arc::new(RwLock::new(core.status())),
        owner: Mutex::new(None),
    };
    let (reply, response) = mpsc::sync_channel(1);
    runtime
        .send(
            Command::Peer {
                op: PeerOp::Connect,
                peer: "peer".to_owned(),
                deadline,
                reply,
            },
            HixlPhase::Connect,
        )
        .unwrap();

    let owner_status = Arc::clone(&runtime.status);
    let (started, start) = mpsc::sync_channel(0);
    let (finished, finish) = mpsc::channel();
    let slots = pinned.slot_ids();
    let owner = std::thread::scope(|scope| {
        let runtime = &runtime;
        scope.spawn(move || {
            started.send(()).unwrap();
            runtime.release_pinned(slots);
            finished.send(()).unwrap();
        });
        start.recv().unwrap();
        // The queue is full until the fake owner starts. The releasing caller
        // must retain responsibility while waiting for space and the result.
        let finished_early = finish.recv_timeout(Duration::from_millis(100)).is_ok();
        let owner = std::thread::spawn(move || super::owner_loop(core, receiver, owner_status));
        response
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert!(
            !finished_early,
            "release returned while the owner queue was full"
        );
        finish.recv_timeout(Duration::from_secs(2)).unwrap();
        owner
    });
    assert_eq!(runtime.status().receive_slots_in_use, 0);
    runtime.shutdown().unwrap();
    owner.join().unwrap();
}

#[test]
#[cfg(feature = "hixl")]
fn completed_read_release_marks_disconnected_owner_quarantined() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    core.connect("peer", deadline).unwrap();
    let pinned = core
        .read_batch(
            "peer",
            &[(0xfeed, 4)],
            super::ReadTarget::Copy(Vec::with_capacity(4)),
            deadline,
            Duration::ZERO,
        )
        .unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    drop(receiver);
    let runtime = HixlRuntime {
        capabilities: Default::default(),
        info: core.info(),
        sender,
        status: Arc::new(RwLock::new(core.status())),
        owner: Mutex::new(None),
    };

    runtime.release_pinned(pinned.slot_ids());

    let status = runtime.status();
    assert_eq!(status.state, RuntimeState::Quarantined);
    assert_eq!(status.receive_slots_in_use, 1);
    assert_eq!(status.quarantined_bytes, status.allocated_bytes);
}

#[test]
#[cfg(feature = "hixl")]
fn lost_owner_reply_preserves_read_and_write_uncertainty() {
    for phase in [HixlPhase::CompleteRead, HixlPhase::WriteBatch] {
        let (reply, receiver) = mpsc::sync_channel::<Result<(), super::HixlError>>(1);
        drop(reply);
        let error = super::recv_reply(receiver, phase).unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::EnginePoisoned);
        assert!(error.read_may_be_in_flight);
    }
}

#[test]
#[cfg(feature = "hixl")]
fn completed_export_release_survives_full_owner_queue() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    let first = core.reserve_export_slot(4, deadline).unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    let runtime = Arc::new(HixlRuntime {
        capabilities: Default::default(),
        info: core.info(),
        sender,
        status: Arc::new(RwLock::new(core.status())),
        owner: Mutex::new(None),
    });
    let (reply, response) = mpsc::sync_channel(1);
    runtime
        .send(
            Command::Peer {
                op: PeerOp::Connect,
                peer: "peer".to_owned(),
                deadline,
                reply,
            },
            HixlPhase::Connect,
        )
        .unwrap();

    let releasing_runtime = Arc::clone(&runtime);
    let (started, start) = mpsc::sync_channel(0);
    let (finished, finish) = mpsc::channel();
    let releasing = std::thread::spawn(move || {
        started.send(()).unwrap();
        // SAFETY: no Rust reservation was created and the slot was never published.
        let result =
            unsafe { releasing_runtime.release_exports(vec![(first.slot_id, first.generation)]) };
        finished.send(result).unwrap();
    });
    start.recv_timeout(Duration::from_secs(2)).unwrap();
    let early = finish.recv_timeout(Duration::from_millis(100));
    let owner_status = Arc::clone(&runtime.status);
    let owner = std::thread::spawn(move || super::owner_loop(core, receiver, owner_status));
    response
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert_eq!(early, Err(mpsc::RecvTimeoutError::Timeout));
    finish
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    releasing.join().unwrap();
    let status = runtime.status();
    assert_eq!(status.state, RuntimeState::Running);
    assert_eq!(status.export_slots_in_use, 0);
    assert_eq!(status.quarantined_bytes, 0);

    // Request the descriptor directly so the fake address is never wrapped as a Rust buffer.
    let (reply, response) = mpsc::sync_channel(1);
    runtime
        .send(
            Command::ReserveExports {
                lengths: vec![4],
                deadline: Instant::now() + Duration::from_secs(2),
                reply,
            },
            HixlPhase::PrepareExport,
        )
        .unwrap();
    let windows = response
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert_eq!(windows.len(), 1);
    let second = &windows[0];
    assert_eq!(second.slot_id, first.slot_id);
    assert_ne!(second.generation, first.generation);
    // SAFETY: this slot was also never published or borrowed.
    unsafe { runtime.release_exports(vec![(second.slot_id, second.generation)]) }.unwrap();
    runtime.shutdown().unwrap();
    owner.join().unwrap();
}

#[test]
#[cfg(feature = "hixl")]
fn completed_export_release_marks_disconnected_owner_quarantined() {
    let mut core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    let slot = core
        .reserve_export_slot(4, Instant::now() + Duration::from_secs(1))
        .unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    drop(receiver);
    let runtime = HixlRuntime {
        capabilities: Default::default(),
        info: core.info(),
        sender,
        status: Arc::new(RwLock::new(core.status())),
        owner: Mutex::new(None),
    };

    // SAFETY: the slot was never published or borrowed.
    let error =
        unsafe { runtime.release_exports(vec![(slot.slot_id, slot.generation)]) }.unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::EnginePoisoned);
    let status = runtime.status();
    assert_eq!(status.state, RuntimeState::Quarantined);
    assert_eq!(status.export_slots_in_use, 1);
    assert_eq!(status.quarantined_bytes, status.allocated_bytes);
}

#[test]
fn native_export_release_failure_quarantines_slot() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let backend = FakeBackend {
        release_export_error: Some(NativeCallError {
            status: None,
            message: "native release failed".to_owned(),
            accepted: true,
        }),
        ..FakeBackend::default()
    };
    let mut core = RuntimeCore::new(backend, options()).unwrap();
    let slot = core.reserve_export_slot(4, deadline).unwrap();
    let error = core
        .release_export(slot.slot_id, slot.generation)
        .unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::EnginePoisoned);
    let status = core.status();
    assert_eq!(status.state, RuntimeState::Quarantined);
    assert_eq!(status.export_slots_in_use, 1);
    assert_eq!(status.quarantined_bytes, WINDOW_BYTES);
    assert!(core.reserve_export_slot(4, deadline).is_err());
}

#[test]
fn export_batch_rolls_back_partial_allocation_and_rejects_stale_release() {
    let mut opts = options();
    opts.export_slots = 2;
    let mut core = RuntimeCore::new(FakeBackend::default(), opts).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let error = core.reserve_exports(&[1, 0], deadline).unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
    assert_eq!(core.status().export_slots_in_use, 0);
    let pair = core.reserve_exports(&[3, 2], deadline).unwrap();
    assert_eq!((pair[0].length, pair[1].length), (3, 2));
    let ids: Vec<_> = pair.iter().map(|s| (s.slot_id, s.generation)).collect();
    core.release_exports(&ids).unwrap();
    let _new = core.reserve_exports(&[1, 1], deadline).unwrap();
    assert!(core.release_exports(&ids).is_err());
    assert_eq!(core.status().export_slots_in_use, 2);
}

#[test]
fn export_reservation_pins_the_slot_and_rejects_stale_release_after_reuse() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    let first = core.reserve_export_slot(3, deadline).unwrap();
    assert_eq!((first.address, first.length), (0x1000, 3));
    assert_eq!(core.status().export_slots_in_use, 1);
    assert_eq!(
        core.reserve_export_slot(1, deadline).unwrap_err().kind,
        HixlErrorKind::ResourceExhausted
    );

    core.release_export(first.slot_id, first.generation)
        .unwrap();
    let second = core.reserve_export_slot(WINDOW_BYTES, deadline).unwrap();
    assert_eq!(second.length, WINDOW_BYTES);
    assert_ne!(first.generation, second.generation);
    assert_eq!(
        core.release_export(first.slot_id, first.generation)
            .unwrap_err()
            .kind,
        HixlErrorKind::InvalidArgument
    );
}

#[test]
fn reserving_an_export_rejects_lengths_outside_the_slot() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    for length in [0, WINDOW_BYTES + 1] {
        assert_eq!(
            core.reserve_export_slot(length, deadline).unwrap_err().kind,
            HixlErrorKind::InvalidArgument
        );
    }
    assert_eq!(core.status().export_slots_in_use, 0);
}

#[test]
fn a_rejected_reservation_frees_its_slot() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let backend = FakeBackend {
        reserve_error: Some(NativeCallError {
            status: None,
            message: "rejected".to_owned(),
            accepted: false,
        }),
        ..FakeBackend::default()
    };
    let mut core = RuntimeCore::new(backend, options()).unwrap();
    assert!(core.reserve_export_slot(1, deadline).is_err());
    assert_eq!(core.status().export_slots_in_use, 0);
    assert_eq!(core.status().state, RuntimeState::Running);
}

// options() reserves one receive and one export slot, in separate pools.
fn single_slot_pool_bytes(transport: super::ReadTransport) -> usize {
    if transport.is_fabric_mem() {
        2 * 1024 * MIB
    } else {
        2 * WINDOW_BYTES
    }
}

#[test]
fn runtime_status_matches_host_admission_after_shutdown() {
    for transport in [
        super::ReadTransport::Roce,
        super::ReadTransport::UbCtp,
        super::ReadTransport::HccsFabric,
    ] {
        let host_bytes = single_slot_pool_bytes(transport);
        let opts = RuntimeOptions {
            transport,
            ..options()
        };
        let mut budget = super::GroupHostBudget {
            host_bytes: u64::try_from(host_bytes).unwrap(),
        };
        budget.validate(std::slice::from_ref(&opts)).unwrap();
        budget.host_bytes -= 1;
        let error = budget.validate(std::slice::from_ref(&opts)).unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::ResourceExhausted);

        let mut core = RuntimeCore::new(FakeBackend::default(), opts).unwrap();
        assert_eq!(core.info().window_bytes, WINDOW_BYTES);
        assert_eq!(core.status().allocated_bytes, host_bytes);
        assert_eq!(core.status().quarantined_bytes, 0);
        core.shutdown().unwrap();
        assert_eq!(core.status().allocated_bytes, 0);
        assert_eq!(core.status().quarantined_bytes, 0);
    }
}

#[test]
fn single_slot_quarantine_charges_only_one_window_until_generation_quarantine() {
    for transport in [
        super::ReadTransport::Roce,
        super::ReadTransport::UbCtp,
        super::ReadTransport::HccsFabric,
    ] {
        let host_bytes = single_slot_pool_bytes(transport);
        let opts = RuntimeOptions {
            transport,
            ..options()
        };
        let backend = FakeBackend {
            reserve_address: Some(0),
            ..FakeBackend::default()
        };
        let mut core = RuntimeCore::new(backend, opts).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        assert_eq!(
            core.reserve_export_slot(1, deadline).unwrap_err().kind,
            HixlErrorKind::EnginePoisoned
        );
        assert_eq!(core.status().allocated_bytes, host_bytes);
        assert_eq!(core.status().quarantined_bytes, WINDOW_BYTES);
        assert_eq!(
            core.shutdown().unwrap_err().kind,
            HixlErrorKind::ShutdownIncomplete
        );
        assert_eq!(core.status().allocated_bytes, host_bytes);
        assert_eq!(core.status().quarantined_bytes, WINDOW_BYTES);

        core.quarantine().unwrap();
        core.quarantine().unwrap();
        assert_eq!(core.status().quarantined_bytes, host_bytes);
        assert_eq!(core.status().export_slots_in_use, 1);
        assert_eq!(core.status().receive_slots_in_use, 0);
    }
}

#[test]
fn a_reservation_without_an_address_quarantines_the_generation() {
    let deadline = Instant::now() + Duration::from_secs(1);
    let backend = FakeBackend {
        reserve_address: Some(0),
        ..FakeBackend::default()
    };
    let mut core = RuntimeCore::new(backend, options()).unwrap();
    assert_eq!(
        core.reserve_export_slot(1, deadline).unwrap_err().kind,
        HixlErrorKind::EnginePoisoned
    );
    assert_eq!(core.status().quarantined_bytes, WINDOW_BYTES);
}

#[test]
fn an_export_reservation_writes_through_to_its_memory() {
    let mut memory = vec![0_u8; 4];
    {
        let window = super::ExportWindow {
            slot_id: 0,
            generation: 1,
            address: memory.as_ptr().expose_provenance() as u64,
            length: 3,
        };
        // SAFETY: the initialized `memory` outlives the reservation and
        // nothing else accesses it during this scope.
        let mut reservation =
            unsafe { super::ReservedExport::from_raw(window, memory.as_mut_ptr()) };
        assert_eq!(reservation.as_mut_slice().len(), 3);
        reservation.as_mut_slice().copy_from_slice(b"abc");
    }
    assert_eq!(memory, b"abc\0");
}

#[test]
fn explicit_quarantine_retains_unresolved_export_generation() {
    let mut core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    let window = core
        .reserve_export_slot(
            3,
            std::time::Instant::now() + std::time::Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(core.status().allocated_bytes, 2 * WINDOW_BYTES);
    assert_eq!(core.status().quarantined_bytes, 0);

    core.quarantine().unwrap();

    let status = core.status();
    assert_eq!(status.state, RuntimeState::Quarantined);
    assert_eq!(status.allocated_bytes, 2 * WINDOW_BYTES);
    assert_eq!(status.quarantined_bytes, 2 * WINDOW_BYTES);
    assert_eq!(status.export_slots_in_use, 1);
    assert_eq!(status.receive_slots_in_use, 0);
    let release = core
        .release_export(window.slot_id, window.generation)
        .unwrap_err();
    assert_eq!(release.kind, HixlErrorKind::EnginePoisoned);
    let shutdown = core.shutdown().unwrap_err();
    assert_eq!(shutdown.kind, HixlErrorKind::ShutdownIncomplete);
    assert_eq!(core.backend.shutdown_calls, 0);
}

#[test]
fn failed_start_cleanup_cannot_be_a_safe_unsupported_capability() {
    let error = map_native_error(
        HixlPhase::Initialize,
        NativeCallError {
            status: Some(HIXL_UNSUPPORTED),
            message: "registered startup memory remains retained".to_owned(),
            accepted: true,
        },
        HixlErrorKind::NativeFailure,
    );
    assert_eq!(error.kind, HixlErrorKind::ShutdownIncomplete);
    assert_eq!(error.native_status, Some(HIXL_UNSUPPORTED));
}

const MIB: usize = 1024 * 1024;

fn batch_options(receive_slots: usize) -> RuntimeOptions {
    RuntimeOptions {
        receive_slots,
        export_slots: 1,
        ..options()
    }
}

fn batch_windows(count: usize, len: usize) -> Vec<(u64, usize)> {
    (0..count)
        .map(|index| (0x10_0000 + (index * len) as u64, len))
        .collect()
}

fn connected_batch_core(mut core: RuntimeCore<FakeBackend>) -> RuntimeCore<FakeBackend> {
    core.connect("peer", Instant::now() + Duration::from_secs(1))
        .unwrap();
    core
}

fn read_two_slots(
    core: &mut RuntimeCore<FakeBackend>,
) -> Result<super::PinnedRead, super::HixlError> {
    core.read_batch(
        "peer",
        &batch_windows(2, WINDOW_BYTES),
        super::ReadTarget::Copy(Vec::with_capacity(2 * WINDOW_BYTES)),
        Instant::now() + Duration::from_secs(1),
        Duration::ZERO,
    )
}

#[test]
fn batch_read_transfers_100_and_128_mib_in_one_sync_call_each() {
    for count in [25, 32] {
        let mut core = connected_batch_core(
            RuntimeCore::new(FakeBackend::default(), batch_options(count)).unwrap(),
        );
        let windows = batch_windows(count, WINDOW_BYTES);
        let length = count * WINDOW_BYTES;
        let outcome = core
            .read_batch(
                "peer",
                &windows,
                super::ReadTarget::Copy(Vec::with_capacity(length)),
                Instant::now() + Duration::from_secs(1),
                Duration::ZERO,
            )
            .unwrap();

        assert!(outcome.output.is_empty());
        assert!(outcome.output.capacity() >= length);
        assert_eq!(core.backend.sync_batches.len(), 1);
        let submitted = &core.backend.sync_batches[0];
        assert_eq!(submitted.len(), count);
        for (index, window) in submitted.iter().enumerate() {
            assert_eq!(window.slot_id, index as u64);
            assert_eq!(window.remote_addr, windows[index].0);
            assert_eq!(window.len, WINDOW_BYTES);
        }
        assert_eq!(core.status().receive_slots_in_use, count);
        core.release_receives(&outcome.slot_ids()).unwrap();
        assert_eq!(core.status().receive_slots_in_use, 0);
        assert_eq!(core.status().state, RuntimeState::Running);
        core.shutdown().unwrap();
    }
}

#[test]
fn batch_read_rejects_invalid_window_sets_before_native_entry() {
    let mut core =
        connected_batch_core(RuntimeCore::new(FakeBackend::default(), batch_options(4)).unwrap());
    let deadline = Instant::now() + Duration::from_secs(1);
    let cases: Vec<(Vec<(u64, usize)>, usize)> = vec![
        (Vec::new(), 0),
        (vec![(u64::MAX, 4)], 4),
        (vec![(0x1000, 4); 5], 20),
        (vec![(0x1000, WINDOW_BYTES + 1)], WINDOW_BYTES + 1),
        (vec![(0x1000, 4)], 3),
        (vec![(0, 4)], 4),
        (vec![(0x1000, 0)], 0),
    ];
    for (windows, output_len) in cases {
        let error = core
            .read_batch(
                "peer",
                &windows,
                super::ReadTarget::Copy(Vec::with_capacity(output_len)),
                deadline,
                Duration::ZERO,
            )
            .unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
    }
    assert!(core.backend.sync_batches.is_empty());
    assert_eq!(core.status().receive_slots_in_use, 0);
}

#[test]
fn both_planes_use_one_sync_read_call_and_report_timing() {
    for (transport, buffer_pool) in [
        (super::ReadTransport::Roce, false),
        (super::ReadTransport::Roce, true),
        (super::ReadTransport::UbCtp, false),
        (super::ReadTransport::Hccs, true),
    ] {
        let mut opts = batch_options(2);
        opts.transport = transport;
        opts.buffer_pool = buffer_pool;
        let backend = FakeBackend {
            sync_sdk_transfer: Some(Duration::from_millis(7)),
            ..FakeBackend::default()
        };
        let mut core = connected_batch_core(RuntimeCore::new(backend, opts).unwrap());
        let outcome = core
            .read_batch(
                "peer",
                &batch_windows(2, WINDOW_BYTES),
                super::ReadTarget::Copy(Vec::with_capacity(2 * WINDOW_BYTES)),
                Instant::now() + Duration::from_secs(1),
                Duration::from_millis(3),
            )
            .unwrap();

        assert!(outcome.output.is_empty());
        assert!(outcome.output.capacity() >= 2 * WINDOW_BYTES);
        assert_eq!(core.backend.sync_batches.len(), 1, "{transport:?}");
        assert_eq!(core.backend.sync_batches[0].len(), 2);
        assert!((1..=1000).contains(&core.backend.sync_timeout_ms));
        assert_eq!(outcome.timing.owner_queue, Duration::from_millis(3));
        assert_eq!(outcome.timing.sdk_transfer, Some(Duration::from_millis(7)));
        assert_eq!(outcome.timing.output_copy, None);
        core.release_receives(&outcome.slot_ids()).unwrap();
        assert_eq!(core.status().receive_slots_in_use, 0);
        core.shutdown().unwrap();
    }
}

#[test]
fn expired_read_deadline_leaves_slots_available_without_native_dispatch() {
    for (transport, buffer_pool) in [
        (super::ReadTransport::Roce, false),
        (super::ReadTransport::Roce, true),
        (super::ReadTransport::UbCtp, false),
        (super::ReadTransport::Hccs, true),
    ] {
        let mut opts = batch_options(2);
        opts.transport = transport;
        opts.buffer_pool = buffer_pool;
        let mut core =
            connected_batch_core(RuntimeCore::new(FakeBackend::default(), opts).unwrap());
        let deadline = Instant::now()
            .checked_sub(Duration::from_millis(1))
            .unwrap();
        let error = core
            .read_batch(
                "peer",
                &batch_windows(2, WINDOW_BYTES),
                super::ReadTarget::Copy(Vec::with_capacity(2 * WINDOW_BYTES)),
                deadline,
                Duration::ZERO,
            )
            .unwrap_err();

        assert_eq!(error.kind, HixlErrorKind::DeadlineExceeded);
        assert!(!error.read_may_be_in_flight);
        assert_eq!(core.status().state, RuntimeState::Running);
        assert_eq!(core.status().receive_slots_in_use, 0);
        assert!(core.backend.sync_batches.is_empty());
        core.shutdown().unwrap();
    }
}

#[test]
fn uncertain_sync_read_quarantines_every_slot_on_both_planes() {
    for (transport, buffer_pool) in [
        (super::ReadTransport::Roce, false),
        (super::ReadTransport::Roce, true),
        (super::ReadTransport::UbCtp, false),
        (super::ReadTransport::Hccs, true),
    ] {
        for (status, kind) in [
            (Some(super::HIXL_TIMEOUT), HixlErrorKind::DeadlineExceeded),
            (None, HixlErrorKind::EnginePoisoned),
        ] {
            let mut opts = batch_options(2);
            opts.transport = transport;
            opts.buffer_pool = buffer_pool;
            let backend = FakeBackend {
                sync_batch_error: Some(NativeCallError {
                    status,
                    message: "batch sync outcome is uncertain".into(),
                    accepted: true,
                }),
                ..FakeBackend::default()
            };
            let mut core = connected_batch_core(RuntimeCore::new(backend, opts).unwrap());
            let error = read_two_slots(&mut core).unwrap_err();
            assert_eq!(error.kind, kind, "{transport:?}");
            assert!(error.read_may_be_in_flight);
            assert_eq!(core.status().state, RuntimeState::Quarantined);
            assert_eq!(core.status().receive_slots_in_use, 2);
            assert_eq!(core.status().quarantined_bytes, 2 * WINDOW_BYTES);
            let reuse = read_two_slots(&mut core).unwrap_err();
            assert_eq!(reuse.kind, HixlErrorKind::EnginePoisoned);
            assert!(!reuse.read_may_be_in_flight);
            assert_eq!(core.backend.sync_batches.len(), 1);
            assert_eq!(core.backend.shutdown_calls, 0);
            assert!(core.shutdown().is_err());
        }
    }
}

#[test]
#[cfg(feature = "hixl")]
fn startup_fallback_requires_a_known_domain_and_clean_refusal() {
    use super::StartupFallback;
    let failure = |step, status| {
        super::classify_start_failure(
            step,
            super::failed_start_error(
                std::ptr::null_mut(),
                status,
                "same text regardless of domain".into(),
            ),
        )
    };
    for step in [0, 1, 2, 4, 5, 6, 9, 11, 12, u8::MAX] {
        let error = failure(step, HIXL_UNSUPPORTED);
        assert_eq!(error.kind, HixlErrorKind::NativeFailure, "step {step}");
        assert_eq!(error.native_status, Some(HIXL_UNSUPPORTED));
        assert_eq!(error.startup_fallback, None);
    }
    for (step, expected) in [
        (3, StartupFallback::NoVisibleDevice),
        (7, StartupFallback::VersionUnsupported),
        (8, StartupFallback::TransportUnsupported),
        (10, StartupFallback::EngineUnsupported),
    ] {
        let error = failure(step, HIXL_UNSUPPORTED);
        assert_eq!(error.kind, HixlErrorKind::Unsupported);
        assert_eq!(error.startup_fallback, Some(expected));
        assert_eq!(
            error.native_status,
            (step == 10).then_some(HIXL_UNSUPPORTED)
        );
        for code in [1, super::HIXL_TIMEOUT, super::HIXL_RESOURCE_EXHAUSTED] {
            assert_eq!(failure(step, code).startup_fallback, None);
        }
    }
}

#[test]
#[cfg(feature = "hixl")]
fn failed_start_error_retains_the_native_runtime() {
    let _guard = super::RETAINED_START_TEST.lock().unwrap();
    let before = super::retained_start_count();
    let error = super::failed_start_error(
        std::ptr::without_provenance_mut::<std::ffi::c_void>(0x2000),
        HIXL_UNSUPPORTED,
        "HIXL Initialize failed".to_owned(),
    );
    assert!(error.accepted, "a retained handle is never a safe refusal");
    assert_eq!(error.status, Some(HIXL_UNSUPPORTED));
    let retained_error = super::classify_start_failure(3, error.clone());
    assert_eq!(retained_error.kind, HixlErrorKind::ShutdownIncomplete);
    assert_eq!(retained_error.startup_fallback, None);
    assert!(
        error
            .message
            .contains("retained with its device resources until process exit"),
        "{}",
        error.message
    );
    assert_eq!(super::retained_start_count(), before + 1);
    let retained = super::retained_starts();
    let last = retained.last().expect("the failed start is retained");
    assert_eq!(last.address, 0x2000);
    assert_eq!(last.status, Some(HIXL_UNSUPPORTED));

    // A null handle is a clean failure: nothing is retained and preferred
    // mode may still treat the status as a capability refusal.
    let clean = super::failed_start_error(
        std::ptr::null_mut(),
        HIXL_UNSUPPORTED,
        "HIXL Initialize failed".to_owned(),
    );
    assert!(!clean.accepted);
    assert!(!clean.message.contains("retained"));
    assert_eq!(super::retained_start_count(), before + 1);
}

#[test]
#[cfg(feature = "hixl")]
fn failed_native_cleanup_stays_retryable_until_shutdown_succeeds() {
    let runtime = runtime_with_fake_backend(
        FakeBackend {
            shutdown_error: Some(NativeCallError::new(Some(9), "aclrtResetDevice failed")),
            ..FakeBackend::default()
        },
        options(),
    );

    let error = runtime.shutdown().unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::ShutdownIncomplete);
    assert_eq!(runtime.status().state, RuntimeState::ShutdownFailed);
    assert_eq!(runtime.status().allocated_bytes, 2 * WINDOW_BYTES);
    assert_eq!(runtime.status().quarantined_bytes, 0);

    // Cleanup stays retryable, but no data-plane operation may re-enter.
    let blocked = read_one_slot(&runtime).unwrap_err();
    assert_eq!(blocked.kind, HixlErrorKind::ShutdownIncomplete);

    runtime.shutdown().unwrap();
    assert_eq!(runtime.status().state, RuntimeState::Shutdown);
    assert_eq!(runtime.status().allocated_bytes, 0);
    // A completed shutdown stays idempotent.
    runtime.shutdown().unwrap();
}

#[test]
fn retained_native_generation_never_reenters_cleanup() {
    for (transport, during_connect) in [
        (super::ReadTransport::Roce, true),
        (super::ReadTransport::Roce, false),
        (super::ReadTransport::UbCtp, true),
        (super::ReadTransport::UbCtp, false),
        (super::ReadTransport::HccsFabric, true),
        (super::ReadTransport::HccsFabric, false),
    ] {
        let host_bytes = single_slot_pool_bytes(transport);
        let retained = NativeCallError::new(Some(super::HIXL_QUARANTINED), "ownership unknown");
        let backend = FakeBackend {
            connect_error: during_connect.then(|| retained.clone()),
            shutdown_error: (!during_connect).then_some(retained),
            ..FakeBackend::default()
        };
        let mut core = RuntimeCore::new(
            backend,
            RuntimeOptions {
                transport,
                ..options()
            },
        )
        .unwrap();
        if during_connect {
            let error = core
                .connect("peer", Instant::now() + Duration::from_secs(1))
                .unwrap_err();
            assert_eq!(error.kind, HixlErrorKind::EnginePoisoned);
        } else {
            assert_eq!(
                core.shutdown().unwrap_err().kind,
                HixlErrorKind::ShutdownIncomplete
            );
        }
        assert_eq!(core.status().state, RuntimeState::Quarantined);
        assert_eq!(core.status().allocated_bytes, host_bytes);
        assert_eq!(core.status().quarantined_bytes, host_bytes);
        assert!(core.shutdown().is_err());
        assert_eq!(core.backend.shutdown_calls, usize::from(!during_connect));
    }
}

#[test]
fn sync_read_rejection_before_dispatch_rolls_back_all_slots() {
    for (transport, buffer_pool) in [
        (super::ReadTransport::Roce, false),
        (super::ReadTransport::Roce, true),
        (super::ReadTransport::UbCtp, false),
        (super::ReadTransport::Hccs, true),
    ] {
        let mut opts = batch_options(2);
        opts.transport = transport;
        opts.buffer_pool = buffer_pool;
        let backend = FakeBackend {
            sync_batch_error: Some(NativeCallError::new(Some(503_900), "batch rejected")),
            ..FakeBackend::default()
        };
        let mut core = connected_batch_core(RuntimeCore::new(backend, opts).unwrap());
        let error = read_two_slots(&mut core).unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::NativeFailure);
        assert!(!error.read_may_be_in_flight);
        assert_eq!(core.status().state, RuntimeState::Running);
        assert_eq!(core.status().receive_slots_in_use, 0);
        assert_eq!(core.backend.released_receives, 0);
        let pinned = read_two_slots(&mut core).unwrap();
        assert_eq!(pinned.slot_ids(), [0, 1]);
        core.release_receives(&pinned.slot_ids()).unwrap();
        assert_eq!(core.backend.sync_batches.len(), 2);
        assert_eq!(core.backend.released_receives, 2);
        core.shutdown().unwrap();
    }
}

#[test]
fn batch_success_releases_slots_for_the_next_generation_of_reads() {
    let mut core =
        connected_batch_core(RuntimeCore::new(FakeBackend::default(), batch_options(2)).unwrap());
    for _ in 0..3 {
        let pinned = read_two_slots(&mut core).unwrap();
        core.release_receives(&pinned.slot_ids()).unwrap();
        assert_eq!(core.status().receive_slots_in_use, 0);
    }
    assert_eq!(core.backend.sync_batches.len(), 3);
    assert_eq!(core.backend.released_receives, 6);
    core.shutdown().unwrap();
}

#[test]
#[cfg(feature = "hixl")]
fn sync_batch_publishes_only_the_filled_buffer() {
    let runtime = runtime_with_fake_backend(FakeBackend::default(), options());
    let deadline = Instant::now() + Duration::from_secs(1);
    let output = runtime.prepare_read_batch_buffer(4).unwrap();
    assert!(output.is_empty());
    let outcome = runtime
        .read_batch_timed_into("peer", &[(0xfeed, 4)], output, deadline)
        .unwrap();
    assert_eq!(outcome.bytes, b"read");
    assert_eq!(runtime.status().receive_slots_in_use, 0);
    runtime.shutdown().unwrap();
}

#[test]
fn pinned_slot_is_a_shareable_byte_owner() {
    fn check<T: Send + Sync + AsRef<[u8]> + 'static>() {}
    check::<super::HixlPinnedSlot>();
}

#[test]
fn pinned_reads_require_sharing_and_a_bounded_batch() {
    for (relay, count) in [(false, 0), (false, super::MAX_BATCH_WINDOWS + 1), (true, 1)] {
        let mut opts = options();
        opts.receive_slots = super::MAX_BATCH_WINDOWS + 1;
        opts.buffer_pool = relay;
        opts.reader_shared_slots = !relay;
        let mut core =
            connected_batch_core(RuntimeCore::new(FakeBackend::default(), opts).unwrap());
        let result = core.read_batch(
            "peer",
            &batch_windows(count, 4),
            super::ReadTarget::Pinned,
            Instant::now() + Duration::from_secs(1),
            Duration::ZERO,
        );
        assert!(result.is_err());
        assert!(core.backend.sync_batches.is_empty());
        assert_eq!(core.status().receive_slots_in_use, 0);
    }
}

#[test]
fn buffer_pool_shared_receives_stay_reserved_until_released() {
    for transport in [super::ReadTransport::Roce, super::ReadTransport::Hccs] {
        let opts = RuntimeOptions {
            transport,
            reader_shared_slots: true,
            buffer_pool: true,
            ..batch_options(2)
        };
        let mut core =
            connected_batch_core(RuntimeCore::new(FakeBackend::default(), opts).unwrap());
        let pinned = core
            .read_batch(
                "peer",
                &batch_windows(2, 4),
                super::ReadTarget::Pinned,
                Instant::now() + Duration::from_secs(1),
                Duration::ZERO,
            )
            .unwrap();
        assert_eq!(core.backend.sync_batches.len(), 1);
        assert_eq!(pinned.timing.output_copy, None);
        assert_eq!(core.status().receive_slots_in_use, 2);
        assert_eq!(core.status().relay_hbm_budget_bytes, 64 * 1024 * 1024);
        core.release_receives(&pinned.slot_ids()).unwrap();
        assert_eq!(core.status().receive_slots_in_use, 0);
        core.shutdown().unwrap();
    }
}

#[test]
fn incomplete_or_invalid_completions_never_publish_a_slice() {
    for addresses in [&[][..], &[0][..], &[u64::MAX][..], &[1, 2][..]] {
        let mut core =
            connected_batch_core(RuntimeCore::new(FakeBackend::default(), options()).unwrap());
        let (slots, windows) = core
            .reserve_transfer_slots(&[(0xfeed, 4)], HixlPhase::SubmitRead)
            .unwrap();
        let error = core
            .pin_completed(
                &slots,
                &windows,
                addresses,
                Vec::new(),
                Duration::ZERO,
                None,
            )
            .unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::EnginePoisoned);
        assert_eq!(core.status().quarantined_bytes, WINDOW_BYTES);
        assert_eq!(core.backend.released_receives, 0);
    }
}

#[test]
#[cfg(feature = "hixl")]
fn shared_drops_merge_across_native_batches_but_not_shutdown() {
    let (log, releases) = mpsc::channel();
    let backend = FakeBackend {
        release_log: Some(log),
        ..FakeBackend::default()
    };
    let opts = RuntimeOptions {
        reader_shared_slots: true,
        receive_slots: super::MAX_BATCH_WINDOWS + 3,
        ..options()
    };
    let mut core = connected_batch_core(RuntimeCore::new(backend, opts).unwrap());
    let deadline = Instant::now() + Duration::from_secs(2);
    let (sender, receiver) = mpsc::sync_channel(5);
    let (reply, response) = mpsc::sync_channel(1);
    for (index, count) in [1, super::MAX_BATCH_WINDOWS, 1, 1].into_iter().enumerate() {
        let pinned = core
            .read_batch(
                "peer",
                &batch_windows(count, 4),
                super::ReadTarget::Pinned,
                deadline,
                Duration::ZERO,
            )
            .unwrap();
        sender
            .send(Command::RecycleReceives {
                slots: pinned.slot_ids(),
            })
            .unwrap();
        if index == 2 {
            sender
                .send(Command::Shutdown {
                    reply: reply.clone(),
                })
                .unwrap();
        }
    }
    drop(sender);
    let status = Arc::new(RwLock::new(core.status()));
    super::owner_loop(core, receiver, status.clone());
    assert_eq!(
        response.try_recv().unwrap().unwrap_err().kind,
        HixlErrorKind::ShutdownIncomplete
    );
    let limit = super::MAX_BATCH_WINDOWS as u64;
    assert_eq!(
        releases.into_iter().collect::<Vec<_>>(),
        vec![
            (0..limit).collect::<Vec<_>>(),
            vec![limit],
            vec![limit + 1],
            vec![limit + 2]
        ]
    );
    assert_eq!(status.read().unwrap().state, RuntimeState::Shutdown);
}

#[test]
#[cfg(feature = "hixl")]
fn shared_drop_waits_for_fifo_space_not_ack_and_fences_a_closed_owner() {
    let core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    let runtime = Arc::new(HixlRuntime {
        capabilities: Default::default(),
        info: core.info(),
        sender,
        status: Arc::new(RwLock::new(core.status())),
        owner: Mutex::new(None),
    });
    let (reply, _response) = mpsc::sync_channel(1);
    runtime.sender.send(Command::Shutdown { reply }).unwrap();
    let batch = super::ReceiveBatch {
        runtime: runtime.clone(),
        slots: vec![0],
    };
    let (done, queued) = mpsc::channel();
    let producer = std::thread::spawn(move || {
        drop(batch);
        done.send(()).unwrap();
    });
    assert!(matches!(receiver.recv(), Ok(Command::Shutdown { .. })));
    queued.recv_timeout(Duration::from_secs(2)).unwrap();
    producer.join().unwrap();
    assert!(matches!(
        receiver.try_recv(),
        Ok(Command::RecycleReceives { slots }) if slots == [0]
    ));
    drop(receiver);
    drop(super::ReceiveBatch {
        runtime: runtime.clone(),
        slots: vec![0],
    });
    let status = runtime.status();
    assert_eq!(status.state, RuntimeState::Quarantined);
    assert_eq!(status.quarantined_bytes, status.allocated_bytes);
}

#[test]
#[cfg(feature = "hixl")]
fn last_reference_returns_the_entire_batch_even_after_disconnect() {
    let mut opts = options();
    opts.reader_shared_slots = true;
    opts.transport = super::ReadTransport::UbCtp;
    opts.receive_slots = 2;
    let (sender, log) = mpsc::channel();
    let backend = FakeBackend {
        sync_sdk_transfer: Some(Duration::from_millis(1)),
        release_log: Some(sender),
        ..FakeBackend::default()
    };
    let runtime = Arc::new(runtime_with_fake_backend(backend, opts));
    let deadline = Instant::now() + Duration::from_secs(2);
    let (mut slots, timing) = runtime
        .read_pinned_batch("peer", &[(0xfeed, 4), (0xbeef, 3)], deadline)
        .unwrap();
    assert_eq!(slots.len(), 2);
    assert_eq!(slots[0].as_ref().as_ptr(), RECEIVED.as_ptr());
    assert_eq!(slots[0].as_ref(), b"read");
    let slot = slots.pop().unwrap();
    drop(slots);
    assert_eq!(timing.output_copy, None);
    assert_eq!(timing.sdk_transfer, Some(Duration::from_millis(1)));
    let last = slot.clone();
    drop(slot);
    assert!(log.try_recv().is_err());
    assert_eq!(runtime.status().receive_slots_in_use, 2);
    assert_eq!(
        read_one_slot(&runtime).unwrap_err().kind,
        HixlErrorKind::ResourceExhausted
    );
    assert_eq!(
        runtime.shutdown().unwrap_err().kind,
        HixlErrorKind::ShutdownIncomplete
    );
    runtime.disconnect("peer", deadline).unwrap();
    std::thread::spawn(move || assert_eq!(last.as_ref(), b"rea"))
        .join()
        .unwrap();
    runtime.connect("peer", deadline).unwrap();
    assert_eq!(log.try_recv().unwrap(), vec![0, 1]);
    assert!(log.try_recv().is_err());
    assert_eq!(runtime.status().receive_slots_in_use, 0);
    assert_eq!(read_one_slot(&runtime).unwrap().bytes, RECEIVED);
    runtime.shutdown().unwrap();
}

#[test]
#[cfg(not(feature = "hixl"))]
fn pinned_read_without_hixl_is_unsupported() {
    let core = RuntimeCore::new(FakeBackend::default(), options()).unwrap();
    let runtime = std::sync::Arc::new(super::HixlRuntime {
        capabilities: Default::default(),
        info: core.info(),
        status: std::sync::Arc::new(std::sync::RwLock::new(core.status())),
    });
    let error = runtime
        .read_pinned_batch("peer", &[(0xfeed, 4)], Instant::now())
        .unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::Unsupported);
}

#[test]
#[cfg(feature = "hixl")]
fn failed_disconnect_retains_borrowed_data_and_never_recycles_the_batch() {
    let mut opts = options();
    opts.reader_shared_slots = true;
    opts.transport = super::ReadTransport::UbCtp;
    let (sender, log) = mpsc::channel();
    let backend = FakeBackend {
        disconnect_error: Some(NativeCallError::new(None, "uncertain")),
        release_log: Some(sender),
        ..FakeBackend::default()
    };
    let runtime = Arc::new(runtime_with_fake_backend(backend, opts));
    let weak = Arc::downgrade(&runtime);
    let deadline = Instant::now() + Duration::from_secs(2);
    let (slots, _) = runtime
        .read_pinned_batch("peer", &[(0xfeed, 4)], deadline)
        .unwrap();
    assert!(runtime.disconnect("peer", deadline).is_err());
    assert_eq!(runtime.status().state, RuntimeState::Quarantined);
    drop(runtime);
    assert!(weak.upgrade().is_some());
    assert_eq!(slots[0].as_ref(), b"read");
    drop(slots);
    assert!(weak.upgrade().is_none());
    assert!(log.try_recv().is_err());
}

#[test]
#[cfg(feature = "hixl")]
fn pinned_failures_reclaim_only_known_idle_slots() {
    let backend = FakeBackend {
        sync_batch_error: Some(NativeCallError::new(None, "not submitted")),
        release_receive_error: Some(NativeCallError::new(None, "not released")),
        ..FakeBackend::default()
    };
    let runtime = Arc::new(runtime_with_fake_backend(
        backend,
        RuntimeOptions {
            reader_shared_slots: true,
            ..options()
        },
    ));
    let deadline = Instant::now() + Duration::from_secs(2);
    let windows = [(0xfeed, 4)];
    for until in [Instant::now(), deadline] {
        assert!(runtime.read_pinned_batch("peer", &windows, until).is_err());
        assert_eq!(runtime.status().receive_slots_in_use, 0);
    }
    let (slot, _) = runtime
        .read_pinned_batch("peer", &windows, deadline)
        .unwrap();
    drop(slot);
    assert!(runtime.shutdown().is_err());
    assert_eq!(runtime.status().state, RuntimeState::Quarantined);
    assert_eq!(runtime.status().quarantined_bytes, WINDOW_BYTES);
}

#[test]
#[cfg(feature = "hixl")]
fn abandoned_completion_is_released_on_the_owner() {
    let runtime = runtime_with_fake_backend(
        FakeBackend::default(),
        RuntimeOptions {
            reader_shared_slots: true,
            ..options()
        },
    );
    let (reply, receiver) = mpsc::sync_channel(1);
    drop(receiver);
    let queued_at = Instant::now();
    runtime
        .send(
            Command::ReadBatch {
                peer: "peer".into(),
                windows: vec![(0xfeed, 4)],
                target: super::ReadTarget::Pinned,
                queued_at,
                deadline: queued_at + Duration::from_secs(2),
                reply,
            },
            HixlPhase::SubmitRead,
        )
        .unwrap();
    runtime.shutdown().unwrap();
}

#[test]
fn a_batch_rejects_initialized_or_insufficient_output_before_native_entry() {
    let mut core =
        connected_batch_core(RuntimeCore::new(FakeBackend::default(), batch_options(2)).unwrap());
    let deadline = Instant::now() + Duration::from_secs(1);
    for output in [vec![0; 8], Vec::with_capacity(7)] {
        let error = core
            .read_batch(
                "peer",
                &batch_windows(2, 4),
                super::ReadTarget::Copy(output),
                deadline,
                Duration::ZERO,
            )
            .unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
    }
    assert!(core.backend.sync_batches.is_empty());
    assert_eq!(core.status().receive_slots_in_use, 0);
}

#[test]
fn a_completed_read_keeps_its_slots_pinned_until_they_are_released() {
    let mut core =
        connected_batch_core(RuntimeCore::new(FakeBackend::default(), batch_options(2)).unwrap());
    let pinned = read_two_slots(&mut core).unwrap();
    assert_eq!(pinned.slots.len(), 2);
    assert!(pinned.slots.iter().all(|slot| slot.address != 0));
    assert_eq!(pinned.slots[1].length, WINDOW_BYTES);
    assert_eq!(core.status().receive_slots_in_use, 2);

    assert_eq!(
        read_two_slots(&mut core).unwrap_err().kind,
        HixlErrorKind::ResourceExhausted
    );
    assert_eq!(
        core.shutdown().unwrap_err().kind,
        HixlErrorKind::ShutdownIncomplete
    );

    core.release_receives(&pinned.slot_ids()).unwrap();
    assert_eq!(core.status().receive_slots_in_use, 0);
    core.shutdown().unwrap();
}

#[test]
fn release_combined_read_batches_without_quarantining_the_lane() {
    let count = super::MAX_BATCH_WINDOWS + 1;
    let options = RuntimeOptions {
        receive_slots: count,
        ..options()
    };
    let mut core = connected_batch_core(RuntimeCore::new(FakeBackend::default(), options).unwrap());
    let mut slots = Vec::new();
    for size in [super::MAX_BATCH_WINDOWS, 1] {
        let pinned = core
            .read_batch(
                "peer",
                &batch_windows(size, 4),
                super::ReadTarget::Copy(Vec::with_capacity(size * 4)),
                Instant::now() + Duration::from_secs(1),
                Duration::ZERO,
            )
            .unwrap();
        slots.extend(pinned.slot_ids());
    }
    let mut invalid = slots.clone();
    invalid.push(slots[0]);
    assert_eq!(
        core.release_receives(&invalid).unwrap_err().kind,
        HixlErrorKind::InvalidArgument
    );
    assert_eq!(core.backend.released_receives, 0);
    core.release_receives(&slots).unwrap();
    assert_eq!(core.backend.released_receives, count);
    assert_eq!(core.status().receive_slots_in_use, 0);
    core.shutdown().unwrap();
}

#[test]
fn releasing_receive_slots_that_are_not_pinned_is_rejected() {
    let mut core =
        connected_batch_core(RuntimeCore::new(FakeBackend::default(), batch_options(2)).unwrap());
    assert_eq!(
        core.release_receives(&[0]).unwrap_err().kind,
        HixlErrorKind::InvalidArgument
    );
    assert_eq!(
        core.release_receives(&[9]).unwrap_err().kind,
        HixlErrorKind::InvalidArgument
    );
    assert_eq!(core.backend.released_receives, 0);
}

#[test]
fn a_read_completed_without_an_address_quarantines_its_slots() {
    let backend = FakeBackend {
        zero_receive_address: true,
        ..FakeBackend::default()
    };
    let mut core = connected_batch_core(RuntimeCore::new(backend, batch_options(2)).unwrap());
    let error = read_two_slots(&mut core).unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::EnginePoisoned);
    assert_eq!(core.status().quarantined_bytes, 2 * WINDOW_BYTES);
}

#[test]
fn a_failed_receive_release_quarantines_the_slots() {
    let backend = FakeBackend {
        release_receive_error: Some(NativeCallError {
            status: None,
            message: "release refused".into(),
            accepted: false,
        }),
        ..FakeBackend::default()
    };
    let mut core = connected_batch_core(RuntimeCore::new(backend, batch_options(2)).unwrap());
    let pinned = read_two_slots(&mut core).unwrap();
    assert_eq!(
        core.release_receives(&pinned.slot_ids()).unwrap_err().kind,
        HixlErrorKind::EnginePoisoned
    );
    assert_eq!(core.status().quarantined_bytes, 2 * WINDOW_BYTES);
}

#[test]
#[cfg(feature = "hixl")]
fn pinned_copy_splits_only_large_single_slots() {
    use super::pinned_copy_chunk;

    assert_eq!(pinned_copy_chunk(1, 2 * MIB - 1), None);
    assert_eq!(pinned_copy_chunk(1, 2 * MIB), Some(512 * 1024));
    assert_eq!(pinned_copy_chunk(1, WINDOW_BYTES), Some(512 * 1024));
    assert_eq!(pinned_copy_chunk(2, WINDOW_BYTES), None);
}

#[test]
#[cfg(feature = "hixl")]
fn copying_pinned_single_and_multiple_slots_matches_with_short_tails() {
    let bytes = (0..WINDOW_BYTES)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>();
    for length in [
        2 * MIB - 1,
        2 * MIB,
        2 * MIB + 1,
        WINDOW_BYTES - 17,
        WINDOW_BYTES,
    ] {
        let source = &bytes[..length];
        let mut output = Vec::with_capacity(length);
        let reserved = output.as_ptr();
        for width in [length, MIB] {
            let slots = source
                .chunks(width)
                .enumerate()
                .map(|(slot_id, part)| super::PinnedSlot {
                    slot_id,
                    address: part.as_ptr().expose_provenance(),
                    length: part.len(),
                })
                .collect::<Vec<_>>();
            output.fill(255);
            output.clear();
            super::copy_pinned(&slots, &mut output, length).unwrap();
            assert_eq!(output.as_ptr(), reserved);
            assert_eq!(output.as_slice(), source);
        }
    }
}

#[test]
#[cfg(feature = "hixl")]
fn copying_pinned_slots_fills_the_output_in_offset_order() {
    const SLOT: usize = 1024;
    let memory = (0..8_u8).map(|byte| vec![byte; SLOT]).collect::<Vec<_>>();
    let slots = memory
        .iter()
        .enumerate()
        .map(|(index, bytes)| super::PinnedSlot {
            slot_id: index,
            address: bytes.as_ptr().expose_provenance(),
            length: SLOT,
        })
        .collect::<Vec<_>>();
    let mut output = Vec::with_capacity(SLOT * 8);
    super::copy_pinned(&slots, &mut output, SLOT * 8).unwrap();
    assert_eq!(output.len(), SLOT * 8);
    for (index, chunk) in output.chunks(SLOT).enumerate() {
        assert!(chunk.iter().all(|byte| *byte == index as u8));
    }
}

#[test]
#[cfg(feature = "hixl")]
fn copying_pinned_slots_rejects_lengths_that_do_not_tile_the_output() {
    let bytes = [1_u8; 8];
    let slot = |length| super::PinnedSlot {
        slot_id: 0,
        address: bytes.as_ptr().expose_provenance(),
        length,
    };
    for length in [4, 9] {
        let mut output = Vec::with_capacity(8);
        assert_eq!(
            super::copy_pinned(&[slot(length)], &mut output, 8)
                .unwrap_err()
                .kind,
            HixlErrorKind::Internal
        );
        assert!(output.is_empty());
    }
}

#[test]
fn write_batch_validates_payload_and_reuses_staging_slots() {
    let mut core =
        connected_batch_core(RuntimeCore::new(FakeBackend::default(), options()).unwrap());
    let deadline = Instant::now() + Duration::from_secs(1);
    for (windows, bytes) in [
        (&[(0x1000, 4)][..], &b"abc"[..]),
        (&[(u64::MAX, 4)][..], &b"abcd"[..]),
    ] {
        let error = core
            .write_batch("peer", windows, bytes, deadline)
            .unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::InvalidArgument);
        assert!(!error.read_may_be_in_flight);
    }
    assert!(core.backend.writes.is_empty());
    let error = core
        .write_batch("peer", &[(0x1000, 4)], b"abcd", Instant::now())
        .unwrap_err();
    assert_eq!(error.kind, HixlErrorKind::DeadlineExceeded);
    assert!(!error.read_may_be_in_flight);
    for bytes in [b"abcd", b"efgh"] {
        core.write_batch("peer", &[(0x1000, 4)], bytes, deadline)
            .unwrap();
    }
    assert_eq!(core.backend.writes.len(), 2);
    let (windows, bytes) = &core.backend.writes[1];
    assert_eq!(
        &windows[..],
        &[NativeTransferWindow {
            slot_id: 0,
            remote_addr: 0x1000,
            len: 4
        }]
    );
    assert_eq!(bytes, b"efgh");
    assert_eq!(core.status().receive_slots_in_use, 0);
    core.shutdown().unwrap();
}

#[test]
fn write_batch_quarantines_only_when_native_outcome_is_uncertain() {
    for accepted in [false, true] {
        let mut options = options();
        options.receive_slots = 2;
        let backend = FakeBackend {
            write_error: Some(NativeCallError {
                status: Some(super::HIXL_TIMEOUT),
                message: "injected WRITE failure".to_owned(),
                accepted,
            }),
            ..FakeBackend::default()
        };
        let mut core = connected_batch_core(RuntimeCore::new(backend, options).unwrap());
        let deadline = Instant::now() + Duration::from_secs(1);
        let windows = [(0x1000, 4), (0x2000, 3)];
        let error = core
            .write_batch("peer", &windows, b"abcdefg", deadline)
            .unwrap_err();
        assert_eq!(error.kind, HixlErrorKind::DeadlineExceeded);
        assert_eq!(error.read_may_be_in_flight, accepted);
        if accepted {
            assert_eq!(core.status().state, RuntimeState::Quarantined);
            assert_eq!(core.status().quarantined_bytes, 2 * WINDOW_BYTES);
            assert!(core.shutdown().is_err());
            assert_eq!(core.backend.shutdown_calls, 0);
        } else {
            assert_eq!(core.status().state, RuntimeState::Running);
            core.write_batch("peer", &windows, b"abcdefg", deadline)
                .unwrap();
            core.shutdown().unwrap();
        }
    }
}

#[cfg(feature = "hixl")]
#[test]
fn write_batch_runs_through_the_owner_thread() {
    let runtime = runtime_with_fake_backend(FakeBackend::default(), options());
    runtime
        .write_batch(
            "peer",
            &[(0x1000, 4)],
            b"data".to_vec(),
            Instant::now() + Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(runtime.status().receive_slots_in_use, 0);
    runtime.shutdown().unwrap();
}
