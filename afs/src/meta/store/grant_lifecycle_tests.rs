use super::*;
use crate::meta::owner_roots::*;
use crate::meta::store::{
    RequestOutcome, Store,
    journal::{MemoryLog, MetaLog, frame_size},
};
use std::time::Duration;

async fn fixture() -> (Arc<Store>, Arc<MemoryLog>, StoreOwnerRootAuthority) {
    let log = Arc::new(MemoryLog::new(Default::default()).unwrap());
    let store = Arc::new(Store::open_log(log.clone()).await.unwrap());
    store
        .register_node_session(
            RequestKey::new("home", "register"),
            super::super::store::NodeSessionLease {
                node_id: "home".into(),
                session_id: "s".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    let authority = StoreOwnerRootAuthority::new(store.clone());
    (store, log, authority)
}
async fn reserve(authority: &StoreOwnerRootAuthority, intent: &str) -> RootReservationRecord {
    authority
        .reserve_root(ReserveRootInput {
            request_id: format!("reserve-{intent}"),
            root_id: "workspace".into(),
            preferred_home_node_id: "home".into(),
            session_id: "s".into(),
            rights: vec![RootRight::Read],
            expected_root_epoch: 0,
            create_intent_id: intent.into(),
            pin_home: false,
        })
        .await
        .unwrap()
        .reservation
}
async fn activate(
    authority: &StoreOwnerRootAuthority,
    r: &RootReservationRecord,
) -> RootAccessGrant {
    authority
        .activate_root(ActivateRootInput {
            quota_limit_bytes: None,
            capacity_available_bytes: 0,
            adopted: false,
            request_id: format!("activate-{}", r.create_intent_id),
            local_prepare_id: "prepared".into(),
            reservation: WireRootReservation {
                root_id: r.root_id.clone(),
                root_epoch: r.root_epoch,
                home_node_id: r.home_node_id.clone(),
                session_id: r.home_session_id.clone(),
                create_intent_id: r.create_intent_id.clone(),
                prepare_token: r.prepare_token.clone(),
                requester_node_id: r.requester_node_id.clone(),
                requester_session_id: r.requester_session_id.clone(),
            },
        })
        .await
        .unwrap()
}
fn access(grant: &RootAccessGrant) -> ValidateRootAccessInput {
    ValidateRootAccessInput {
        root_id: grant.root_id.clone(),
        root_epoch: grant.root_epoch,
        home_session_id: grant.home_session_id.clone(),
        holder_node_id: grant.holder_node_id.clone(),
        holder_session_id: grant.holder_session_id.clone(),
        access_generation: grant.access_generation,
        fencing_token: grant.fencing_token.clone(),
    }
}
fn deactivate(epoch: u64) -> DeactivateRootInput {
    DeactivateRootInput {
        request_id: "deactivate".into(),
        root_id: "workspace".into(),
        root_epoch: epoch,
        home_node_id: "home".into(),
        home_session_id: "s".into(),
        reason: "finished".into(),
        authenticated_home_node_id: Some("home".into()),
        retain_tombstone: false,
    }
}

#[tokio::test]
async fn force_deactivation_requires_an_unavailable_home_and_current_requester() {
    let (store, _, authority) = fixture().await;
    store
        .register_node_session(
            RequestKey::new("entry", "register"),
            NodeSessionLease {
                node_id: "entry".into(),
                session_id: "entry-session".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    let reservation = reserve(&authority, "force").await;
    activate(&authority, &reservation).await;
    let force = || ForceDeactivateRootInput {
        root: DeactivateRootInput {
            authenticated_home_node_id: Some("entry".into()),
            ..deactivate(reservation.root_epoch)
        },
        requester_node_id: "entry".into(),
        requester_session_id: "entry-session".into(),
    };
    assert!(authority.force_deactivate_root(force()).await.is_err());
    assert!(
        authority
            .lookup_root(LookupRootInput {
                root_id: "workspace".into()
            })
            .await
            .unwrap()
            .root
            .is_some()
    );
    store
        .register_node_session(
            RequestKey::new("home", "expire"),
            NodeSessionLease {
                node_id: "home".into(),
                session_id: "s".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_millis(1),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    let mut stale = force();
    stale.requester_session_id = "stale".into();
    assert!(authority.force_deactivate_root(stale).await.is_err());
    let mut stale = force();
    stale.root.root_epoch += 1;
    assert!(authority.force_deactivate_root(stale).await.is_err());
    authority.force_deactivate_root(force()).await.unwrap();
    assert!(
        authority
            .lookup_root(LookupRootInput {
                root_id: "workspace".into()
            })
            .await
            .unwrap()
            .root
            .is_none()
    );
    // The dead Home session can never ACK, so force leaves no revocation behind.
    let view = store.committed().await.unwrap();
    assert!(
        !view
            .entities
            .values()
            .any(|entry| matches!(&entry.entity, MetaEntity::RootCommand(command) if command.root_id == "workspace"))
    );
}

#[tokio::test]
async fn requester_abort_and_home_activation_cannot_both_win() {
    let (store, _, _) = fixture().await;
    store
        .register_node_session(
            RequestKey::new("entry", "register"),
            NodeSessionLease {
                node_id: "entry".into(),
                session_id: "entry-session".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    let authority = StoreOwnerRootAuthority::with_load_balancing(store, true);
    let mut selected = None;
    for i in 0..64 {
        let reservation = authority
            .reserve_root(ReserveRootInput {
                request_id: format!("entry-{i}"),
                root_id: format!("root-{i}"),
                preferred_home_node_id: "entry".into(),
                session_id: "entry-session".into(),
                rights: vec![RootRight::Write],
                expected_root_epoch: 0,
                create_intent_id: format!("intent-{i}"),
                pin_home: false,
            })
            .await
            .unwrap()
            .reservation;
        if reservation.home_node_id == "home" {
            selected = Some(reservation);
            break;
        }
    }
    let reservation = selected.expect("fixture must select a remote Home");
    let abort = |session: &str, node: &str| AbortRootInput {
        request_id: format!("abort-{node}-{session}"),
        root_id: reservation.root_id.clone(),
        root_epoch: reservation.root_epoch,
        session_id: session.into(),
        create_intent_id: reservation.create_intent_id.clone(),
        prepare_token: reservation.prepare_token.clone(),
        authenticated_home_node_id: Some(node.into()),
    };
    assert!(
        authority
            .abort_root(abort("entry-session", "other"))
            .await
            .is_err()
    );
    assert!(
        authority
            .abort_root(abort("old-session", "entry"))
            .await
            .is_err()
    );
    authority
        .abort_root(abort("entry-session", "entry"))
        .await
        .unwrap();
    assert!(
        authority
            .activate_root(ActivateRootInput {
                quota_limit_bytes: None,
                capacity_available_bytes: 0,
                adopted: false,
                request_id: "late-activate".into(),
                local_prepare_id: "prepared".into(),
                reservation: WireRootReservation {
                    root_id: reservation.root_id.clone(),
                    root_epoch: reservation.root_epoch,
                    home_node_id: reservation.home_node_id,
                    session_id: reservation.home_session_id,
                    create_intent_id: reservation.create_intent_id,
                    prepare_token: reservation.prepare_token,
                    requester_node_id: reservation.requester_node_id,
                    requester_session_id: reservation.requester_session_id,
                },
            })
            .await
            .is_err()
    );
    assert!(
        authority
            .lookup_root(LookupRootInput {
                root_id: reservation.root_id
            })
            .await
            .unwrap()
            .root
            .is_none()
    );
}
#[tokio::test]
async fn root_epoch_is_not_reused_after_abort_and_reopen() {
    let (_store, log, authority) = fixture().await;
    let first = reserve(&authority, "first").await;
    authority
        .abort_root(AbortRootInput {
            request_id: "abort".into(),
            root_id: first.root_id.clone(),
            root_epoch: first.root_epoch,
            session_id: first.home_session_id.clone(),
            create_intent_id: first.create_intent_id.clone(),
            prepare_token: first.prepare_token.clone(),
            authenticated_home_node_id: Some("home".into()),
        })
        .await
        .unwrap();
    let reopened = Arc::new(Store::open_log(log).await.unwrap());
    let authority = StoreOwnerRootAuthority::new(reopened);
    let second = reserve(&authority, "second").await;
    assert!(
        second.root_epoch > first.root_epoch,
        "aborted/replayed reservations must never reuse epoch"
    );
    assert_eq!(
        reserve(&authority, "second").await,
        second,
        "same intent must retain allocated epoch"
    );
}
#[tokio::test]
async fn deactivation_record_does_not_scale_with_historical_grants() {
    let (store, log, authority) = fixture().await;
    let reservation = reserve(&authority, "first").await;
    let home = activate(&authority, &reservation).await;
    let key = RequestKey::new("fixture", "seed-grants");
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::AcquireRoot);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    for i in 0..140 {
        let mut grant = home.clone();
        grant.holder_node_id = "peer".into();
        grant.holder_session_id = format!("old-{i}");
        txn.mutations
            .push(TxnMutation::Put(MetaEntity::RootGrant(grant)));
    }
    txn.mutations
        .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key,
            operation: txn.operation,
            result: OperationResult::Empty,
        }));
    assert!(matches!(
        store.compare_and_commit(txn).await.unwrap(),
        TxnOutcome::Committed { .. }
    ));
    let tip = log.recover().await.unwrap().tip;
    authority
        .deactivate_root(deactivate(home.root_epoch))
        .await
        .unwrap();
    let recovery = log.recover().await.unwrap();
    assert_eq!(recovery.tip.sequence, tip.sequence + 1);
    let bytes = frame_size(tip.at(recovery.term), recovery.records.last().unwrap()).unwrap();
    assert!(
        bytes <= 1536,
        "deactivate must remain a small record, got {bytes} bytes"
    );
    assert_eq!(
        store
            .read(MetaRead::RootGrants {
                root_id: "workspace".into()
            })
            .await
            .unwrap()
            .entities
            .len(),
        141,
        "logical invalidation must not require eager deletion"
    );
    assert!(
        authority
            .validate_root_access(ValidateRootAccessInput {
                root_id: home.root_id.clone(),
                root_epoch: home.root_epoch,
                home_session_id: home.home_session_id.clone(),
                holder_node_id: home.holder_node_id.clone(),
                holder_session_id: home.holder_session_id.clone(),
                access_generation: home.access_generation,
                fencing_token: home.fencing_token.clone(),
            })
            .await
            .is_err()
    );
    let next = reserve(&authority, "second").await;
    assert!(
        next.root_epoch > home.root_epoch,
        "same-name recreation must fence the old incarnation"
    );
    let new_home = activate(&authority, &next).await;
    assert_ne!(new_home.root_epoch, home.root_epoch);
}
#[tokio::test]
async fn grant_lifecycle_recovery_selects_current_home_and_gc_preserves_it() {
    let (store, _, authority) = fixture().await;
    let reservation = reserve(&authority, "first").await;
    let old = activate(&authority, &reservation).await;
    store
        .register_node_session(
            RequestKey::new("home", "register-new"),
            NodeSessionLease {
                node_id: "home".into(),
                session_id: "zz-new".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: vec![],
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    let home = authority
        .recover_root(RecoverRootInput {
            request_id: "recover".into(),
            root_id: old.root_id.clone(),
            expected_root_epoch: old.root_epoch,
            home_node_id: "home".into(),
            home_session_id: "zz-new".into(),
            local_prepare_id: "prepared".into(),
        })
        .await
        .unwrap();
    assert_eq!(home.access_generation, old.access_generation + 1);
    let current = store.committed().await.unwrap();
    let (cleaned, _) = current
        .prepare_root_grant_cleanup(&mut None, now_unix_ms(), 1024 * 1024, 32)
        .unwrap()
        .unwrap();
    assert!(
        cleaned
            .read(MetaRead::RootGrantByHolder {
                root_id: home.root_id.clone(),
                holder_node_id: "home".into(),
                holder_session_id: "s".into()
            })
            .unwrap()
            .entity
            .is_none()
    );
    assert_eq!(
        cleaned
            .read(MetaRead::RootGrantByHolder {
                root_id: home.root_id.clone(),
                holder_node_id: "home".into(),
                holder_session_id: "zz-new".into()
            })
            .unwrap()
            .entity,
        Some(MetaEntity::RootGrant(home.clone()))
    );
    authority
        .validate_root_access(access(&home))
        .await
        .expect("recovered Home grant must be valid before deactivation");
    let mut input = deactivate(home.root_epoch);
    input.home_session_id = "zz-new".into();
    authority.deactivate_root(input).await.unwrap();
    assert!(
        authority.validate_root_access(access(&home)).await.is_err(),
        "recovered Home grant must be fenced by Root removal"
    );
}

#[tokio::test]
async fn home_deactivation_leaves_no_root_command_and_root_removal_fences_old_grant() {
    let (store, _, authority) = fixture().await;
    for cycle in 0..3 {
        let reservation = reserve(&authority, &format!("cycle-{cycle}")).await;
        let home = activate(&authority, &reservation).await;
        authority
            .validate_root_access(access(&home))
            .await
            .unwrap_or_else(|error| panic!("cycle {cycle}: grant must be valid before: {error}"));
        let mut input = deactivate(home.root_epoch);
        input.request_id = format!("deactivate-{cycle}");
        authority.deactivate_root(input).await.unwrap();
        assert!(
            authority.validate_root_access(access(&home)).await.is_err(),
            "cycle {cycle}: Root removal alone must fence the old Home grant"
        );
    }
    let view = store.committed().await.unwrap();
    let commands = view
        .entities
        .values()
        .filter(|entry| matches!(entry.entity, MetaEntity::RootCommand(_)))
        .count();
    assert_eq!(
        commands, 0,
        "Home-initiated deactivation must not persist a revocation command"
    );
}
#[tokio::test]
async fn grant_lifecycle_concurrent_reservations_get_distinct_epochs() {
    let (store, _, _) = fixture().await;
    let mut jobs = tokio::task::JoinSet::new();
    for i in 0..16 {
        let store = store.clone();
        jobs.spawn(async move {
            StoreOwnerRootAuthority::new(store)
                .reserve_root(ReserveRootInput {
                    request_id: format!("r-{i}"),
                    root_id: format!("root-{i}"),
                    preferred_home_node_id: "home".into(),
                    session_id: "s".into(),
                    rights: vec![RootRight::Read],
                    expected_root_epoch: 0,
                    create_intent_id: format!("i-{i}"),
                    pin_home: false,
                })
                .await
                .unwrap()
                .reservation
                .root_epoch
        });
    }
    let mut epochs = std::collections::BTreeSet::new();
    while let Some(v) = jobs.join_next().await {
        assert!(epochs.insert(v.unwrap()));
    }
    assert_eq!(epochs.len(), 16);
}
#[tokio::test]
async fn grant_lifecycle_expected_epoch_cannot_exhaust_authority() {
    let (store, log, authority) = fixture().await;
    let tip = log.recover().await.unwrap().tip;
    let before = store.committed().await.unwrap();
    let rejected = authority
        .reserve_root(ReserveRootInput {
            request_id: "max".into(),
            root_id: "other".into(),
            preferred_home_node_id: "home".into(),
            session_id: "s".into(),
            rights: vec![],
            expected_root_epoch: u64::MAX,
            create_intent_id: "max".into(),
            pin_home: false,
        })
        .await;
    assert!(
        rejected.is_err(),
        "caller must not raise the allocation watermark"
    );
    assert_eq!(log.recover().await.unwrap().tip, tip);
    assert!(Arc::ptr_eq(&before, &store.committed().await.unwrap()));
    let allocated = reserve(&authority, "after-invalid").await;
    assert_eq!(allocated.root_epoch, 1);
    assert_eq!(reserve(&authority, "after-invalid").await, allocated);
}
#[tokio::test]
async fn grant_lifecycle_background_cleanup_local_wal_and_checkpoint_recovery() {
    use crate::meta::store::{local_log::LocalLog, log::StateImage};
    let directory = tempfile::tempdir().unwrap();
    let log = Arc::new(LocalLog::open(directory.path(), Default::default()).unwrap());
    let identity = log.identity();
    let store = Arc::new(Store::open_log(log.clone()).await.unwrap());
    store
        .register_node_session(
            RequestKey::new("home", "register"),
            NodeSessionLease {
                node_id: "home".into(),
                session_id: "s".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: vec![],
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    let authority = StoreOwnerRootAuthority::new(store.clone());
    let first = reserve(&authority, "first").await;
    let old = activate(&authority, &first).await;
    authority
        .deactivate_root(deactivate(old.root_epoch))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if store
                .read(MetaRead::RootGrants {
                    root_id: "workspace".into(),
                })
                .await
                .unwrap()
                .entities
                .is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("bounded maintenance must eventually collect inactive Root grants");
    let tip = log.recover().await.unwrap().tip;
    assert!(log.recover().await.unwrap().records.iter().any(|record| {
        serde_json::to_value(record).unwrap()["Decision"]["decision"]["operation"]
            == "CleanupRootGrants"
    }));
    let current = store.committed().await.unwrap();
    let image = StateImage::encode(&current, 1024 * 1024).unwrap();
    log.install_checkpoint(tip, image).await.unwrap();
    drop(authority);
    drop(store);
    tokio::time::timeout(Duration::from_secs(2), async {
        while Arc::strong_count(&log) > 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(log);
    let log = Arc::new(LocalLog::open(directory.path(), Default::default()).unwrap());
    assert_eq!(log.identity(), identity);
    let store = Arc::new(Store::open_log(log.clone()).await.unwrap());
    let authority = StoreOwnerRootAuthority::new(store.clone());
    assert!(
        store
            .read(MetaRead::RootGrants {
                root_id: "workspace".into()
            })
            .await
            .unwrap()
            .entities
            .is_empty()
    );
    let second = reserve(&authority, "second").await;
    assert!(second.root_epoch > first.root_epoch);
    activate(&authority, &second).await;
    assert!(
        authority
            .validate_root_access(ValidateRootAccessInput {
                root_id: old.root_id,
                root_epoch: old.root_epoch,
                home_session_id: old.home_session_id,
                holder_node_id: old.holder_node_id,
                holder_session_id: old.holder_session_id,
                access_generation: old.access_generation,
                fencing_token: old.fencing_token
            })
            .await
            .is_err()
    );
}

#[tokio::test]
async fn restarted_home_aborts_old_reservation_without_reviving_its_session() {
    let (store, _, authority) = fixture().await;
    let first = reserve(&authority, "before-restart").await;
    store
        .register_node_session(
            RequestKey::new("home", "restart"),
            NodeSessionLease {
                node_id: "home".into(),
                session_id: "s2".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    let abort = |session: &str| AbortRootInput {
        request_id: format!("restart-abort-{session}"),
        root_id: first.root_id.clone(),
        root_epoch: first.root_epoch,
        session_id: session.into(),
        create_intent_id: first.create_intent_id.clone(),
        prepare_token: first.prepare_token.clone(),
        authenticated_home_node_id: Some("home".into()),
    };
    assert!(authority.abort_root(abort("s2")).await.is_err());
    authority.abort_root(abort("s")).await.unwrap();
    assert!(
        authority
            .activate_root(ActivateRootInput {
                quota_limit_bytes: None,
                capacity_available_bytes: 0,
                adopted: false,
                request_id: "late-activate-after-abort".into(),
                local_prepare_id: "prepared".into(),
                reservation: WireRootReservation {
                    root_id: first.root_id,
                    root_epoch: first.root_epoch,
                    home_node_id: first.home_node_id,
                    session_id: first.home_session_id,
                    create_intent_id: first.create_intent_id,
                    prepare_token: first.prepare_token,
                    requester_node_id: first.requester_node_id,
                    requester_session_id: first.requester_session_id,
                },
            })
            .await
            .is_err()
    );
}

async fn tombstones(authority: &StoreOwnerRootAuthority) -> Vec<RootTombstoneRecord> {
    authority
        .list_owner_roots(ListOwnerRootsInput {
            home_node_id: "home".into(),
        })
        .await
        .unwrap()
        .tombstones
}

fn clear(session: &str, authenticated: &str, epoch: u64) -> RootTombstonesInput {
    RootTombstonesInput {
        request_id: format!("clear-{session}-{authenticated}-{epoch}"),
        home_node_id: "home".into(),
        home_session_id: session.into(),
        tombstones: vec![RootTombstoneRef {
            root_id: "workspace".into(),
            root_epoch: epoch,
        }],
        authenticated_home_node_id: Some(authenticated.into()),
    }
}

/// #142: a forced deactivation leaves the Home a durable reclaim record.
#[tokio::test]
async fn force_deactivation_records_a_tombstone_for_the_home() {
    let (store, _, authority) = fixture().await;
    store
        .register_node_session(
            RequestKey::new("entry", "register"),
            NodeSessionLease {
                node_id: "entry".into(),
                session_id: "entry-session".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    let reservation = reserve(&authority, "force").await;
    activate(&authority, &reservation).await;
    store
        .register_node_session(
            RequestKey::new("home", "expire"),
            NodeSessionLease {
                node_id: "home".into(),
                session_id: "s".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_millis(1),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    let force = || ForceDeactivateRootInput {
        root: DeactivateRootInput {
            authenticated_home_node_id: Some("entry".into()),
            ..deactivate(reservation.root_epoch)
        },
        requester_node_id: "entry".into(),
        requester_session_id: "entry-session".into(),
    };
    authority.force_deactivate_root(force()).await.unwrap();
    authority.force_deactivate_root(force()).await.unwrap();
    let recorded = tombstones(&authority).await;
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    assert_eq!(recorded[0].root_id, "workspace");
    assert_eq!(recorded[0].root_epoch, reservation.root_epoch);
    assert_eq!(recorded[0].home_node_id, "home");
    assert_eq!(recorded[0].requester_node_id, "entry");
    assert!(recorded[0].deleted_at_unix_ms > 0);
    assert!(!recorded[0].isolated, "the Home never saw this deletion");

    // The restarted Home may clear only after it isolated the data.
    store
        .register_node_session(
            RequestKey::new("home", "restart"),
            NodeSessionLease {
                node_id: "home".into(),
                session_id: "s2".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    let epoch = reservation.root_epoch;
    let error = authority
        .clear_root_tombstones(clear("s2", "home", epoch))
        .await
        .unwrap_err();
    assert_eq!(error.code(), afs_error::META_OWNER_ROOT_BUSY);
    assert_eq!(tombstones(&authority).await.len(), 1);
    assert!(
        authority
            .mark_root_tombstones_isolated(clear("s", "home", epoch))
            .await
            .is_err(),
        "a stale Home session cannot mark"
    );
    for request in ["mark", "mark-again"] {
        authority
            .mark_root_tombstones_isolated(RootTombstonesInput {
                request_id: request.into(),
                ..clear("s2", "home", epoch)
            })
            .await
            .unwrap();
    }
    assert!(tombstones(&authority).await[0].isolated);
    authority
        .clear_root_tombstones(clear("s2", "home", epoch))
        .await
        .unwrap();
    assert!(tombstones(&authority).await.is_empty());
}

/// A Home deactivation records a tombstone only when its data is still in trash.
#[tokio::test]
async fn home_deactivation_records_a_tombstone_only_on_request() {
    let (_, _, authority) = fixture().await;
    let first = reserve(&authority, "plain").await;
    activate(&authority, &first).await;
    authority
        .deactivate_root(DeactivateRootInput {
            request_id: "plain".into(),
            ..deactivate(first.root_epoch)
        })
        .await
        .unwrap();
    assert!(tombstones(&authority).await.is_empty());

    let second = reserve(&authority, "trash").await;
    activate(&authority, &second).await;
    authority
        .deactivate_root(DeactivateRootInput {
            request_id: "trash".into(),
            retain_tombstone: true,
            ..deactivate(second.root_epoch)
        })
        .await
        .unwrap();
    let recorded = tombstones(&authority).await;
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    assert_eq!(recorded[0].root_epoch, second.root_epoch);
    assert_eq!(recorded[0].requester_node_id, "home");
    assert!(recorded[0].isolated, "the Home deactivates after isolating");
}

/// Only the current Home session clears its tombstones; clearing is idempotent.
#[tokio::test]
async fn tombstone_clear_requires_the_current_home_session() {
    let (_, _, authority) = fixture().await;
    let reservation = reserve(&authority, "clear").await;
    activate(&authority, &reservation).await;
    authority
        .deactivate_root(DeactivateRootInput {
            retain_tombstone: true,
            ..deactivate(reservation.root_epoch)
        })
        .await
        .unwrap();
    let epoch = reservation.root_epoch;
    assert!(
        authority
            .clear_root_tombstones(clear("stale", "home", epoch))
            .await
            .is_err()
    );
    assert!(
        authority
            .clear_root_tombstones(clear("s", "entry", epoch))
            .await
            .is_err()
    );
    // Another generation's tombstone is not touched.
    authority
        .clear_root_tombstones(clear("s", "home", epoch + 1))
        .await
        .unwrap();
    assert_eq!(tombstones(&authority).await.len(), 1);
    authority
        .clear_root_tombstones(clear("s", "home", epoch))
        .await
        .unwrap();
    assert!(tombstones(&authority).await.is_empty());
    authority
        .clear_root_tombstones(RootTombstonesInput {
            request_id: "again".into(),
            ..clear("s", "home", epoch)
        })
        .await
        .unwrap();
}

/// 5.5 动态调额的 Meta 持久化：Home 先内核生效后落账；重放同一请求幂等。
#[tokio::test]
async fn update_root_quota_persists_the_new_limit_and_replays_idempotently() {
    let (store, _, authority) = fixture().await;
    let reservation = reserve(&authority, "quota").await;
    let home = activate(&authority, &reservation).await;
    let input = UpdateRootQuotaInput {
        request_id: "quota-update-1".into(),
        root_id: home.root_id.clone(),
        root_epoch: home.root_epoch,
        home_node_id: home.home_node_id.clone(),
        home_session_id: home.home_session_id.clone(),
        quota_limit_bytes: 64 * 1024 * 1024,
        capacity_available_bytes: u64::MAX,
    };
    authority.update_root_quota(input.clone()).await.unwrap();
    // 同一 request_id 重放：RequestAbsent 命中已记录结果，幂等成功。
    authority.update_root_quota(input).await.unwrap();
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: home.root_id.clone(),
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing after quota update");
    };
    assert_eq!(root.quota_limit_bytes, Some(64 * 1024 * 1024));
}

/// M1 重放校验：同一 request_id 携带不同 limit 重放时必须拒绝——重放
/// 命中已记录结果，条件不再拦截，只能靠 outcome 比对发现参数不符。
#[tokio::test]
async fn update_root_quota_replay_rejects_a_mismatched_limit() {
    let (store, _, authority) = fixture().await;
    let reservation = reserve(&authority, "quota-replay").await;
    let home = activate(&authority, &reservation).await;
    let input = UpdateRootQuotaInput {
        request_id: "quota-replay-1".into(),
        root_id: home.root_id.clone(),
        root_epoch: home.root_epoch,
        home_node_id: home.home_node_id.clone(),
        home_session_id: home.home_session_id.clone(),
        quota_limit_bytes: 64 * 1024 * 1024,
        capacity_available_bytes: u64::MAX,
    };
    authority.update_root_quota(input.clone()).await.unwrap();
    let mut replay = input;
    replay.quota_limit_bytes = 32 * 1024 * 1024;
    assert!(authority.update_root_quota(replay).await.is_err());
    // 账面保持首次提交的 64 MiB，重放不得静默改写。
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: home.root_id.clone(),
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing after replay rejection");
    };
    assert_eq!(root.quota_limit_bytes, Some(64 * 1024 * 1024));
}

/// M2：recover 是 read-modify-write，不得用陈旧快照覆盖并发提交的
/// quota_limit_bytes——会话恢复后已提交的额度必须仍然在账。
#[tokio::test]
async fn recover_root_preserves_a_committed_quota_limit() {
    let (store, _, authority) = fixture().await;
    let reservation = reserve(&authority, "quota-recover").await;
    let old = activate(&authority, &reservation).await;
    authority
        .update_root_quota(UpdateRootQuotaInput {
            request_id: "quota-before-recover".into(),
            root_id: old.root_id.clone(),
            root_epoch: old.root_epoch,
            home_node_id: old.home_node_id.clone(),
            home_session_id: old.home_session_id.clone(),
            quota_limit_bytes: 128 * 1024 * 1024,
            capacity_available_bytes: u64::MAX,
        })
        .await
        .unwrap();
    store
        .register_node_session(
            RequestKey::new("home", "register-recover"),
            NodeSessionLease {
                node_id: "home".into(),
                session_id: "s-recovered".into(),
                grpc_addr: "g".into(),
                data_addr: "d".into(),
                rest_addr: "r".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: vec![],
                lease_ttl: Duration::from_secs(300),
            },
        )
        .await
        .unwrap();
    authority
        .recover_root(RecoverRootInput {
            request_id: "recover-quota".into(),
            root_id: old.root_id.clone(),
            expected_root_epoch: old.root_epoch,
            home_node_id: "home".into(),
            home_session_id: "s-recovered".into(),
            local_prepare_id: "prepared".into(),
        })
        .await
        .unwrap();
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: old.root_id,
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing after recovery");
    };
    assert_eq!(root.quota_limit_bytes, Some(128 * 1024 * 1024));
}

/// 5.5：epoch/会话/存在性不匹配与 0 限额均被拒绝，RootRecord 保持原值。
#[tokio::test]
async fn update_root_quota_rejects_stale_or_invalid_callers() {
    let (store, _, authority) = fixture().await;
    let reservation = reserve(&authority, "quota-guard").await;
    let home = activate(&authority, &reservation).await;
    let mut input = UpdateRootQuotaInput {
        request_id: "quota-update-guard".into(),
        root_id: home.root_id.clone(),
        root_epoch: home.root_epoch,
        home_node_id: home.home_node_id.clone(),
        home_session_id: home.home_session_id.clone(),
        quota_limit_bytes: 32 * 1024 * 1024,
        capacity_available_bytes: u64::MAX,
    };
    input.quota_limit_bytes = 0;
    assert!(authority.update_root_quota(input.clone()).await.is_err());
    input.quota_limit_bytes = 32 * 1024 * 1024;
    input.root_epoch += 1;
    assert!(authority.update_root_quota(input.clone()).await.is_err());
    input.root_epoch = home.root_epoch;
    input.home_session_id = "other".into();
    assert!(authority.update_root_quota(input.clone()).await.is_err());
    input.home_session_id = home.home_session_id.clone();
    input.root_id = "missing".into();
    assert!(authority.update_root_quota(input).await.is_err());
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: home.root_id,
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing");
    };
    assert_eq!(root.quota_limit_bytes, None);
}

// ---------------------------------------------------------------------------
// 容量准入（不超卖）：配额启用时，同一 Home 全部活跃根的限额之和加
// 新限额不得超过 Home 复述的静态容量线（节点会话启动时 statvfs 取一次，
// 预分配语义）；未启用配额跳过整条检查；配额启用而容量未上报（0）按
// 容量不足拒绝（fail-closed）。
// ---------------------------------------------------------------------------

const GIB: u64 = 1024 * 1024 * 1024;

async fn reserve_root_id(
    authority: &StoreOwnerRootAuthority,
    root_id: &str,
    intent: &str,
) -> RootReservationRecord {
    authority
        .reserve_root(ReserveRootInput {
            request_id: format!("reserve-{intent}"),
            root_id: root_id.into(),
            preferred_home_node_id: "home".into(),
            session_id: "s".into(),
            rights: vec![RootRight::Read],
            expected_root_epoch: 0,
            create_intent_id: intent.into(),
            pin_home: false,
        })
        .await
        .unwrap()
        .reservation
}

async fn activate_with_quota(
    authority: &StoreOwnerRootAuthority,
    reservation: &RootReservationRecord,
    quota_limit_bytes: Option<u64>,
    capacity_available_bytes: u64,
) -> afs_error::Result<RootAccessGrant> {
    activate_with_quota_kind(
        authority,
        reservation,
        quota_limit_bytes,
        capacity_available_bytes,
        false,
    )
    .await
}

/// 存量纳管激活：豁免容量线（Meta 仍持久化限额，只记 overcommit 日志）。
async fn activate_adopted_with_quota(
    authority: &StoreOwnerRootAuthority,
    reservation: &RootReservationRecord,
    quota_limit_bytes: Option<u64>,
    capacity_available_bytes: u64,
) -> afs_error::Result<RootAccessGrant> {
    activate_with_quota_kind(
        authority,
        reservation,
        quota_limit_bytes,
        capacity_available_bytes,
        true,
    )
    .await
}

async fn activate_with_quota_kind(
    authority: &StoreOwnerRootAuthority,
    reservation: &RootReservationRecord,
    quota_limit_bytes: Option<u64>,
    capacity_available_bytes: u64,
    adopted: bool,
) -> afs_error::Result<RootAccessGrant> {
    authority
        .activate_root(ActivateRootInput {
            request_id: format!("activate-{}", reservation.create_intent_id),
            local_prepare_id: "prepared".into(),
            quota_limit_bytes,
            capacity_available_bytes,
            adopted,
            reservation: WireRootReservation {
                root_id: reservation.root_id.clone(),
                root_epoch: reservation.root_epoch,
                home_node_id: reservation.home_node_id.clone(),
                session_id: reservation.home_session_id.clone(),
                create_intent_id: reservation.create_intent_id.clone(),
                prepare_token: reservation.prepare_token.clone(),
                requester_node_id: reservation.requester_node_id.clone(),
                requester_session_id: reservation.requester_session_id.clone(),
            },
        })
        .await
}

fn deactivate_root_id(root_id: &str, epoch: u64) -> DeactivateRootInput {
    DeactivateRootInput {
        request_id: format!("deactivate-{root_id}"),
        root_id: root_id.into(),
        root_epoch: epoch,
        home_node_id: "home".into(),
        home_session_id: "s".into(),
        reason: "finished".into(),
        authenticated_home_node_id: Some("home".into()),
        retain_tombstone: false,
    }
}

/// 100 GiB 卷上 10 × 10 GiB 恰好占满；第 11 个 10 GiB 根被确定性拒绝，
/// 且更小的第 11 根也不得在零剩余下放行——Σ 限额口径不随请求大小软化。
#[tokio::test]
async fn activate_root_rejects_the_root_that_would_oversell_home_capacity() {
    let (store, _log, authority) = fixture().await;
    for index in 0..10 {
        let reservation = reserve_root_id(
            &authority,
            &format!("ws-{index:02}"),
            &format!("fill-{index}"),
        )
        .await;
        activate_with_quota(&authority, &reservation, Some(10 * GIB), 100 * GIB)
            .await
            .unwrap();
    }
    // 第 11 个 10 GiB 根：Σ(100 GiB) + 10 GiB > 100 GiB。
    let eleventh = reserve_root_id(&authority, "ws-10", "eleventh").await;
    let error = activate_with_quota(&authority, &eleventh, Some(10 * GIB), 100 * GIB)
        .await
        .expect_err("the 11th 10GiB root must be rejected");
    assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
    // 拒绝不留半状态：根未激活。
    assert!(
        authority
            .lookup_root(LookupRootInput {
                root_id: "ws-10".into()
            })
            .await
            .unwrap()
            .root
            .is_none()
    );
    // 零剩余下更小的 5 GiB 也不放行。
    let smaller = reserve_root_id(&authority, "ws-small", "small").await;
    let error = activate_with_quota(&authority, &smaller, Some(5 * GIB), 100 * GIB)
        .await
        .expect_err("a 5GiB root must still be rejected at zero remaining capacity");
    assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
    // 前 10 个根的限额账面不受拒绝影响。
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: "ws-05".into(),
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing");
    };
    assert_eq!(root.quota_limit_bytes, Some(10 * GIB));
}

/// 存量纳管豁免：100 GiB 卷上已有 10 × 10 GiB 根后，第 11 个目录以纳管
/// 方式接入不被容量线拒绝，限额照常持久化；同一容量线下新建仍被拒绝——
/// 豁免只放行存量接入，不放宽 create。
#[tokio::test]
async fn adopted_root_skips_capacity_admission_while_creation_stays_guarded() {
    let (store, _log, authority) = fixture().await;
    for index in 0..10 {
        let reservation = reserve_root_id(
            &authority,
            &format!("ws-{index:02}"),
            &format!("fill-{index}"),
        )
        .await;
        activate_with_quota(&authority, &reservation, Some(10 * GIB), 100 * GIB)
            .await
            .unwrap();
    }
    let legacy = reserve_root_id(&authority, "ws-legacy", "legacy").await;
    activate_adopted_with_quota(&authority, &legacy, Some(10 * GIB), 100 * GIB)
        .await
        .expect("adoption must be exempt from the capacity line");
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: "ws-legacy".into(),
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("adopted root record missing");
    };
    assert_eq!(root.quota_limit_bytes, Some(10 * GIB));
    let next = reserve_root_id(&authority, "ws-next", "next").await;
    let error = activate_with_quota(&authority, &next, Some(10 * GIB), 100 * GIB)
        .await
        .expect_err("a new workspace must still be rejected");
    assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
}

/// fail-closed：配额启用而容量未上报（0）时按容量不足拒绝。
#[tokio::test]
async fn activate_root_fails_closed_when_capacity_is_not_reported() {
    let (_store, _log, authority) = fixture().await;
    let reservation = reserve_root_id(&authority, "ws-lone", "lone").await;
    let error = activate_with_quota(&authority, &reservation, Some(10 * GIB), 0)
        .await
        .expect_err("quota root without a capacity report must be rejected");
    assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
}

/// 决策 3：未启用配额（None/0）时容量准入整条跳过——容量 0 也放行。
#[tokio::test]
async fn activate_root_skips_capacity_admission_when_quota_is_not_enforced() {
    let (_store, _log, authority) = fixture().await;
    let reservation = reserve_root_id(&authority, "ws-open", "open").await;
    activate_with_quota(&authority, &reservation, None, 0)
        .await
        .expect("quota disabled must skip capacity admission");
}

/// 未启用配额的根不占预算：Σ 只计有限额的活跃根。
#[tokio::test]
async fn quotaless_roots_do_not_consume_capacity_budget() {
    let (_store, _log, authority) = fixture().await;
    for index in 0..5 {
        let reservation = reserve_root_id(
            &authority,
            &format!("open-{index:02}"),
            &format!("open-{index}"),
        )
        .await;
        activate_with_quota(&authority, &reservation, None, 0)
            .await
            .unwrap();
    }
    // 无限额根不计入 Σ：10 GiB 限额根在 10 GiB 容量下仍可准入。
    let reservation = reserve_root_id(&authority, "ws-quota", "budget").await;
    activate_with_quota(&authority, &reservation, Some(10 * GIB), 10 * GIB)
        .await
        .expect("quota-less roots must not consume the capacity budget");
}

/// DELETE 释放预算：停用一个根后，原本被拒的第 11 个根可准入。
#[tokio::test]
async fn deactivated_roots_release_capacity_for_later_activations() {
    let (_store, _log, authority) = fixture().await;
    let mut epochs = Vec::new();
    for index in 0..10 {
        let reservation = reserve_root_id(
            &authority,
            &format!("ws-{index:02}"),
            &format!("fill-{index}"),
        )
        .await;
        let grant = activate_with_quota(&authority, &reservation, Some(10 * GIB), 100 * GIB)
            .await
            .unwrap();
        epochs.push(grant.root_epoch);
    }
    let eleventh = reserve_root_id(&authority, "ws-10", "eleventh").await;
    activate_with_quota(&authority, &eleventh, Some(10 * GIB), 100 * GIB)
        .await
        .expect_err("must be rejected while the home is full");
    // 停用一个根释放 10 GiB 预算。
    authority
        .deactivate_root(deactivate_root_id("ws-00", epochs[0]))
        .await
        .unwrap();
    // 预占仍在（失败激活不消耗预占），重放同一激活即成功。
    activate_with_quota(&authority, &eleventh, Some(10 * GIB), 100 * GIB)
        .await
        .expect("a freed budget must admit the next root");
}

/// PUT 提额不得旁路容量准入：Σ 其余活跃根限额 + 新限额 > 上报容量时
/// 拒绝且账面不变；预算释放后同一提额成功。
#[tokio::test]
async fn update_root_quota_cannot_raise_past_remaining_capacity() {
    let (store, _log, authority) = fixture().await;
    let a = reserve_root_id(&authority, "ws-a", "raise-a").await;
    let a_grant = activate_with_quota(&authority, &a, Some(10 * GIB), 100 * GIB)
        .await
        .unwrap();
    let b = reserve_root_id(&authority, "ws-b", "raise-b").await;
    let b_grant = activate_with_quota(&authority, &b, Some(90 * GIB), 100 * GIB)
        .await
        .unwrap();
    // 10 + 90 = 100 已满：a 提额到 20 GiB 被拒（20 + 90 > 100）。
    let error = authority
        .update_root_quota(UpdateRootQuotaInput {
            request_id: "quota-raise-rejected".into(),
            root_id: a_grant.root_id.clone(),
            root_epoch: a_grant.root_epoch,
            home_node_id: a.home_node_id.clone(),
            home_session_id: a.home_session_id.clone(),
            quota_limit_bytes: 20 * GIB,
            capacity_available_bytes: 100 * GIB,
        })
        .await
        .expect_err("raising past the remaining capacity must be rejected");
    assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
    // 账面保持 10 GiB。
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: "ws-a".into(),
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing");
    };
    assert_eq!(root.quota_limit_bytes, Some(10 * GIB));
    // 释放 b 的 90 GiB 预算后，同一提额成功。
    authority
        .deactivate_root(deactivate_root_id("ws-b", b_grant.root_epoch))
        .await
        .unwrap();
    authority
        .update_root_quota(UpdateRootQuotaInput {
            request_id: "quota-raise-after-free".into(),
            root_id: a_grant.root_id.clone(),
            root_epoch: a_grant.root_epoch,
            home_node_id: a.home_node_id.clone(),
            home_session_id: a.home_session_id.clone(),
            quota_limit_bytes: 20 * GIB,
            capacity_available_bytes: 100 * GIB,
        })
        .await
        .expect("raising must succeed once the budget is freed");
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: "ws-a".into(),
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing");
    };
    assert_eq!(root.quota_limit_bytes, Some(20 * GIB));
}

/// 降额不得被容量线拦截：adopt 豁免使 Σ 超线后，操作者必须还能把某个
/// root 调低来恢复预算；否则只能删除 workspace。
#[tokio::test]
async fn update_root_quota_can_lower_an_overcommitted_root() {
    let (store, _log, authority) = fixture().await;
    let mut first = None;
    for index in 0..10 {
        let reservation = reserve_root_id(
            &authority,
            &format!("ws-lower-{index:02}"),
            &format!("lower-{index}"),
        )
        .await;
        let grant = activate_with_quota(&authority, &reservation, Some(10 * GIB), 100 * GIB)
            .await
            .unwrap();
        if index == 0 {
            first = Some(grant);
        }
    }
    // 第 11 个以纳管方式接入，豁免容量线：Σ=110 GiB > 100 GiB。
    let legacy = reserve_root_id(&authority, "ws-lower-legacy", "lower-legacy").await;
    activate_adopted_with_quota(&authority, &legacy, Some(10 * GIB), 100 * GIB)
        .await
        .unwrap();
    let first = first.expect("first root activated");
    // 其余 root（含纳管）合计 100 GiB；把 first 降到 5 GiB 后 105 > 100。
    // 旧实现会在这里返回 503，导致超线后无法降额。
    authority
        .update_root_quota(UpdateRootQuotaInput {
            request_id: "lower-overcommitted".into(),
            root_id: first.root_id.clone(),
            root_epoch: first.root_epoch,
            home_node_id: first.home_node_id.clone(),
            home_session_id: first.home_session_id.clone(),
            quota_limit_bytes: 5 * GIB,
            capacity_available_bytes: 100 * GIB,
        })
        .await
        .expect("a decrease must not be blocked by the capacity line");
    let Some(MetaEntity::Root(root)) = store
        .read(MetaRead::Root {
            root_id: first.root_id,
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing");
    };
    assert_eq!(root.quota_limit_bytes, Some(5 * GIB));
}

/// 并发竞态（锁内复检）：容量线 20 GiB、Σ=10 GiB。绕过读阶段预检查、
/// 直接构建只带容量条件的事务——即"预检查已通过、提交前被并发激活抢先"
/// 的窗口内事务。提交锁内按当前权威 Σ 复检：15 GiB 请求被拒
/// （10+15 > 20），恰好放满的 10 GiB 请求通过（10+10 = 20）。不超卖由
/// 提交锁保证，不依赖预检查的快照新鲜度。
#[tokio::test]
async fn root_quota_capacity_rechecks_under_the_commit_lock() {
    let (store, _log, authority) = fixture().await;
    let first = reserve_root_id(&authority, "ws-race-0", "race-0").await;
    activate_with_quota(&authority, &first, Some(10 * GIB), 20 * GIB)
        .await
        .unwrap();
    // 窗口内事务：预检查时刻快照仍是 Σ=0（15 GiB ≤ 20 GiB 通过），
    // 提交时 Σ 已被并发激活顶到 10 GiB。
    let loser_key = RequestKey::new("race", "loser");
    let mut loser = MetaTxn::new(loser_key.clone(), StoreOperation::ActivateRoot);
    loser
        .conditions
        .push(TxnCondition::RequestAbsent(loser_key.clone()));
    loser.conditions.push(TxnCondition::RootQuotaCapacity {
        home_node_id: "home".into(),
        root_id: "ws-race-1".into(),
        new_limit_bytes: 15 * GIB,
        capacity_available_bytes: 20 * GIB,
    });
    loser
        .mutations
        .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: loser_key,
            operation: loser.operation,
            result: OperationResult::Empty,
        }));
    assert!(
        matches!(
            store.compare_and_commit(loser).await.unwrap(),
            TxnOutcome::ConditionFailed {
                existing_outcome: None,
                ..
            }
        ),
        "the in-lock recheck must see the concurrent 10GiB root and reject 15GiB"
    );
    // 边界精确性：10 GiB（Σ=10，10+10=20 ≤ 线）的事务通过。
    let exact_key = RequestKey::new("race", "exact");
    let mut exact = MetaTxn::new(exact_key.clone(), StoreOperation::ActivateRoot);
    exact
        .conditions
        .push(TxnCondition::RequestAbsent(exact_key.clone()));
    exact.conditions.push(TxnCondition::RootQuotaCapacity {
        home_node_id: "home".into(),
        root_id: "ws-race-2".into(),
        new_limit_bytes: 10 * GIB,
        capacity_available_bytes: 20 * GIB,
    });
    exact
        .mutations
        .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: exact_key,
            operation: exact.operation,
            result: OperationResult::Empty,
        }));
    assert!(matches!(
        store.compare_and_commit(exact).await.unwrap(),
        TxnOutcome::Committed { .. }
    ));
}

/// 并发激活不超卖：容量线 20 GiB、两个 15 GiB 请求并发提交——无论交错
/// 落在哪条路径（败者的读阶段预检查、或提交锁内条件失败经错误翻译），
/// 恰好一个成功，另一个以 META_OWNER_QUOTA_CAPACITY（503 资源不足）
/// 被确定性拒绝，Σ 不超线。
#[tokio::test]
async fn concurrent_activations_cannot_oversell_and_the_loser_gets_quota_capacity() {
    let (_store, _log, authority) = fixture().await;
    let a = reserve_root_id(&authority, "ws-con-0", "con-0").await;
    let b = reserve_root_id(&authority, "ws-con-1", "con-1").await;
    let (a, b) = tokio::join!(
        activate_with_quota(&authority, &a, Some(15 * GIB), 20 * GIB),
        activate_with_quota(&authority, &b, Some(15 * GIB), 20 * GIB),
    );
    let results = [a, b];
    let winners = results.iter().filter(|result| result.is_ok()).count();
    let capacity_rejected = results
        .iter()
        .filter(|result| matches!(result, Err(error) if error.code() == afs_error::META_OWNER_QUOTA_CAPACITY))
        .count();
    assert_eq!(
        winners, 1,
        "exactly one 15GiB activation must win on a 20GiB line"
    );
    assert_eq!(
        capacity_rejected, 1,
        "the loser must surface quota capacity (503), not a generic condition failure"
    );
}

/// 竞态败者的容量翻译必须精确：只有 root 记录/会话/请求结果都仍与本次
/// 尝试一致，且按提交后的权威 Σ 确实超线时，才把它识别为容量失败。
/// 任意条件失败 + 当前超线不能直接翻译，否则会话过期等错误会被 Home
/// 当成容量拒绝并触发错误的补偿路径。
#[tokio::test]
async fn capacity_translation_requires_the_capacity_condition_to_be_the_blocker() {
    let (store, _log, authority) = fixture().await;
    let first = reserve_root_id(&authority, "ws-xlate-0", "xlate-0").await;
    activate_with_quota(&authority, &first, Some(10 * GIB), 20 * GIB)
        .await
        .unwrap();
    let Some(MetaEntity::Root(original)) = store
        .read(MetaRead::Root {
            root_id: "ws-xlate-0".into(),
        })
        .await
        .unwrap()
        .entity
    else {
        panic!("root record missing");
    };
    let key = RequestKey::new("home/s", "capacity-blocker-absent");
    // 本 root 的旧值在 replace 语义下不计入 Σ（Σ 其余根=0）；新 15 GiB
    // 相对 10 GiB 线仍超线，且 root/会话/请求结果都未变化。
    assert_eq!(
        update_capacity_blocker(store.as_ref(), &key, &original, 15 * GIB, 10 * GIB).await,
        Some(0)
    );
    // 容量线足够时不翻译。
    assert_eq!(
        update_capacity_blocker(store.as_ref(), &key, &original, 15 * GIB, 100 * GIB).await,
        None
    );
    // root 已被并发改写（这里用旧记录模拟）时，失败不是容量条件。
    let mut stale = original.clone();
    stale.local_prepare_id = "another-prepared".into();
    assert_eq!(
        update_capacity_blocker(store.as_ref(), &key, &stale, 15 * GIB, 20 * GIB).await,
        None
    );

    // 激活路径：reservation 尚存、root 不存在、Σ=0，容量 0 时新 10 GiB
    // 是唯一未满足的条件。
    let pending = reserve_root_id(&authority, "ws-xlate-1", "xlate-1").await;
    let activate_key = RequestKey::new("home/s", "activate-capacity-blocker-absent");
    assert_eq!(
        activate_capacity_blocker(store.as_ref(), &activate_key, &pending, 10 * GIB, 0).await,
        Some(10 * GIB)
    );
    assert_eq!(
        activate_capacity_blocker(store.as_ref(), &activate_key, &pending, 10 * GIB, 20 * GIB)
            .await,
        None
    );
}
