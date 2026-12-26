#![cfg(feature = "test-memory")]
#[path = "support/common.rs"]
mod support;
use adx_agent_core::{
    activator::{AliasRequest, AliasUpdate, ServiceSelector},
    affinity::{Admission, AdmissionRequest, AffinityScope, ReceiptUpdateKind},
    service_pool::{PoolQuery, PoolQueryKind},
    Protocol,
};
use adx_agent_store::{AgentState, Error, MemoryRepository, ServiceMemberPhase};
use serde_json::{json, Value};
use std::sync::Arc;
use support::{read_pool, shared_draft};

async fn create_pool(state: &AgentState, tenant: &str, alias: &str, replicas: u32) {
    if state.template(tenant, "chat", "1").await.unwrap().is_none() {
        state.publish(tenant, &shared_draft(0)).await.unwrap();
    }
    let update: AliasUpdate = serde_json::from_value(json!({
        "rules_omitted": true,
        "config": {
            "tenant": tenant, "template": "chat", "alias": alias,
            "seed": "seed", "versions": [{"version":"1","weight":1}]
        },
        "operation_id": format!("enable-{alias}"),
        "service_pool": {
            "reserved_replicas": replicas, "max_replicas": replicas,
            "target_concurrency": 8
        }
    }))
    .unwrap();
    let snapshot = state.update_alias(&update).await.unwrap();
    for index in 0..replicas {
        let member = state
            .reserve_service_member(&snapshot.config, &snapshot.revision, "1", None)
            .await
            .unwrap()
            .unwrap();
        let runtime = format!("runtime-{alias}-{index}");
        state
            .observe_service_member(&member, ServiceMemberPhase::Ready, Some(&runtime))
            .await
            .unwrap();
    }
}

fn pool_query(tenant: &str, alias: &str, query: PoolQueryKind) -> PoolQuery {
    PoolQuery {
        scope: AliasRequest {
            tenant: tenant.into(),
            template: "chat".into(),
            alias: alias.into(),
        },
        query,
    }
}

async fn member_page(
    state: &AgentState,
    tenant: &str,
    alias: &str,
    page_size: usize,
    page_token: Option<String>,
) -> (Vec<String>, Option<String>) {
    let value = state
        .query_service_pool(&pool_query(
            tenant,
            alias,
            PoolQueryKind::Members {
                page_size,
                page_token,
            },
        ))
        .await
        .unwrap()
        .unwrap();
    let ids = value["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["binding"]["binding_id"].as_str().unwrap().to_owned())
        .collect();
    let next = value["next_page_token"].as_str().map(str::to_owned);
    (ids, next)
}

async fn expected_member_ids(state: &AgentState, alias: &str) -> Vec<String> {
    let pool = read_pool(state, alias).await;
    let mut ids = state
        .observed_members(&pool)
        .await
        .unwrap()
        .into_iter()
        .map(|member| member.binding.binding_id)
        .collect::<Vec<_>>();
    ids.sort();
    ids
}

#[tokio::test]
async fn member_pagination_covers_every_member_once() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    create_pool(&state, "tenant", "prod", 5).await;
    let expected = expected_member_ids(&state, "prod").await;
    assert_eq!(expected.len(), 5);

    let mut seen = Vec::new();
    let mut token = None;
    for _ in 0..10 {
        let (ids, next) = member_page(&state, "tenant", "prod", 1, token).await;
        assert_eq!(ids.len(), 1);
        seen.extend(ids);
        token = next;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(token, None);
    assert_eq!(seen.len(), expected.len());
    seen.sort();
    seen.dedup();
    assert_eq!(seen, expected);
}

#[tokio::test]
async fn member_page_parameters_are_validated() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    create_pool(&state, "tenant", "prod", 3).await;
    create_pool(&state, "tenant", "beta", 1).await;
    create_pool(&state, "other", "prod", 1).await;

    for page_size in [0, 101] {
        let error = state
            .query_service_pool(&pool_query(
                "tenant",
                "prod",
                PoolQueryKind::Members {
                    page_size,
                    page_token: None,
                },
            ))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
    }

    for invalid in [
        "not-base64!!".to_owned(),
        "e30".to_owned(),
        "x".repeat(16_385),
    ] {
        let error = state
            .query_service_pool(&pool_query(
                "tenant",
                "prod",
                PoolQueryKind::Members {
                    page_size: 1,
                    page_token: Some(invalid),
                },
            ))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
    }

    let (_, token) = member_page(&state, "tenant", "prod", 1, None).await;
    let token = token.expect("more than one member must produce a next token");
    for (tenant, alias) in [("tenant", "beta"), ("other", "prod")] {
        let error = state
            .query_service_pool(&pool_query(
                tenant,
                alias,
                PoolQueryKind::Members {
                    page_size: 1,
                    page_token: Some(token.clone()),
                },
            ))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
    }

    assert!(state
        .query_service_pool(&pool_query("tenant", "missing", PoolQueryKind::Status))
        .await
        .unwrap()
        .is_none());
}

fn affinity_request(
    tenant: &str,
    alias: &str,
    affinity: &str,
    request_id: &str,
) -> AdmissionRequest {
    AdmissionRequest {
        scope: AffinityScope {
            tenant: tenant.into(),
            template: "chat".into(),
            alias: alias.into(),
            affinity: affinity.into(),
        },
        request_id: request_id.into(),
        owner: "test-ingress".into(),
        service: ServiceSelector {
            protocol: Protocol::Http,
            port: None,
        },
        ttl_seconds: Some(120),
        member_id: None,
        transient: false,
        retry_of: None,
        metadata_digest: None,
    }
}

async fn receipt_query(
    state: &AgentState,
    tenant: &str,
    alias: &str,
    affinity: &str,
    request_id: &str,
) -> Value {
    state
        .query_service_pool(&pool_query(
            tenant,
            alias,
            PoolQueryKind::Receipt {
                affinity_id: affinity.into(),
                request_id: request_id.into(),
            },
        ))
        .await
        .unwrap()
        .unwrap()
}

async fn admit(state: &AgentState, tenant: &str, alias: &str) -> (AdmissionRequest, Value) {
    let request = affinity_request(tenant, alias, "S1", "req-1");
    let deadline = state.service_time_ms().await.unwrap() + 10_000;
    let Admission::Reserved(receipt) = state.try_admit_service(&request, deadline).await.unwrap()
    else {
        panic!("expected reservation");
    };
    state
        .transition_receipt(&receipt, ReceiptUpdateKind::Forwarding, deadline)
        .await
        .unwrap();
    let value = serde_json::to_value(&receipt).unwrap();
    (request, value)
}

#[tokio::test]
async fn affinity_and_receipt_queries_return_scoped_fields() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    create_pool(&state, "tenant", "prod", 1).await;
    create_pool(&state, "tenant", "beta", 1).await;
    create_pool(&state, "other", "prod", 1).await;
    let (request, receipt) = admit(&state, "tenant", "prod").await;

    let affinity = state
        .query_service_pool(&pool_query(
            "tenant",
            "prod",
            PoolQueryKind::Affinity {
                affinity_id: "S1".into(),
            },
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        affinity["affinity"]["mapping"]["member_id"],
        receipt["mapping"]["member_id"]
    );
    assert_eq!(
        affinity["affinity"]["mapping"]["environment_id"],
        receipt["mapping"]["environment_id"]
    );
    assert_eq!(affinity["affinity"]["in_flight"], 1);
    assert_eq!(affinity["affinity"]["phase"], "active");

    let forwarding = state
        .query_service_pool(&pool_query(
            "tenant",
            "prod",
            PoolQueryKind::Receipt {
                affinity_id: "S1".into(),
                request_id: "req-1".into(),
            },
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(forwarding["admission_id"], receipt["admission_id"]);
    assert_eq!(forwarding["request_id"], "req-1");
    assert_eq!(forwarding["phase"], "forwarding");
    assert_eq!(
        forwarding["mapping_revision"],
        receipt["mapping"]["revision"]
    );
    assert!(forwarding["updated_unix_ms"].as_u64().is_some());
    let forwarded_at = forwarding["forwarding_unix_ms"]
        .as_u64()
        .expect("forwarding receipt must record its first forwarding time");

    state
        .complete_service_request(&request, receipt["admission_id"].as_str().unwrap())
        .await
        .unwrap();
    let completed = state
        .query_service_pool(&pool_query(
            "tenant",
            "prod",
            PoolQueryKind::Receipt {
                affinity_id: "S1".into(),
                request_id: "req-1".into(),
            },
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed["phase"], "completed");
    assert_eq!(completed["forwarding_unix_ms"].as_u64(), Some(forwarded_at));

    for (tenant, alias) in [("tenant", "beta"), ("other", "prod")] {
        assert!(state
            .query_service_pool(&pool_query(
                tenant,
                alias,
                PoolQueryKind::Affinity {
                    affinity_id: "S1".into(),
                },
            ))
            .await
            .unwrap()
            .is_none());
        assert!(state
            .query_service_pool(&pool_query(
                tenant,
                alias,
                PoolQueryKind::Receipt {
                    affinity_id: "S1".into(),
                    request_id: "req-1".into(),
                },
            ))
            .await
            .unwrap()
            .is_none());
    }

    for query in [
        PoolQueryKind::Affinity {
            affinity_id: "missing".into(),
        },
        PoolQueryKind::Receipt {
            affinity_id: "S1".into(),
            request_id: "missing".into(),
        },
    ] {
        assert!(state
            .query_service_pool(&pool_query("tenant", "prod", query))
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn settled_receipts_distinguish_forwarding_history() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    create_pool(&state, "tenant", "prod", 1).await;
    let deadline = state.service_time_ms().await.unwrap() + 10_000;

    let direct_request = affinity_request("tenant", "prod", "S1", "direct");
    let Admission::Reserved(direct_receipt) = state
        .try_admit_service(&direct_request, deadline)
        .await
        .unwrap()
    else {
        panic!("expected reservation");
    };
    let reserved = receipt_query(&state, "tenant", "prod", "S1", "direct").await;
    assert_eq!(reserved["phase"], "reserved");
    assert!(reserved["forwarding_unix_ms"].is_null());
    state
        .complete_service_request(&direct_request, &direct_receipt.admission_id)
        .await
        .unwrap();
    let completed = receipt_query(&state, "tenant", "prod", "S1", "direct").await;
    assert_eq!(completed["phase"], "completed");
    assert!(completed["forwarding_unix_ms"].is_null());

    let forwarded_request = affinity_request("tenant", "prod", "S2", "forwarded");
    let Admission::Reserved(forwarded_receipt) = state
        .try_admit_service(&forwarded_request, deadline)
        .await
        .unwrap()
    else {
        panic!("expected reservation");
    };
    state
        .transition_receipt(&forwarded_receipt, ReceiptUpdateKind::Forwarding, deadline)
        .await
        .unwrap();
    let forwarding = receipt_query(&state, "tenant", "prod", "S2", "forwarded").await;
    assert_eq!(forwarding["phase"], "forwarding");
    let forwarding_unix_ms = forwarding["forwarding_unix_ms"]
        .as_u64()
        .expect("first forwarding transition must record a timestamp");
    state
        .transition_receipt(&forwarded_receipt, ReceiptUpdateKind::Renew, deadline)
        .await
        .unwrap();
    let renewed = receipt_query(&state, "tenant", "prod", "S2", "forwarded").await;
    assert_eq!(renewed["phase"], "forwarding");
    assert_eq!(
        renewed["forwarding_unix_ms"].as_u64(),
        Some(forwarding_unix_ms)
    );
    state
        .complete_service_request(&forwarded_request, &forwarded_receipt.admission_id)
        .await
        .unwrap();
    let completed = receipt_query(&state, "tenant", "prod", "S2", "forwarded").await;
    assert_eq!(completed["phase"], "completed");
    assert_eq!(
        completed["forwarding_unix_ms"].as_u64(),
        Some(forwarding_unix_ms)
    );
}
