//! Meta's recovery of node liveness after a restart.
//!
//! Pure heartbeats renew a node's session in memory only, so a Meta restart
//! loses every renewed deadline. The persisted deadline is the one written at
//! registration and has usually passed for a node that has been running, and
//! on its own Meta cannot tell a node that kept running from one that went
//! away. So Meta asks each node it has on record which session it is running,
//! and restores as live exactly the nodes that answer with the session
//! recorded for them.
//!
//! This runs once, when Meta starts. While Meta runs, nodes report their
//! heartbeats as before and Meta never polls them.
//!
//! The enquiry goes over the node's own control channel, authenticated as
//! every node channel is, and carries a challenge Meta makes afresh for each
//! enquiry. A reply is accepted only when it echoes that challenge and names
//! the recorded node id, session id and epoch, so neither a replayed reply nor
//! a node running another session can stand in for the recorded session.
//!
//! Whether the session may be live again is Meta's decision, and it rests on
//! what the Node reports about itself: how much longer it still holds the
//! session valid, by its own clock, from the heartbeats that succeeded before
//! the restart. A Node whose lease ran out without a heartbeat has given the
//! session up and reports no time left, and an expired session is then not
//! revived. A Node that reports time left kept sending heartbeats until the
//! restart, and Meta puts back exactly what the Node still has, never a full
//! lease: what the restart lost is not recreated.

use std::{sync::Arc, time::Duration};

use afs_protocol::node_control::{ConfirmSessionRequest, node_control_client::NodeControlClient};
use afs_transport::grpc::{GrpcConfig, SecurityManager};

use super::{Meta, store};

/// How long one enquiry may take, connection included. A node that cannot
/// answer in this time is left offline; its next heartbeat still reaches Meta.
const ENQUIRY_TIMEOUT: Duration = Duration::from_secs(5);
/// Enquiries in flight at once, so a large cluster does not open every
/// connection at the same time.
const MAX_CONCURRENT_ENQUIRIES: usize = 16;
/// The most the whole recovery may hold up Meta's startup. A node still
/// unanswered by then is left offline and its next heartbeat reaches Meta
/// once it serves, so a cluster of unreachable nodes cannot keep Meta down.
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);
/// The lease every node asks for with its heartbeats, and the most Meta puts
/// back for a node after a restart.
const NODE_LEASE: Duration = Duration::from_secs(30);
/// What the recovery of one node came to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Outcome {
    /// The node answered with its recorded session and still holds it valid
    /// for this much longer, which Meta restores.
    Confirmed(Duration),
    /// The node answered, but not with the session recorded for it. Nothing is
    /// restored: a node running another session registers it itself.
    OtherSession,
    /// The node did not answer in time, or its reply could not be trusted.
    /// Nothing is restored.
    Unreachable,
    /// The node answered with its recorded session but no longer holds it
    /// valid: its lease ran out without a heartbeat. Nothing is restored, so
    /// an expired session is not revived.
    Expired,
}

/// One node on record when Meta starts.
struct Recorded {
    grpc_addr: String,
    session_id: String,
    lease_epoch: u64,
}

impl Meta {
    /// Asks every node on record which session it is running and restores as
    /// live the ones that answer with their recorded session. Runs once,
    /// after the store has recovered and before Meta serves.
    pub(crate) async fn recover_node_sessions(&self) -> Vec<(String, Outcome)> {
        let Some(store) = self.store.as_deref() else {
            return Vec::new();
        };
        let Ok(sessions) = store.read(store::MetaRead::CurrentNodeSessions).await else {
            return Vec::new();
        };
        let recorded: Vec<(String, Recorded)> = sessions
            .entities
            .into_iter()
            .filter_map(|entity| match entity {
                store::MetaEntity::NodeSession(session) => Some((
                    session.node_id.clone(),
                    Recorded {
                        grpc_addr: session.grpc_addr.clone(),
                        session_id: session.session_id.clone(),
                        lease_epoch: session.lease_epoch,
                    },
                )),
                _ => None,
            })
            .filter(|(_, recorded)| !recorded.grpc_addr.is_empty())
            .collect();
        let mut results = Vec::with_capacity(recorded.len());
        // Every enquiry starts at once behind a shared limit of
        // MAX_CONCURRENT_ENQUIRIES in flight: a slow node holds up only its
        // own slot, not a whole round of nodes. The whole recovery is bounded
        // by RECOVERY_TIMEOUT whatever the nodes do.
        let limit = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_ENQUIRIES));
        let started = tokio::time::Instant::now();
        let enquiries = recorded.iter().map(|(node_id, recorded)| {
            let limit = Arc::clone(&limit);
            let tls = self.node_tls.clone();
            async move {
                let _slot = limit.acquire().await;
                enquire(node_id, recorded, tls).await
            }
        });
        let answers =
            tokio::time::timeout(RECOVERY_TIMEOUT, futures_util::future::join_all(enquiries)).await;
        let answers = match answers {
            Ok(answers) => answers,
            Err(_) => {
                // Some enquiries did not finish in time. join_all gives no
                // partial result, so every node is recorded as unanswered:
                // a node whose answer was lost is left as it was, never
                // restored on a guess.
                afs_logging::warn!("meta.node_recovery_timed_out"; "nodes" => recorded.len());
                vec![Outcome::Unreachable; recorded.len()]
            }
        };
        for ((node_id, recorded), outcome) in recorded.iter().zip(answers) {
            if let Outcome::Confirmed(remaining) = outcome {
                store.confirm_node_session(
                    node_id,
                    &recorded.session_id,
                    recorded.lease_epoch,
                    remaining,
                );
            }
            results.push((node_id.clone(), outcome));
        }
        let confirmed = results
            .iter()
            .filter(|(_, outcome)| matches!(outcome, Outcome::Confirmed(_)))
            .count();
        afs_logging::info!("meta.node_recovery_finished";
            "nodes" => results.len(), "confirmed" => confirmed,
            "elapsed_ms" => started.elapsed().as_millis() as u64);
        results
    }
}

/// Ask one node which session it runs.
async fn enquire(
    node_id: &str,
    recorded: &Recorded,
    tls: Arc<afs_transport::grpc::TlsConfig>,
) -> Outcome {
    let challenge = uuid::Uuid::new_v4().simple().to_string();
    let answer = tokio::time::timeout(ENQUIRY_TIMEOUT, async {
        let security =
            SecurityManager::new((*tls).clone()).map_err(|_| "node tls configuration")?;
        let config = GrpcConfig {
            connect_timeout: ENQUIRY_TIMEOUT,
            request_timeout: ENQUIRY_TIMEOUT,
            ..Default::default()
        };
        let endpoint = config.configure_client(
            tonic::transport::Endpoint::from_shared(recorded.grpc_addr.clone())
                .map_err(|_| "node address")?,
        );
        let channel = security
            .connect(endpoint)
            .await
            .map_err(|_| "node connection")?;
        let reply = NodeControlClient::new(channel)
            .confirm_session(ConfirmSessionRequest {
                challenge: challenge.clone(),
            })
            .await
            .map_err(|_| "node enquiry")?
            .into_inner();
        if reply.challenge != challenge {
            return Err("the reply does not echo the challenge");
        }
        if reply.node_id != node_id {
            return Err("the reply names another node");
        }
        Ok(if reply.session_id.is_empty() {
            Outcome::Unreachable
        } else if reply.session_id != recorded.session_id
            || reply.lease_epoch != recorded.lease_epoch
        {
            Outcome::OtherSession
        } else if reply.session_valid_ms == 0 {
            // The Node no longer holds this session valid.
            Outcome::Expired
        } else {
            // Only what the Node still has, and never more than one lease.
            Outcome::Confirmed(Duration::from_millis(reply.session_valid_ms).min(NODE_LEASE))
        })
    })
    .await;
    match answer {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(reason)) => {
            afs_logging::warn!("meta.node_recovery_rejected"; "node" => node_id, "reason" => reason);
            Outcome::Unreachable
        }
        Err(_) => Outcome::Unreachable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        meta::store::{self, journal},
        runtime::Observability,
    };
    use afs_protocol::node_control::{
        CloseDataReply, CloseDataRequest, ConfirmSessionReply, NegotiateDataReply,
        NegotiateDataRequest, PingReply, PingRequest,
        node_control_server::{NodeControl, NodeControlServer},
    };
    use tokio_stream::wrappers::TcpListenerStream;

    /// What a scripted node answers to the enquiry, besides the challenge.
    #[derive(Clone)]
    struct Answer {
        node_id: String,
        session_id: String,
        lease_epoch: u64,
        /// The challenge to answer with, when it is not Meta's own.
        stale_challenge: Option<&'static str>,
        /// How much longer the node says it holds its session valid. A node
        /// that has given its session up reports zero.
        valid_for: Duration,
    }

    impl Answer {
        /// An answer from `node`/`session`/`epoch` that holds the session
        /// valid for one full lease.
        fn new(node_id: &str, session_id: &str, lease_epoch: u64) -> Self {
            Self {
                node_id: node_id.into(),
                session_id: session_id.into(),
                lease_epoch,
                stale_challenge: None,
                valid_for: NODE_LEASE,
            }
        }

        /// The same answer, holding the session valid for `valid_for`.
        fn valid_for(self, valid_for: Duration) -> Self {
            Self { valid_for, ..self }
        }
    }

    /// A node control service that answers the enquiry as scripted.
    #[derive(Clone)]
    struct ScriptedNode {
        answer: Arc<Answer>,
    }

    #[tonic::async_trait]
    impl NodeControl for ScriptedNode {
        async fn negotiate_data(
            &self,
            _: tonic::Request<NegotiateDataRequest>,
        ) -> Result<tonic::Response<NegotiateDataReply>, tonic::Status> {
            Err(tonic::Status::unimplemented("not part of the enquiry"))
        }
        async fn close_data(
            &self,
            _: tonic::Request<CloseDataRequest>,
        ) -> Result<tonic::Response<CloseDataReply>, tonic::Status> {
            Err(tonic::Status::unimplemented("not part of the enquiry"))
        }
        async fn ping(
            &self,
            _: tonic::Request<PingRequest>,
        ) -> Result<tonic::Response<PingReply>, tonic::Status> {
            Err(tonic::Status::unimplemented("not part of the enquiry"))
        }
        async fn confirm_session(
            &self,
            request: tonic::Request<ConfirmSessionRequest>,
        ) -> Result<tonic::Response<ConfirmSessionReply>, tonic::Status> {
            let challenge = request.into_inner().challenge;
            Ok(tonic::Response::new(ConfirmSessionReply {
                challenge: self.answer.stale_challenge.map_or(challenge, str::to_owned),
                node_id: self.answer.node_id.clone(),
                session_id: self.answer.session_id.clone(),
                lease_epoch: self.answer.lease_epoch,
                session_valid_ms: u64::try_from(self.answer.valid_for.as_millis())
                    .unwrap_or(u64::MAX),
            }))
        }
    }

    /// Starts one scripted node and returns the address Meta reaches it at.
    async fn node(answer: Answer) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(NodeControlServer::new(ScriptedNode {
                    answer: Arc::new(answer),
                }))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        address
    }

    /// The answer of a node that is registered with no Meta at all.
    fn unregistered() -> Answer {
        Answer {
            node_id: String::new(),
            session_id: String::new(),
            lease_epoch: 0,
            stale_challenge: None,
            valid_for: Duration::ZERO,
        }
    }

    /// An address nothing listens on: a node that does not answer.
    async fn unreachable_address() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        address
    }

    /// A Meta over a log where each listed node registered its session and is
    /// reachable at the given address. The nodes registered with the shortest
    /// lease, so by now their persisted deadlines have passed: nothing but the
    /// enquiry can bring them back.
    async fn restarted_meta(nodes: &[(&str, &str, u64, &str)]) -> Meta {
        let store: Arc<dyn store::MetaStore> = Arc::new(
            store::Store::open_log(Arc::new(
                journal::MemoryLog::new(Default::default()).unwrap(),
            ))
            .await
            .unwrap(),
        );
        for (node_id, session_id, epoch, address) in nodes {
            let lease = store::NodeSessionLease {
                node_id: (*node_id).into(),
                session_id: (*session_id).into(),
                grpc_addr: (*address).into(),
                data_addr: String::new(),
                rest_addr: String::new(),
                nfs_addr: String::new(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_millis(1),
            };
            let registered = store
                .register_node_session(
                    store::RequestKey::new(*node_id, format!("register-{session_id}")),
                    lease,
                )
                .await
                .unwrap();
            let store::TxnOutcome::Committed {
                outcome:
                    store::RequestOutcome {
                        result: store::OperationResult::NodeSession(session),
                        ..
                    },
                ..
            } = registered
            else {
                panic!("the registration must be committed");
            };
            // Registration with a given epoch needs the epochs before it.
            assert_eq!(
                session.lease_epoch, *epoch,
                "the node registered at epoch {epoch}"
            );
        }
        let mut meta = Meta::new("recovery".into(), Observability::new().unwrap());
        meta.store = Some(store);
        meta.with_node_tls(afs_transport::grpc::TlsConfig::Disabled)
    }

    /// Whether Meta now treats `node` as live with `session`: a transaction
    /// conditioned on that succeeds only while it does. The transaction
    /// records only its own outcome, so asking does not change node state.
    async fn is_live(meta: &Meta, probe_id: &str, node: &str, session: &str) -> bool {
        let store = meta.store.as_deref().unwrap();
        let mut probe = store::MetaTxn::new(
            store::RequestKey::new("probe", probe_id),
            store::StoreOperation::RegisterNode,
        );
        // A transaction that records a request outcome must first make sure
        // that outcome is not already on record.
        probe
            .conditions
            .push(store::TxnCondition::RequestAbsent(probe.request.clone()));
        probe
            .conditions
            .push(store::TxnCondition::NodeSessionCurrent {
                node_id: node.into(),
                session_id: session.into(),
            });
        probe
            .mutations
            .push(store::TxnMutation::RecordRequestOutcome(
                store::RequestOutcome {
                    request: probe.request.clone(),
                    operation: store::StoreOperation::RegisterNode,
                    result: store::OperationResult::Empty,
                },
            ));
        matches!(
            store.compare_and_commit(probe).await.unwrap(),
            store::TxnOutcome::Committed { .. }
        )
    }

    /// The store revision, which only a durable write advances.
    async fn revision(meta: &Meta) -> store::StoreRevision {
        meta.store
            .as_deref()
            .unwrap()
            .read(store::MetaRead::CurrentNodeSessions)
            .await
            .unwrap()
            .revision
    }

    #[tokio::test]
    async fn a_node_that_answers_with_its_recorded_session_is_live_again() {
        let address = node(Answer::new("node-a", "session-a", 1)).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;
        // The registration was the session's last heartbeat, with the 1ms
        // lease: let that pass, so the node is offline as after a restart.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!is_live(&meta, "before", "node-a", "session-a").await);

        let results = meta.recover_node_sessions().await;

        assert_eq!(
            results,
            vec![("node-a".into(), Outcome::Confirmed(NODE_LEASE))]
        );
        assert!(is_live(&meta, "after", "node-a", "session-a").await);
    }

    /// The process is alive and answers, but its lease ran out without a
    /// heartbeat before the restart, so it no longer holds the session
    /// valid. A live process is not a live session: the expired session must
    /// not be revived because the enquiry succeeded.
    #[tokio::test]
    async fn a_live_node_whose_session_expired_is_not_restored() {
        let address = node(Answer::new("node-a", "session-a", 1).valid_for(Duration::ZERO)).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;

        let results = meta.recover_node_sessions().await;

        assert_eq!(results, vec![("node-a".into(), Outcome::Expired)]);
        assert!(!is_live(&meta, "after", "node-a", "session-a").await);
    }

    /// Meta puts back only what the node reports it still has, never a full
    /// lease: the restart lost the renewed deadline, and it is not recreated.
    #[tokio::test]
    async fn a_node_is_restored_for_only_the_time_it_reported() {
        let remaining = Duration::from_secs(7);
        let address = node(Answer::new("node-a", "session-a", 1).valid_for(remaining)).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let results = meta.recover_node_sessions().await;

        assert_eq!(
            results,
            vec![("node-a".into(), Outcome::Confirmed(remaining))]
        );
        assert!(is_live(&meta, "after", "node-a", "session-a").await);
    }

    /// A node cannot talk Meta into a longer session than one lease by
    /// reporting a large remaining time.
    #[tokio::test]
    async fn a_restored_session_is_never_longer_than_one_lease() {
        let address =
            node(Answer::new("node-a", "session-a", 1).valid_for(Duration::from_secs(3_600))).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;

        let results = meta.recover_node_sessions().await;

        assert_eq!(
            results,
            vec![("node-a".into(), Outcome::Confirmed(NODE_LEASE))]
        );
    }

    #[tokio::test]
    async fn a_node_running_another_session_is_not_restored() {
        // The node restarted with a new session since Meta recorded this one.
        let address = node(Answer::new("node-a", "session-new", 1)).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;

        let results = meta.recover_node_sessions().await;

        assert_eq!(results, vec![("node-a".into(), Outcome::OtherSession)]);
        assert!(!is_live(&meta, "after", "node-a", "session-a").await);
    }

    #[tokio::test]
    async fn a_reply_for_another_epoch_is_not_restored() {
        let address = node(Answer::new("node-a", "session-a", 2)).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;

        let results = meta.recover_node_sessions().await;

        assert_eq!(results, vec![("node-a".into(), Outcome::OtherSession)]);
        assert!(!is_live(&meta, "after", "node-a", "session-a").await);
    }

    #[tokio::test]
    async fn a_reply_that_names_another_node_is_not_restored() {
        // Something at the node's address answers for a different node.
        let address = node(Answer::new("node-b", "session-a", 1)).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;

        let results = meta.recover_node_sessions().await;

        assert_eq!(results, vec![("node-a".into(), Outcome::Unreachable)]);
        assert!(!is_live(&meta, "after", "node-a", "session-a").await);
    }

    #[tokio::test]
    async fn a_reply_that_does_not_echo_the_challenge_is_not_restored() {
        // A reply to an earlier enquiry, replayed for this one.
        let address = node(Answer {
            stale_challenge: Some("the challenge of an earlier enquiry"),
            ..Answer::new("node-a", "session-a", 1)
        })
        .await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;

        let results = meta.recover_node_sessions().await;

        assert_eq!(results, vec![("node-a".into(), Outcome::Unreachable)]);
        assert!(!is_live(&meta, "after", "node-a", "session-a").await);
    }

    #[tokio::test]
    async fn a_node_with_no_session_is_not_restored() {
        // The node answers, but is not registered with any Meta.
        let address = node(unregistered()).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;

        let results = meta.recover_node_sessions().await;

        assert_eq!(results, vec![("node-a".into(), Outcome::Unreachable)]);
        assert!(!is_live(&meta, "after", "node-a", "session-a").await);
    }

    #[tokio::test]
    async fn a_node_that_does_not_answer_is_left_offline_and_others_are_still_restored() {
        let live = node(Answer::new("node-b", "session-b", 1)).await;
        let gone = unreachable_address().await;
        let meta = restarted_meta(&[
            ("node-a", "session-a", 1, &gone),
            ("node-b", "session-b", 1, &live),
        ])
        .await;

        let mut results = meta.recover_node_sessions().await;
        results.sort_by(|left, right| left.0.cmp(&right.0));

        assert_eq!(
            results,
            vec![
                ("node-a".to_owned(), Outcome::Unreachable),
                ("node-b".to_owned(), Outcome::Confirmed(NODE_LEASE)),
            ]
        );
        assert!(!is_live(&meta, "gone", "node-a", "session-a").await);
        assert!(is_live(&meta, "live", "node-b", "session-b").await);
    }

    #[tokio::test]
    async fn restoring_a_node_writes_nothing_to_the_log() {
        let address = node(Answer::new("node-a", "session-a", 1)).await;
        let meta = restarted_meta(&[("node-a", "session-a", 1, &address)]).await;
        let before = revision(&meta).await;

        meta.recover_node_sessions().await;

        assert_eq!(
            revision(&meta).await,
            before,
            "the enquiry puts back a deadline in memory and records nothing"
        );
        assert!(is_live(&meta, "after", "node-a", "session-a").await);
    }
}
