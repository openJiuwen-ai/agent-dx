use super::*;
use pb::scaling_service_server::ScalingService;
use pb::{AdmissionChange, AdmissionResult, CloudAck, PlanCheck, PlanProof};

mod subscription;
use subscription::Read;

type Reply<T> = std::result::Result<Response<T>, Status>;

impl CoordinatorRpc {
    fn scaling_request<T>(&self, request: &Request<T>) -> std::result::Result<(), Box<Status>> {
        self.admission()?;
        if self.0.peers.authenticate(request)? != Principal::ScalingController {
            return Err(Box::new(Status::permission_denied(
                "scaling controller identity required",
            )));
        }
        Ok(())
    }

    async fn sync_cloud(&self, request: Request<CloudUpdate>, report: bool) -> Reply<CloudAck> {
        self.scaling_request(&request).map_err(|e| *e)?;
        let update = request.into_inner();
        let s = update
            .scope
            .clone()
            .ok_or_else(|| Status::invalid_argument("scope required"))?;
        let epoch = self.0.session.epoch();
        self.0.session.revision().await.map_err(status)?;
        let mut state = self.0.state.lock().await;
        self.admission()?;
        state.healthy().map_err(status)?;
        let now = now_millis().map_err(status)?;
        let pool = state
            .scaling
            .pools
            .get_mut(&s.pool_id)
            .ok_or_else(|| Status::not_found("unknown scaling pool"))?;
        if !pool.config.check(&s) {
            return Err(Status::failed_precondition("scaling scope mismatch"));
        }
        if s.leader_epoch == 0 && !report && update.operations.is_none() {
            return Ok(Response::new(CloudAck {
                leader_epoch: epoch,
                supports_withdrawal: true,
                need_full: true,
                ..Default::default()
            }));
        }
        if epoch == 0 || s.leader_epoch != epoch {
            return Err(Status::failed_precondition("leader epoch mismatch"));
        }
        let before = (pool.revision, pool.need_full);
        pool.install(update, now)
            .map_err(|_| Status::failed_precondition("stale scaling update"))?;
        self.0
            .metrics
            .scaling
            .insert(s.pool_id.clone(), pool.gauges(Default::default()));
        let mut ack = CloudAck {
            leader_epoch: epoch,
            supports_withdrawal: true,
            installed_revision: pool.facts.as_ref().map_or(0, |f| f.cloud_revision),
            need_full: pool.need_full,
            ..Default::default()
        };
        let refresh =
            pool.config.mode == Mode::Coordinator && before != (pool.revision, pool.need_full);
        if before != (pool.revision, pool.need_full) {
            let _ = pool.changes.send(());
        }
        if refresh {
            state.rebuild_scale_gates();
        }
        for node in state
            .nodes
            .values()
            .filter(|n| n.node.labels.get("ADX_SCALING_POOL") == Some(&s.pool_id))
        {
            if let Some(id) = identity(node) {
                if state.scale_open(&id.node_id)
                    && node.node.available
                    && state
                        .live
                        .get(&id.node_id)
                        .is_some_and(|l| l.confirms_admission(node, self.0.heartbeat_timeout))
                {
                    ack.accepting.push(id);
                }
            }
        }
        let observing = state.scaling.pools[&s.pool_id]
            .current(now)
            .and_then(|f| f.operations.as_ref())
            .is_some_and(|ops| {
                !ops.down.is_empty()
                    || (!ops.up.is_empty() && !state.scheduling_deadlines.is_empty())
            });
        drop(state);
        if refresh {
            self.0.changed.notify_waiters();
        }
        if observing {
            match self.compute_scaling(&s, Read::Observe).await {
                Ok(d) => ack.observations = d.observations,
                Err(Error::Conflict) => (), // Retry the observation on the next frame. The facts are already installed.
                Err(error) => return Err(status(error)),
            }
        }
        Ok(Response::new(ack))
    }

    async fn compute_scaling(&self, s: &ScalingScope, read: Read<'_>) -> Result<planner::Decision> {
        let check = match read {
            Read::Check(c) => Some(c),
            _ => None,
        };
        let publish = matches!(read, Read::Pull | Read::Subscription);
        let (capture, revision, samples, version, queue, generation) = {
            let state = self.0.state.lock().await;
            let pool = state.scaling.pools.get(&s.pool_id).ok_or(Error::NotFound)?;
            let now = now_millis()?;
            let current = pool
                .current(now)
                .ok_or(Error::Unavailable("full cloud sync required".into()))?;
            if current.scope.as_ref() != Some(s) || s.leader_epoch != state.session.epoch() {
                return Err(Error::Invalid("scaling scope or epoch mismatch".into()));
            }
            // Do not let an unsolicited publication replace the baseline
            // while SC is between recording the intent and its final proof.
            if matches!(read, Read::Subscription) && pool.proving(current, now) {
                return Err(Error::Conflict);
            }
            let facts = match check {
                Some(c) => pool.baseline_for_check(c, now)?,
                None => current.clone(),
            };
            (
                state.capture_scaling(&s.pool_id, facts, now, self.0.heartbeat_timeout)?,
                pool.revision,
                pool.sample_revision,
                state.scheduler.snapshot().revision,
                state.scheduler.scaling.queue_revision,
                state.recovery_generation,
            )
        };
        let session = self.0.session.clone();
        let mut capture = tokio::task::spawn_blocking(move || capture.owners(&session))
            .await
            .map_err(|_| Error::Unavailable("scaling inventory interrupted".into()))??;
        let inventory = capture.dependencies(&self.0.session).await;
        let (mut input, versions) = capture.into_parts();
        // A submitted removal fences admission immediately. Its final proof
        // must still use the evidence from this leader's exact issued plan.
        if let Some(plan) = check
            .filter(|c| c.final_check)
            .and_then(|c| c.plan.as_ref())
        {
            for target in &plan.targets {
                if let Some(empty) = &target.empty {
                    input
                        .observations
                        .insert(target.drain_id.clone(), empty.clone());
                }
            }
        }
        let catalog = input.catalog_revision;
        let mut decision = tokio::task::spawn_blocking(move || input.run())
            .await
            .map_err(|_| Error::Unavailable("scaling evaluation interrupted".into()))??;
        self.0.session.revision().await?;
        let mut state = self.0.state.lock().await;
        state.healthy()?;
        let now = now_millis()?;
        if *self.0.draining.borrow()
            || !versions.current(&state)
            || (inventory.is_some() && inventory != state.session.quiescent_inventory_revision())
            || generation != state.recovery_generation
            || version != state.scheduler.snapshot().revision
            || !state.scaling_queue_current(queue, &decision)
            || catalog != state.session.ownership_revision()?
        {
            return Err(Error::Conflict);
        }
        let pool = state
            .scaling
            .pools
            .get_mut(&s.pool_id)
            .ok_or(Error::NotFound)?;
        // Expansion uses bounded samples, with a fresh trial at both checks.
        // Drain decisions and empty evidence require an unchanged sample.
        if pool.sample_revision != samples
            && (!decision.observations.is_empty()
                || !matches!(
                    decision.plan.action(),
                    pb::PlanAction::Expand | pb::PlanAction::Hold
                ))
        {
            return Err(Error::Conflict);
        }
        pool.finish(&mut decision, revision, now, check, publish)?;
        pool.intent_start = versions.intent_start;
        self.0.metrics.scaling.insert(
            s.pool_id.clone(),
            pool.gauges(std::mem::take(&mut decision.metrics)),
        );
        let max_wait = Duration::from_secs(pool.config.limits.max_wait_seconds);
        if let Some(check) = check {
            decision.guide_delivery(check, &mut state.scheduling_deadlines);
        } else if state.extend_matches(&decision.matched, max_wait) {
            self.0.changed.notify_waiters();
        }
        Ok(decision)
    }
}

#[tonic::async_trait]
impl ScalingService for CoordinatorRpc {
    async fn sync_cloud_facts(&self, r: Request<CloudUpdate>) -> Reply<CloudAck> {
        self.sync_cloud(r, false).await
    }
    async fn report_operation(&self, r: Request<CloudUpdate>) -> Reply<CloudAck> {
        self.sync_cloud(r, true).await
    }
    type SubscribePlansStream = subscription::Stream;
    async fn subscribe_plans(&self, r: Request<ScalingScope>) -> Reply<Self::SubscribePlansStream> {
        self.scaling_request(&r).map_err(|e| *e)?;
        subscription::open(self.clone(), r.into_inner()).await
    }
    async fn watch_plans(&self, r: Request<ScalingScope>) -> Reply<ScalingPlan> {
        self.scaling_request(&r).map_err(|e| *e)?;
        Ok(Response::new(
            self.compute_scaling(r.get_ref(), Read::Pull)
                .await
                .map_err(|e| match e {
                    // A read crossed a queue or ownership mutation. No decision
                    // was published. SC may retry the read with a fresh view.
                    Error::Conflict => Status::aborted("scaling view changed"),
                    other => status(other),
                })?
                .plan,
        ))
    }
    async fn revalidate_plan(&self, r: Request<PlanCheck>) -> Reply<PlanProof> {
        self.scaling_request(&r).map_err(|e| *e)?;
        let check = r.into_inner();
        let old = check
            .plan
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("plan required"))?;
        let scope = old
            .scope
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("scope required"))?;
        let mut proof = PlanProof {
            operation_id: check.operation_id.clone(),
            reason: "PoolChanged".into(),
            ..Default::default()
        };
        match self.compute_scaling(scope, Read::Check(&check)).await {
            Ok(d) if same_decision(old, &d.plan) => {
                let mut fresh = d.plan;
                fresh.plan_id.clone_from(&old.plan_id);
                fresh.plan_seq = old.plan_seq;
                fresh.valid_until_ms = fresh.valid_until_ms.min(old.valid_until_ms);
                proof.allow = true;
                proof.valid_until_ms = fresh.valid_until_ms;
                proof.plan = Some(fresh);
                proof.reason.clear();
            }
            Ok(_) | Err(Error::Conflict | Error::Invalid(_)) => (),
            Err(error) => return Err(status(error)),
        }
        Ok(Response::new(proof))
    }
    async fn apply_admission(&self, r: Request<AdmissionChange>) -> Reply<AdmissionResult> {
        self.scaling_request(&r).map_err(|e| *e)?;
        let change = r.into_inner();
        let s = change
            .scope
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("scope required"))?;
        let d = change
            .operation
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("drain required"))?;
        let id = d
            .identity
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("identity required"))?;
        self.0.session.revision().await.map_err(status)?;
        let mut state = self.0.state.lock().await;
        state.healthy().map_err(status)?;
        self.admission()?;
        let now = now_millis().map_err(status)?;
        let node = state
            .nodes
            .get(&id.node_id)
            .filter(|n| {
                identity(n).as_ref() == Some(id)
                    && n.node.labels.get("ADX_SCALING_POOL") == Some(&s.pool_id)
            })
            .ok_or_else(|| Status::failed_precondition("node identity changed"))?;
        let mut admission = autoscaling::node_admission(
            node,
            state.live.get(&id.node_id),
            self.0.heartbeat_timeout,
        );
        let pool = state
            .scaling
            .pools
            .get_mut(&s.pool_id)
            .ok_or_else(|| Status::not_found("unknown pool"))?;
        pool.apply(&change, admission.accepting_allocations, now)
            .map_err(|_| Status::failed_precondition("admission precondition failed"))?;
        let revision = pool.revision;
        let _ = pool.changes.send(());
        state.refresh_scale_gate(&id.node_id);
        if !state.scale_open(&id.node_id) {
            admission.accepting_allocations = false;
            admission.admission_blockers.push("scale_hold".into());
        }
        drop(state);
        self.0.changed.notify_waiters();
        Ok(Response::new(AdmissionResult {
            accepting: admission.accepting_allocations,
            blockers: admission.admission_blockers,
            observation_revision: revision,
        }))
    }
}
