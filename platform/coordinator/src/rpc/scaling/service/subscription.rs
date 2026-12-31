//! A level-triggered stream. A slow reader holds no scheduler guard and
//! accumulates at most a dirty bit per signal, never a backlog of plans.
use super::*;
use tokio::sync::watch::Receiver;
use tokio::time::Instant;

pub(super) enum Read<'a> {
    Pull,
    Subscription,
    Observe,
    Check(&'a PlanCheck),
}

pub type Stream = std::pin::Pin<
    Box<dyn futures_util::Stream<Item = std::result::Result<ScalingPlan, Status>> + Send>,
>;

struct Subscription {
    rpc: CoordinatorRpc,
    scope: ScalingScope,
    queue: Receiver<()>,
    pool: Receiver<()>,
    draining: Receiver<bool>,
    period: Duration,
    next: Instant,
    queue_after: Instant,
    last: Option<u64>,
}

pub(super) async fn open(rpc: CoordinatorRpc, scope: ScalingScope) -> Reply<Stream> {
    let (pool, period, queue) = {
        let mut state = rpc.0.state.lock().await;
        let p = state
            .scaling
            .pools
            .get(&scope.pool_id)
            .ok_or_else(|| Status::not_found("unknown pool"))?;
        if p.current(now_millis().map_err(status)?)
            .and_then(|f| f.scope.as_ref())
            != Some(&scope)
            || scope.leader_epoch != state.session.epoch()
        {
            return Err(Status::failed_precondition(
                "current scaling scope and full sync required",
            ));
        }
        (
            p.changes.subscribe(),
            Duration::from_millis(p.config.period()),
            state
                .scheduler
                .scaling
                .subscribe(scope.runtime_class.clone()),
        )
    };
    let sub = Subscription {
        draining: rpc.0.draining.subscribe(),
        rpc,
        scope,
        queue,
        pool,
        period,
        next: Instant::now(),
        queue_after: Instant::now(),
        last: None,
    };
    Ok(Response::new(Box::pin(futures_util::stream::try_unfold(
        sub,
        Subscription::next_plan,
    ))))
}

// Only queue churn is paced. A grace timer, a pool change or shutdown
// still wins the outer select and consumes the latest queue state.
async fn queue_changed(queue: &mut Receiver<()>, after: Instant) -> bool {
    if queue.changed().await.is_err() {
        return false;
    }
    if after > Instant::now() {
        tokio::time::sleep_until(after).await;
    }
    true
}

impl Subscription {
    async fn next_plan(mut self) -> std::result::Result<Option<(ScalingPlan, Self)>, Status> {
        loop {
            self.rpc.admission()?;
            tokio::select! {
                _=self.draining.changed()=>return Ok(None),
                _=tokio::time::sleep_until(self.next)=>(),
                open=queue_changed(&mut self.queue, self.queue_after)=>if !open{return Ok(None)},
                changed=self.pool.changed()=>if changed.is_err(){return Ok(None)},
            }
            // Bound recomputations during bursts without postponing grace on
            // each new arrival. Subscribe before reading to close the lost-wake gap.
            if self.last.is_some() && self.next > Instant::now() {
                tokio::time::sleep_until(self.next.min(Instant::now() + Duration::from_millis(10)))
                    .await;
            }
            self.queue.borrow_and_update();
            self.pool.borrow_and_update();
            self.rpc.admission()?;
            let started = Instant::now();
            let decision = match self
                .rpc
                .compute_scaling(&self.scope, Read::Subscription)
                .await
            {
                Ok(d) => d,
                Err(Error::Conflict) => {
                    self.next = Instant::now() + Duration::from_millis(50);
                    continue;
                }
                Err(e) => return Err(status(e)),
            };
            let now = now_millis().map_err(status)?;
            // Leave four evaluation intervals for admission under sustained
            // load, bounded even if one evaluation stalled. Idle pools have
            // no extra delay on the first enqueue.
            let finished = Instant::now();
            self.queue_after = if !decision.coalesce_queue {
                finished
            } else {
                finished + ((finished - started) * 4).min(Duration::from_millis(100))
            };
            self.next = finished
                + self.period.min(Duration::from_millis(
                    decision.recheck_ms.saturating_sub(now),
                ));
            let plan = decision.plan;
            if self.last != Some(plan.plan_seq) {
                self.last = Some(plan.plan_seq);
                return Ok(Some((plan, self)));
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn queue_burst_keeps_a_fixed_deadline_and_yields_to_grace() {
    let (tx, mut queue) = tokio::sync::watch::channel(());
    let start = Instant::now();
    let after = start + Duration::from_millis(100);
    tx.send(()).unwrap();
    let grace = start + Duration::from_millis(20);
    assert!(
        tokio::time::timeout_at(grace, queue_changed(&mut queue, after))
            .await
            .is_err()
    );
    tx.send(()).unwrap();
    assert!(queue_changed(&mut queue, after).await);
    assert_eq!(Instant::now(), after);
    tx.send(()).unwrap();
    assert!(queue_changed(&mut queue, after).await);
    assert_eq!(Instant::now(), after);
}
