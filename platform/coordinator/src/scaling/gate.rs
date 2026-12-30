//! Local admission overlay and transient load tier. Does not modify administrative pauses.
use super::*;
impl Prediction {
    pub(crate) fn peak(&self, recovering: bool) -> Resources {
        let peak = if recovering {
            self.resume_peak
        } else {
            self.create_peak
        };
        point(peak.cpu_millis, peak.memory_bytes)
    }
    pub(crate) fn room(
        &self,
        runtime: Resources,
        (used, limit): (Resources, Resources),
        extra: Resources,
    ) -> Room {
        let work = self.budget.saturating_sub(runtime).saturating_sub(extra);
        let cost = sum(sum(used, extra), self.margin);
        let target = point(
            percent(limit.cpu_millis, 70),
            percent(limit.memory_bytes, 80),
        )
        .saturating_sub(cost);
        let hard = limit.saturating_sub(cost);
        Room {
            soft: point(
                work.cpu_millis.min(target.cpu_millis),
                work.memory_bytes.min(target.memory_bytes),
            ),
            hard: point(
                work.cpu_millis.min(hard.cpu_millis),
                work.memory_bytes.min(hard.memory_bytes),
            ),
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) struct Room {
    pub(super) soft: Resources,
    pub(super) hard: Resources,
}

// Compare load tiers before the unmodified framework score. Unmanaged
// workers and workers without calibration retain normal priority.
pub(crate) type CandidateRank = (bool, u64);

/// A scheduler overlay never changes the persisted administrative flags.
#[derive(Clone)]
pub(crate) struct Gate {
    until: u64,
    heartbeat_until: Option<tokio::time::Instant>,
    room: Option<Room>,
    pub(super) config: Arc<PoolConfig>,
    eta: u64,
    pub(super) delivery: Option<balance::Delivery>,
}

impl Gate {
    pub(crate) fn open(&self) -> bool {
        self.until != 0
            && self
                .heartbeat_until
                .is_some_and(|t| tokio::time::Instant::now() < t)
            && now_millis().is_ok_and(|now| now < self.until)
    }
    pub(crate) fn hot(&self, recovery: bool) -> bool {
        self.room
            .zip(self.config.prediction.as_ref())
            .is_some_and(|(r, p)| !p.peak(recovery).fits(&r.soft))
    }
    pub(crate) fn rank(gate: Option<&Self>, recovery: bool, score: u64) -> CandidateRank {
        (gate.is_none_or(|g| !g.hot(recovery)), score)
    }

    pub(crate) fn defer_until(
        &self,
        spec: &EnvironmentSpec,
        recovery: bool,
        ticket: &QueueDeadline,
    ) -> Option<tokio::time::Instant> {
        let deadline = ticket.at;
        if deadline <= tokio::time::Instant::now() {
            return Some(deadline);
        }
        if self.eta == 0 || !self.hot(recovery) || !self.config.matches(spec) {
            return None;
        }
        let eta = adx_transport::deadline::Deadline::from_unix_millis(self.eta)
            .ok()?
            .instant();
        (eta.checked_add(Duration::from_secs(1))? < deadline).then_some(eta)
    }

    pub(crate) fn charge(&mut self, recovery: bool) {
        if let Some((r, p)) = self.room.as_mut().zip(self.config.prediction.as_ref()) {
            let peak = p.peak(recovery);
            r.soft = r.soft.saturating_sub(peak);
            r.hard = r.hard.saturating_sub(peak);
        }
    }
}

impl Pool {
    pub(crate) fn current(&self, now: u64) -> Option<&CloudUpdate> {
        self.facts
            .as_deref()
            .filter(|f| !self.need_full && now >= f.observed_at_ms && now < f.valid_until_ms)
    }
    pub(crate) fn allowed_until(&self, id: &NodeIdentity, now: u64) -> u64 {
        let Some(f) = self.current(now) else { return 0 };
        let Some(ops) = &f.operations else { return 0 };
        if !f
            .members
            .iter()
            .any(|m| m.identity.as_ref() == Some(id) && !m.isolated)
            || ops
                .retired
                .iter()
                .any(|r| r.instance_id == id.instance_id || r.node_uid == id.node_uid)
            || ops.down.iter().any(|d| {
                d.identity.as_ref().is_some_and(|target| {
                    target.node_id == id.node_id || target.instance_id == id.instance_id
                }) && !self
                    .resumed
                    .contains(&(d.drain_id.clone(), d.operation_revision))
            })
        {
            return 0;
        }
        f.valid_until_ms
    }
    pub(crate) fn eta(&self, now: u64) -> u64 {
        self.current(now)
            .filter(|f| cloud::verified(f) && !f.dry_run)
            .and_then(|f| f.operations.as_ref())
            .into_iter()
            .flat_map(|ops| &ops.up)
            .filter(|o| {
                o.cloud_confirmed
                    && !o.cloud_rejected
                    && now.saturating_sub(o.cloud_intent_at_ms) < 1_800_000
            })
            .flat_map(|o| &o.slots)
            .filter(|s| {
                !s.ever_ready
                    && !self.ready.contains(&s.instance_id)
                    && matches!(
                        s.state(),
                        pb::DeliveryState::ConfirmedFuture | pb::DeliveryState::Bound
                    )
                    && s.eta_ms > now
                    && s.eta_ms - now <= self.config.limits.max_wait_seconds * 1000
            })
            .map(|s| s.eta_ms)
            .min()
            .unwrap_or(0)
    }
}

impl Pool {
    pub(crate) fn apply(
        &mut self,
        change: &pb::AdmissionChange,
        base_open: bool,
        now: u64,
    ) -> Result<()> {
        use pb::AdmissionAction;
        let s = change.scope.as_ref().ok_or(Error::Conflict)?;
        let d = change.operation.as_ref().ok_or(Error::Conflict)?;
        let id = d.identity.as_ref().ok_or(Error::Conflict)?;
        let f = self
            .current(now)
            .ok_or_else(|| Error::Unavailable("full cloud sync required".into()))?;
        if self.config.mode != Mode::Coordinator
            || f.dry_run
            || !cloud::verified(f)
            || f.scope.as_ref() != Some(s)
            || f.cloud_revision != change.cloud_revision
            || !f
                .operations
                .as_ref()
                .is_some_and(|ops| ops.down.contains(d))
            || submitted(d)
        {
            return Err(Error::Conflict);
        }
        match change.action() {
            AdmissionAction::Pause
                if matches!(
                    d.phase(),
                    DrainPhase::Preparing | DrainPhase::Marked | DrainPhase::Releasing
                ) => {}
            AdmissionAction::ResumeCheck if d.phase() == DrainPhase::Restoring && base_open => {}
            AdmissionAction::Resume
                if d.phase() == DrainPhase::Restoring
                    && d.uncordon_confirmed
                    && base_open
                    && f.members
                        .iter()
                        .any(|m| m.identity.as_ref() == Some(id) && !m.isolated) =>
            {
                if self
                    .resumed
                    .insert((d.drain_id.clone(), d.operation_revision))
                {
                    self.revision += 1;
                }
            }
            _ => return Err(Error::Conflict),
        }

        Ok(())
    }
}

impl Pool {
    pub(crate) fn observe(
        &mut self,
        id: &str,
        session: &str,
        uid: &str,
        usage: Option<&pb::NodeResourceUsage>,
        now: u64,
    ) {
        let h = self.history.entry(id.to_owned()).or_default();
        if h.session != session || h.uid != uid {
            *h = Default::default();
            h.session = session.to_owned();
            h.uid = uid.to_owned();
            self.empty.clear();
        }
        let source = if self.config.parent_memory {
            "sandbox_parent"
        } else {
            "kubelet"
        };
        h.observe(usage, now, uid, source, self.config.period());
        self.revision += 1;
    }
    pub(crate) fn gate(
        &self,
        id: Option<&NodeIdentity>,
        held: Option<Resources>,
        heartbeat_until: Option<tokio::time::Instant>,
        now: u64,
        prior: Option<&Gate>,
    ) -> Gate {
        let until = id.map_or(0, |id| self.allowed_until(id, now));
        let room = self.config.prediction.as_ref().and_then(|p| {
            let held = held?;
            let id = id?;
            let h = self.history.get(&id.node_id)?;
            if h.ledger(now) != Some(held) {
                // A retry carrying a pre-reservation sample must not restore
                // already charged startup headroom.
                return prior
                    .filter(|g| g.open() && h.safety(now).is_some())
                    .and_then(|g| g.room);
            }
            let count = h
                .usage
                .as_ref()?
                .runtimes
                .iter()
                .map(|r| r.expected as usize)
                .sum();
            if count == 0 && held != Resources::default() {
                return prior.and_then(|g| g.room);
            }
            Some(p.room(
                h.workload(now, count)?,
                h.safety(now)?,
                Resources::default(),
            ))
        });
        Gate {
            until,
            heartbeat_until,
            room,
            config: self.config.clone(),
            eta: self.eta(now),
            delivery: id.and_then(|id| self.delivery(id, now)),
        }
    }
}
