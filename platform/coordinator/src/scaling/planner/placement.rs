//! Filter and score detached candidates using the same framework as live placement.
use super::*;
use adx_core::scheduling::select_devices;
use adx_scheduling::{query::Prepared, Candidate, Framework, PlacedEnvironment};
use pb::DeliveryState;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Kind {
    Existing,
    Future,
    New,
}

#[derive(Clone)]
pub(super) struct Bin {
    eta_ms: u64,
    node: Node,
    shard: usize,
    free: Resources,
    devices: Vec<Device>,
    room: Option<Room>,
    kind: Kind,
    unused: bool,
}

impl Worker {
    pub(in crate::scaling) fn extra(&self, p: &Prediction) -> Resources {
        sum(
            multiply(p.peak(false), self.creating),
            multiply(p.peak(true), self.resuming),
        )
    }
    pub(super) fn bin(&self, config: &PoolConfig, now: u64, kind: Kind) -> Bin {
        let room = config.prediction.as_ref().and_then(|p| {
            Some(p.room(
                self.history.workload(now, self.running)?,
                self.history.safety(now)?,
                self.extra(p),
            ))
        });
        let mut node = self.node.as_ref().clone();
        node.available = true;
        let mut free = self.free;
        if kind == Kind::Future {
            let cap = config.template.saturating_sub(self.reserved);
            free.cpu_millis = free.cpu_millis.min(cap.cpu_millis);
            free.memory_bytes = free.memory_bytes.min(cap.memory_bytes);
            free.disk_bytes = free.disk_bytes.min(cap.disk_bytes);
        }
        Bin {
            eta_ms: 0,
            node,
            free,
            shard: self.shard,
            devices: self.devices.clone(),
            room,
            kind,
            unused: self.target.owners == 0 && self.reserved == Resources::default(),
        }
    }
}

impl Bin {
    fn template(config: &PoolConfig, id: String, kind: Kind) -> Self {
        Self {
            eta_ms: 0,
            node: config.node(id),
            shard: usize::MAX,
            free: config.template,
            devices: config.devices.clone(),
            room: config.prediction.as_ref().map(|p| {
                p.room(
                    Resources::default(),
                    (p.baseline, p.safety_limit),
                    Resources::default(),
                )
            }),
            kind,
            unused: true,
        }
    }
    fn score(
        &self,
        d: &Demand,
        framework: &Framework,
        snapshot: &Snapshot,
        peak: Resources,
    ) -> Result<Option<u64>> {
        if d.excluded.contains(&self.node.id)
            || d.volumes.as_ref().is_some_and(|v| !v.allows(&self.node.id))
        {
            return Ok(None);
        }
        if let Some(room) = self.room {
            if !(peak.fits(&room.soft) || self.unused && peak.fits(&room.hard)) {
                return Ok(None);
            }
        }
        let mut prepared = Prepared::new(&d.spec, snapshot);
        if !d.recovery {
            prepared.preferred_peers = snapshot.image_peers(&d.spec, self.shard).cloned();
        }
        framework.evaluate(
            &d.spec,
            &Candidate {
                node: &self.node,
                available: self.free,
                devices: &self.devices,
                snapshot,
                prepared: Some(&prepared),
            },
        )
    }
    fn place(&mut self, d: &Demand, snapshot: &mut Snapshot, peak: Resources) -> Result<()> {
        let cards = select_devices(&d.spec.scheduling.devices, &self.devices)?;
        self.devices.retain(|device| {
            !cards
                .iter()
                .any(|c| c.id == device.id && c.kind == device.kind)
        });
        self.free = self.free.saturating_sub(d.spec.resources);
        if let Some(room) = &mut self.room {
            if !peak.fits(&room.soft) {
                self.free = Resources::default();
            }
            room.soft = room.soft.saturating_sub(peak);
            room.hard = room.hard.saturating_sub(peak);
        }
        self.unused = false;
        snapshot.place(PlacedEnvironment {
            spec: d.spec.clone(),
            node_id: self.node.id.clone(),
            shard_id: self.shard,
        });
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Trial<'a> {
    pub(super) new_requests: Vec<&'a Demand>,
    pub(super) matched: BTreeMap<String, u64>,
    pub(super) existing: u32,
    pub(super) future: u32,
    pub(super) added: u32,
    pub(super) eligible: u32,
}

#[derive(Default)]
pub(super) struct Inventory {
    pub(super) bins: Vec<Bin>,
    pub(super) accepting: u32,
    pub(super) future: u32,
    pub(super) unbound: bool,
    pub(super) uncertain: bool,
    pub(super) pressure: bool,
}

impl Input {
    pub(super) fn inventory(&self, ops: &pb::CloudOperations) -> Inventory {
        let mut inv = Inventory::default();
        for w in &self.workers {
            if w.accepting {
                inv.accepting += 1;
                // A request needs positive CPU and memory. Keep the worker in
                // capacity and water calculations. Prediction also needs full
                // bins to detect incomplete sample coverage.
                if self.config.prediction.is_some()
                    || (w.free.cpu_millis != 0 && w.free.memory_bytes != 0)
                {
                    inv.bins.push(w.bin(&self.config, self.now, Kind::Existing));
                }
            } else if !ops.down.iter().any(|d| d.identity.as_ref() == Some(&w.id)) {
                inv.pressure = true;
            }
        }
        for op in ops
            .up
            .iter()
            .filter(|o| !o.cloud_rejected && !o.withdrawn_before_send)
        {
            if !op.cloud_confirmed {
                inv.uncertain = true;
                continue;
            }
            for slot in &op.slots {
                let instance = &slot.instance_id;
                let real = self.workers.iter().find(|w| w.id.instance_id == *instance);
                if matches!(
                    slot.state(),
                    DeliveryState::Failed | DeliveryState::Removed | DeliveryState::Deferred
                ) {
                    if real.is_some_and(|w| w.accepting) {
                        inv.uncertain = true;
                    }
                    continue;
                }
                if real.is_some_and(|w| w.accepting) {
                    continue;
                }
                if slot.ever_ready
                    || self.ready.contains(instance)
                    || slot.state() == DeliveryState::Accepting
                {
                    // A previously delivered but now unavailable worker is never FUTURE.
                    inv.pressure = true;
                    continue;
                }
                if self.now.saturating_sub(op.cloud_intent_at_ms) > 1_800_000 {
                    inv.uncertain = true;
                    continue;
                }
                match (slot.state(), real) {
                    (DeliveryState::ConfirmedFuture, None) => inv.unbound = true,
                    (DeliveryState::Bound, None)
                        if slot.initial
                            && !self.facts.members.iter().any(|m| {
                                m.identity
                                    .as_ref()
                                    .is_some_and(|id| id.instance_id == *instance)
                            }) => {}
                    (DeliveryState::Bound, Some(w))
                        if w.healthy
                            && w.inventory_known
                            && w.target.claims == 0
                            && w.history.ledger(self.now) == Some(w.reserved)
                            && w.reserved.fits(&self.config.template)
                            && !ops.down.iter().any(|d| d.identity.as_ref() == Some(&w.id)) =>
                    {
                        let mut bin = w.bin(&self.config, self.now, Kind::Future);
                        bin.eta_ms = slot.eta_ms;
                        inv.bins.push(bin);
                        inv.future += 1;
                        continue;
                    }
                    _ => {
                        inv.uncertain = true;
                        continue;
                    }
                }
                let mut bin = Bin::template(
                    &self.config,
                    format!("#future-{}", inv.future),
                    Kind::Future,
                );
                bin.eta_ms = slot.eta_ms;
                inv.bins.push(bin);
                inv.future += 1;
            }
        }
        inv
    }

    pub(super) fn simulate(&self, bins: &[Bin], grace: u64) -> Result<Trial<'_>> {
        let framework = Framework::builtin(self.placement);
        let mut snapshot = (*self.snapshot).clone();
        // When coverage is partial, the optimistic hard-only trial is a
        // lower bound. Unknown load by itself must never purchase capacity.
        let hard_only = bins.iter().any(|bin| bin.room.is_none());
        let mut bins = bins.to_vec();
        if hard_only {
            for b in &mut bins {
                b.room = None;
            }
        }
        let mut result = Trial::default();
        for b in &bins {
            if b.kind != Kind::Existing {
                snapshot.update_node(b.node.clone());
            }
        }
        for d in self
            .requests
            .iter()
            .filter(|d| self.now.saturating_sub(d.at) >= grace)
        {
            let peak = self
                .config
                .prediction
                .as_ref()
                .map_or(Resources::default(), |p| p.peak(d.recovery));
            let mut best = None;
            for (i, b) in bins.iter().enumerate() {
                if let Some(score) = b.score(d, &framework, &snapshot, peak)? {
                    let rank = (
                        std::cmp::Reverse(b.kind as u8),
                        score,
                        std::cmp::Reverse(b.node.id.as_str()),
                    );
                    if best.is_none_or(|(r, _)| rank > r) {
                        best = Some((rank, i));
                    }
                }
            }
            let index = if let Some((_, index)) = best {
                index
            } else {
                let mut b =
                    Bin::template(&self.config, format!("#new-{}", result.added), Kind::New);
                if hard_only {
                    if b.room.is_some_and(|r| !peak.fits(&r.hard)) {
                        continue;
                    }
                    b.room = None;
                }
                snapshot.update_node(b.node.clone());
                if b.score(d, &framework, &snapshot, peak)?.is_none() {
                    snapshot.remove_node(&b.node.id);
                    continue;
                }
                result.added += 1;
                bins.push(b);
                bins.len() - 1
            };
            let bin = &mut bins[index];
            result.eligible += 1;
            match bin.kind {
                Kind::Existing => result.existing += 1,
                Kind::Future => {
                    result.future += 1;
                    if grace == 0 && bin.eta_ms > self.now && !d.recovery {
                        result.matched.insert(d.spec.id.clone(), bin.eta_ms);
                    }
                }
                Kind::New if self.config.limits.balance_wait_ms != 0 => result.new_requests.push(d),
                Kind::New => (),
            }
            bin.place(d, &mut snapshot, peak)?;
        }
        Ok(result)
    }
}

#[test]
fn exhausted_workers_count_toward_capacity_without_becoming_trial_candidates() {
    let mut view = crate::scaling::tests::input(3, 5);
    view.workers[0].free.cpu_millis = 0;
    view.workers[1].free.memory_bytes = 0;
    let inv = view.inventory(view.facts.operations.as_ref().unwrap());
    assert_eq!(inv.accepting, 3);
    assert_eq!(inv.bins.len(), 1);
    let plan = view.run().unwrap().plan;
    assert_eq!(plan.reason.unwrap().placed_existing, 4);
    assert_eq!(plan.delta, 1);
}
