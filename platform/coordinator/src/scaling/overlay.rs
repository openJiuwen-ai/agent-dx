//! Only the scheduler bridge knows the shard index and wake mechanism.
use super::*;

/// None in legacy mode. Shadow observes queue changes, but never redirects a request.
#[derive(Default)]
pub(crate) struct Overlay {
    pub(crate) runtimes: Option<Arc<BTreeSet<String>>>,
    pub(crate) queue_revision: u64,
    // Created only for subscribed runtime classes. Dropping the scheduler
    // during recovery terminates subscriptions bound to the old queue.
    queues: BTreeMap<String, tokio::sync::watch::Sender<()>>,
    pub(crate) retry_at: Option<tokio::time::Instant>,
}

impl Scaling {
    pub(crate) fn managed_runtimes(&self) -> BTreeSet<String> {
        self.pools
            .values()
            .filter(|p| p.config.mode == Mode::Coordinator)
            .map(|p| p.config.runtime_class.clone())
            .collect()
    }
}

impl Overlay {
    pub(crate) fn managed(&self) -> bool {
        self.runtimes.as_ref().is_some_and(|r| !r.is_empty())
    }
    pub(crate) fn manages(&self, runtime: &str) -> bool {
        self.runtimes.as_ref().is_some_and(|r| r.contains(runtime))
    }
    pub(crate) fn subscribe(&mut self, runtime: String) -> tokio::sync::watch::Receiver<()> {
        self.queues
            .entry(runtime)
            .or_insert_with(|| tokio::sync::watch::channel(()).0)
            .subscribe()
    }
    #[inline]
    pub(crate) fn queue_changed(&mut self, runtime: &str) {
        if self.runtimes.is_some() {
            self.queue_revision += 1;
            if let Some(changes) = self.queues.get(runtime) {
                let _ = changes.send(());
            }
        }
    }
}

impl crate::Coordinator {
    // Every valid request needs positive CPU and memory. A repeated
    // heartbeat on an exhausted managed node cannot enable a placement.
    // Capacity changes and releases still wake pending shards directly.
    pub(crate) fn exhausted_managed_node(&self, id: &str) -> bool {
        self.scale_gate(id).is_some()
            && self
                .node_resources(id)
                .is_some_and(|(_, free)| free.cpu_millis == 0 || free.memory_bytes == 0)
    }

    pub(crate) fn demand_current(&self, demand: &planner::Demand) -> bool {
        let id = &demand.spec.id;
        let Some((index, _)) = self.requests.get(id) else {
            return false;
        };
        let shard = &self.shards[*index];
        shard.pending_request(id).is_some_and(|entry| {
            entry.enqueue_time_millis == demand.at
                && entry.spec == demand.spec
                && entry.recovery == demand.recovery
                && shard.exclusions(id) == demand.excluded
                && self.volume_placement.get(id) == demand.volumes.as_ref()
        })
    }

    // Preserve the ordinary and batched entry points for legacy and shadow.
    pub(crate) fn schedule_pending_round(
        &mut self,
        shard: usize,
        admissible: Option<&dyn Fn(&str) -> bool>,
        deadlines: &BTreeMap<String, QueueDeadline>,
    ) -> Result<crate::RoundOutcome> {
        if self.scaling.managed() {
            return self.run_round(shard, usize::MAX, admissible, Some(deadlines));
        }
        match admissible {
            Some(check) => self.schedule_batched_round(shard, check),
            None => self.schedule_round(shard),
        }
    }

    pub(crate) fn retry_hot_nodes(&mut self) {
        if self
            .scaling
            .retry_at
            .is_some_and(|t| t <= tokio::time::Instant::now())
        {
            self.scaling.retry_at = None;
            self.wake_pending(None);
        }
    }

    pub(crate) fn wait_or_transfer(
        &mut self,
        shard: usize,
        entry: crate::queue::Entry,
        at: tokio::time::Instant,
    ) -> adx_core::Result<()> {
        // Never ping-pong between two hot shards. Reservation is rechecked
        // by the receiving shard and transfer preserves the original ticket.
        if at > tokio::time::Instant::now() {
            let excluded = self.shards[shard].exclusions(&entry.spec.id);
            match self.best_candidate(&entry.spec, entry.recovery, &excluded, Some(shard)) {
                Ok(Some((node, target)))
                    if self
                        .scale_gate(&node)
                        .is_none_or(|g| !g.hot(entry.recovery)) =>
                {
                    return self.transfer(shard, target, entry, excluded);
                }
                Err(error) => {
                    self.shards[shard].defer(entry);
                    return Err(error);
                }
                _ => (),
            }
            self.defer_until(shard, entry, at);
        } else {
            self.shards[shard].defer(entry);
        }
        Ok(())
    }

    pub(super) fn defer_until(
        &mut self,
        shard: usize,
        entry: crate::queue::Entry,
        at: tokio::time::Instant,
    ) {
        self.scaling.retry_at = Some(self.scaling.retry_at.map_or(at, |prior| prior.min(at)));
        self.shards[shard].defer(entry);
    }

    pub(crate) fn scale_gate(&self, id: &str) -> Option<&Gate> {
        if !self.scaling.managed() {
            return None;
        }
        self.shards.get(*self.node_shards.get(id)?)?.gates.get(id)
    }
    pub(crate) fn set_scale_gate(&mut self, id: &str, gate: Option<Gate>) {
        let Some(&shard) = self.node_shards.get(id) else {
            return;
        };
        let prior = self.scale_gate(id);
        let was_open = prior.is_some_and(Gate::open);
        let delivery_changed = self.scaling.retry_at.is_some()
            && prior.and_then(|g| g.delivery.as_ref())
                != gate.as_ref().and_then(|g| g.delivery.as_ref());
        let cooled =
            prior.is_some_and(|g| g.hot(false)) && gate.as_ref().is_some_and(|g| !g.hot(false));
        match gate {
            Some(gate) => {
                self.shards[shard].gates.insert(id.into(), gate);
            }
            None => {
                self.shards[shard].gates.remove(id);
            }
        }
        if (!was_open || cooled) && self.scale_gate(id).is_some_and(Gate::open) {
            self.reconsider_node(id);
        } else if delivery_changed {
            // Recheck waiting tickets even when a slot fails without a new worker.
            self.wake_pending(None);
        }
    }
}
