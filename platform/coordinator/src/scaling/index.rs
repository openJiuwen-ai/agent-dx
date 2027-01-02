//! Derived from one validated, complete frame. Never transfer positions to another frame.
use super::*;
use pb::DeliveryState;

#[derive(Default)]
pub(super) struct Index {
    members: BTreeMap<String, usize>,
    // Sorted by ETA. A newly ready instance is filtered against Pool::ready.
    pending: Vec<(u64, usize, usize)>,
    pub(super) deliveries: BTreeMap<String, balance::Delivery>,
}

impl Index {
    pub(super) fn build(frame: &CloudUpdate, balance: bool, ready: &mut BTreeSet<String>) -> Self {
        let mut index = Self::default();
        let mut nodes = BTreeMap::new();
        let mut bound = BTreeSet::new();
        for (pos, m) in frame.members.iter().enumerate() {
            if let Some(id) = &m.identity {
                index.members.insert(id.node_id.clone(), pos);
                nodes.insert(&id.instance_id, &id.node_id);
            }
        }
        let Some(ops) = &frame.operations else {
            return index;
        };
        for (oi, op) in ops.up.iter().enumerate() {
            if !op.cloud_confirmed || op.cloud_rejected {
                continue;
            }
            for (si, s) in op.slots.iter().enumerate() {
                if !s.instance_id.is_empty() {
                    bound.insert(&s.instance_id);
                }
                if !s.ever_ready
                    && !ready.contains(&s.instance_id)
                    && matches!(
                        s.state(),
                        DeliveryState::ConfirmedFuture | DeliveryState::Bound
                    )
                {
                    index.pending.push((s.eta_ms, oi, si));
                }
            }
            if balance {
                balance::Delivery::index(op, oi, &nodes, &mut index.deliveries);
            }
        }
        ready.retain(|i| nodes.contains_key(i) || bound.contains(i));
        index.pending.sort_unstable();
        index
    }
}

impl Pool {
    pub(crate) fn member(&self, node: &str) -> Option<&pb::CloudMember> {
        self.facts
            .as_ref()?
            .members
            .get(*self.index.members.get(node)?)
    }
    pub(crate) fn eta(&self, now: u64) -> u64 {
        let Some(ops) = self
            .current(now)
            .filter(|f| cloud::verified(f) && !f.dry_run)
            .and_then(|f| f.operations.as_ref())
        else {
            return 0;
        };
        let pending = &self.index.pending;
        let start = pending.partition_point(|(eta, _, _)| *eta <= now);
        for &(eta, oi, si) in &pending[start..] {
            if eta - now > self.config.limits.max_wait_seconds * 1000 {
                break;
            }
            let op = &ops.up[oi];
            if now.saturating_sub(op.cloud_intent_at_ms) < 1_800_000
                && !self.ready.contains(&op.slots[si].instance_id)
            {
                return eta;
            }
        }
        0
    }
}
