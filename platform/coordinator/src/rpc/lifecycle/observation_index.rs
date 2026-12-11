//! Commit-driven summaries partitioned by node, and detail indexes by object.
//! Readers copy bounded pages before filtering or encoding, without holding State.
use super::*;
use crate::storage::{CreationResult, InterruptionSummary};
use adx_core::observation::OperationIntent;

#[derive(Clone)]
pub(in crate::rpc) struct Detail {
    pub id: String,
    pub worker: String,
    pub state: Option<String>,
    pub last: Option<InterruptionSummary>,
    pub intent: Option<OperationIntent>,
    pub unknown: bool,
}
impl Detail {
    fn new(env: &StoredEnvironment) -> Self {
        let intent = env
            .result
            .as_ref()
            .and_then(|r| r.observation.as_ref()?.intent);
        Self {
            id: env.spec.id.clone(),
            worker: env.assignment.node_id.clone(),
            state: env.result.as_ref().map(|r| format!("{:?}", r.state)),
            last: env.last_interruption.clone(),
            intent,
            unknown: operation_unknown(env),
        }
    }
    fn keys(&self) -> Vec<(String, String)> {
        let mut keys = Vec::new();
        if let Some(last) = &self.last {
            for (name, value) in [
                ("all", ""),
                ("worker_id", last.evidence.worker_id.as_str()),
                ("reason", last.evidence.reason.as_str()),
                ("recovery_state", last.recovery_state.as_str()),
                ("incident_id", last.incident_id.as_deref().unwrap_or("")),
            ] {
                keys.push((name.into(), value.into()));
            }
            if last.recovery_state.unresolved() {
                keys.push(("unresolved".into(), "".into()));
            }
        }
        if self.unknown {
            keys.push(("unknown".into(), "".into()));
            keys.push(("unknown_worker".into(), self.worker.clone()));
        }
        keys
    }
    fn affected_worker(&self, key: &str) -> &str {
        if key.starts_with("unknown") {
            &self.worker
        } else {
            self.last
                .as_ref()
                .map_or(&self.worker, |last| &last.evidence.worker_id)
        }
    }
}
#[derive(Default)]
struct Selection {
    ids: BTreeSet<String>,
    workers: BTreeMap<String, usize>,
}
#[derive(Default, Clone)]
pub(in crate::rpc) struct Summary {
    pub states: BTreeMap<(usize, String, String), u64>,
    pub starting: usize,
    pub unknown_ages: usize,
    pub oldest: Option<u64>,
    pub newest: Option<u64>,
    pub unrecovered: BTreeMap<String, usize>,
    pub unknown_operations: usize,
    pub updated: u64,
}
#[derive(Default)]
struct View {
    details: BTreeMap<String, Arc<Detail>>,
    indexes: BTreeMap<(String, String), Selection>,
}
#[derive(Default)]
struct SummaryView {
    summary: Summary,
    starts: BTreeSet<(u64, String)>,
}
fn operation_unknown(env: &StoredEnvironment) -> bool {
    env.invalidated
        && env
            .result
            .as_ref()
            .is_some_and(|r| r.observation.as_ref().is_some_and(|o| o.intent.is_some()))
}
impl SummaryView {
    fn apply(&mut self, env: &StoredEnvironment, add: bool) {
        let view = self;
        let name = if env.invalidated {
            "Invalidated".into()
        } else if env.recovery.as_ref().is_some_and(|r| r.pending) {
            "Recovering".into()
        } else {
            env.result
                .as_ref()
                .map_or("Reserved".into(), |r| format!("{:?}", r.state))
        };
        let key = (
            env.assignment.shard_id,
            env.assignment.node_id.clone(),
            name,
        );
        if add {
            *view.summary.states.entry(key).or_default() += 1;
        } else if let Some(count) = view.summary.states.get_mut(&key) {
            *count -= 1;
            if *count == 0 {
                view.summary.states.remove(&key);
            }
        }
        if !env.invalidated
            && env.creation.as_ref().map_or_else(
                || env.result.is_none(),
                |c| c.result == CreationResult::Unsettled,
            )
        {
            let time = env
                .creation
                .as_ref()
                .map_or(0, |c| c.started_at_unix_millis);
            if add {
                view.summary.starting += 1;
                view.starts.insert((time, env.spec.id.clone()));
            } else {
                view.summary.starting -= 1;
                view.starts.remove(&(time, env.spec.id.clone()));
            }
            if time == 0 {
                if add {
                    view.summary.unknown_ages += 1
                } else {
                    view.summary.unknown_ages -= 1
                }
            }
        }
        if let Some(last) = &env.last_interruption {
            let count = view
                .summary
                .unrecovered
                .entry(last.recovery_state.as_str().into())
                .or_default();
            if add {
                *count += 1
            } else {
                *count -= 1
            }
        }
        if operation_unknown(env) {
            if add {
                view.summary.unknown_operations += 1
            } else {
                view.summary.unknown_operations -= 1
            }
        }
        view.summary.oldest = view.starts.first().map(|item| item.0);
        view.summary.newest = view.starts.last().map(|item| item.0);
        view.summary.updated = adx_core::observation::now_millis().unwrap_or(view.summary.updated);
    }
}

#[derive(Default)]
pub(super) struct Observations {
    hash: RandomState,
    // A node's state counters occur in exactly one summary shard, not once
    // per object shard. Scrapers therefore copy O(nodes * states), not SHARDS
    // copies of those labels. The detail indexes remain partitioned by object.
    summaries: [RwLock<SummaryView>; SHARDS],
    shards: [RwLock<View>; SHARDS],
}
impl Observations {
    fn summary_shard(&self, env: &StoredEnvironment) -> usize {
        (self.hash.hash_one(&env.assignment.node_id) % SHARDS as u64) as usize
    }
    pub(super) fn publish(
        &self,
        shard: usize,
        old: Option<&StoredEnvironment>,
        new: Option<&StoredEnvironment>,
    ) {
        let old_shard = old.map(|env| self.summary_shard(env));
        let new_shard = new.map(|env| self.summary_shard(env));
        match (old_shard, new_shard) {
            (Some(a), Some(b)) if a != b => {
                // Node moves take the two affected summary locks in order.
                let mut first = write(&self.summaries[a.min(b)]);
                let mut second = write(&self.summaries[a.max(b)]);
                let (previous, next) = if a < b {
                    (&mut first, &mut second)
                } else {
                    (&mut second, &mut first)
                };
                if let Some(env) = old {
                    previous.apply(env, false);
                }
                if let Some(env) = new {
                    next.apply(env, true);
                }
            }
            (Some(index), _) | (_, Some(index)) => {
                let mut view = write(&self.summaries[index]);
                if let Some(env) = old {
                    view.apply(env, false);
                }
                if let Some(env) = new {
                    view.apply(env, true);
                }
            }
            (None, None) => (),
        }
        let detail = |env: Option<&StoredEnvironment>| {
            env.filter(|env| env.last_interruption.is_some() || operation_unknown(env))
                .map(Detail::new)
        };
        let old = detail(old);
        let new = detail(new);
        if old.is_none() && new.is_none() {
            return;
        }
        let mut view = write(&self.shards[shard]);
        for (detail, add) in [(old, false), (new, true)] {
            let Some(detail) = detail else { continue };
            for key in detail.keys() {
                let selection = view.indexes.entry(key.clone()).or_default();
                let worker = detail.affected_worker(&key.0).to_owned();
                if add {
                    selection.ids.insert(detail.id.clone());
                    *selection.workers.entry(worker).or_default() += 1;
                } else {
                    selection.ids.remove(&detail.id);
                    if let Some(count) = selection.workers.get_mut(&worker) {
                        *count -= 1;
                        if *count == 0 {
                            selection.workers.remove(&worker);
                        }
                    }
                    if selection.ids.is_empty() {
                        view.indexes.remove(&key);
                    }
                }
            }
            if add && (detail.unknown || detail.last.is_some()) {
                view.details.insert(detail.id.clone(), Arc::new(detail));
            } else {
                view.details.remove(&detail.id);
            }
        }
    }
    pub(in crate::rpc) fn updated(&self) -> u64 {
        self.summaries
            .iter()
            .map(|shard| read(shard).summary.updated)
            .max()
            .unwrap_or(0)
    }

    pub(in crate::rpc) fn summary(&self) -> Summary {
        let mut total = Summary::default();
        for shard in &self.summaries {
            // Copy only this shard's maintained aggregate. Merge and destroy
            // temporary keys after releasing the publication lock.
            let s = read(shard).summary.clone();
            for (key, value) in s.states {
                *total.states.entry(key).or_default() += value;
            }
            for (key, value) in s.unrecovered {
                *total.unrecovered.entry(key).or_default() += value;
            }
            total.starting += s.starting;
            total.unknown_ages += s.unknown_ages;
            total.unknown_operations += s.unknown_operations;
            total.oldest = total.oldest.into_iter().chain(s.oldest).min();
            total.newest = total.newest.into_iter().chain(s.newest).max();
            total.updated = total.updated.max(s.updated);
        }
        total
    }
    pub(in crate::rpc) fn totals(&self, key: &(String, String)) -> (usize, usize) {
        let mut count = 0;
        let mut workers = BTreeSet::new();
        for shard in &self.shards {
            let view = read(shard);
            if let Some(index) = view.indexes.get(key) {
                count += index.ids.len();
                workers.extend(index.workers.keys().cloned());
            }
        }
        (count, workers.len())
    }
    pub(in crate::rpc) fn page(
        &self,
        shard: usize,
        key: &(String, String),
        after: &str,
        budget: usize,
    ) -> Vec<Arc<Detail>> {
        use std::ops::Bound::{Excluded, Unbounded};
        let view = read(&self.shards[shard]);
        view.indexes
            .get(key)
            .into_iter()
            .flat_map(|index| index.ids.range::<str, _>((Excluded(after), Unbounded)))
            .take(budget)
            .filter_map(|id| view.details.get(id).cloned())
            .collect()
    }
}
impl EnvironmentCatalog {
    pub(in crate::rpc) fn observation_updated(&self) -> u64 {
        read(&self.directory).observations.updated()
    }
    pub(in crate::rpc) fn observation_summary(&self) -> Summary {
        read(&self.directory).observations.summary()
    }
    pub(in crate::rpc) fn observation_totals(&self, key: &(String, String)) -> (usize, usize) {
        read(&self.directory).observations.totals(key)
    }
    pub(in crate::rpc) fn observation_page(
        &self,
        shard: usize,
        key: &(String, String),
        after: &str,
        budget: usize,
    ) -> Vec<Arc<Detail>> {
        read(&self.directory)
            .observations
            .page(shard, key, after, budget)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn environment(id: &str, worker: &str, start: u64) -> StoredEnvironment {
        serde_json::from_value(serde_json::json!({
            "spec":{"id":id,"tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
                "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}},
            "assignment":{"environment_id":id,"node_id":worker,"shard_id":0,"generation":1,"devices":[]},
            "creation_generation":1,"creation":{"request_id":"request","result":"unsettled","reason":null,"settled_at_unix_millis":null,"started_at_unix_millis":start},"result":null
        })).unwrap()
    }
    #[test]
    fn summary_tracks_oldest_deletion_moves_duplicates_and_rebuild() {
        let catalog = EnvironmentCatalog::default();
        catalog.insert("a".into(), environment("a", "old", 10));
        catalog.insert("b".into(), environment("b", "old", 20));
        catalog.insert("unknown".into(), environment("unknown", "old", 0));
        assert_eq!(catalog.observation_summary().starting, 3);
        assert_eq!(catalog.observation_summary().unknown_ages, 1);
        catalog.remove("unknown");
        assert_eq!(catalog.observation_summary().oldest, Some(10));
        catalog.insert("a".into(), environment("a", "new", 30));
        catalog.insert("a".into(), environment("a", "new", 30));
        let summary = catalog.observation_summary();
        assert_eq!(summary.starting, 2);
        assert_eq!(summary.oldest, Some(20));
        assert_eq!(summary.states[&(0, "old".into(), "Reserved".into())], 1);
        assert_eq!(summary.states[&(0, "new".into(), "Reserved".into())], 1);
        catalog.remove("b");
        assert_eq!(catalog.observation_summary().oldest, Some(30));
        catalog.replace(BTreeMap::new());
        assert_eq!(catalog.observation_summary().starting, 0);
        assert_eq!(catalog.observation_summary().oldest, None);
    }
    #[test]
    fn node_summary_labels_are_stored_once_across_object_shards() {
        let catalog = EnvironmentCatalog::default();
        for i in 0..10000 {
            let id = format!("env-{i:05}");
            catalog.insert(
                id.clone(),
                environment(&id, &format!("worker-{}", i % 100), 20),
            );
        }
        let directory = read(&catalog.directory);
        let rows: usize = directory
            .observations
            .summaries
            .iter()
            .map(|view| read(view).summary.states.len())
            .sum();
        assert_eq!(
            rows, 100,
            "a node label must not be copied into every object shard"
        );
        drop(directory);
        assert_eq!(catalog.observation_summary().states.len(), 100);
        assert_eq!(catalog.observation_summary().starting, 10000);
    }
}
