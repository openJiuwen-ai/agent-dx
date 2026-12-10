//! Cached aggregation and private queries over each env's most recent interruption.
use super::*;
use crate::storage::{BusinessCounters, RecoveryState};
use adx_core::observation::{now_millis, InterruptionReason};

pub(super) struct BusinessSnapshot {
    pub counters: BusinessCounters,
    pub refreshed: std::time::Instant,
}

impl CoordinatorRpc {
    pub(super) fn business_metrics(
        &self,
        queued: (usize, Option<u64>, Option<u64>, usize),
        summary: &lifecycle::ObservationSummary,
    ) -> Result<String> {
        if self
            .0
            .business_fenced
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(Error::Conflict);
        }
        let snapshot = self
            .0
            .business
            .read()
            .map_err(|_| Error::Unavailable("business metrics cache unavailable".into()))?;
        let Some(snapshot) = snapshot.as_ref() else {
            return Err(Error::Unavailable(
                "business metrics not initialized".into(),
            ));
        };
        let c = &snapshot.counters;
        let history_known = u8::from(c.started_at_unix_millis != 0);
        let mut coverage = format!("# TYPE adx_observability_history_known gauge\nadx_observability_history_known {history_known}\n");
        if history_known == 1 {
            coverage.push_str(&format!("# TYPE adx_observability_started_timestamp_seconds gauge\nadx_observability_started_timestamp_seconds {}\n", c.started_at_unix_millis as f64 / 1000.0));
        }
        let mut output = coverage;
        output.push_str("# TYPE adx_environment_owned_creation_results_total counter\n");
        for (index, outcome) in ["success", "failure", "timeout"].iter().enumerate() {
            output.push_str(&format!(
                "adx_environment_owned_creation_results_total{{outcome=\"{outcome}\"}} {}\n",
                c.creations[index]
            ));
        }
        output.push_str("# TYPE adx_environment_interruptions_total counter\n");
        for (class_index, class) in ["runsc", "firecracker", "runc", "other"].iter().enumerate() {
            for (reason_index, reason) in InterruptionReason::ALL.iter().enumerate() {
                output.push_str(&format!("adx_environment_interruptions_total{{reason=\"{}\",runtime_class=\"{class}\"}} {}\n", reason.as_str(), c.interruptions[class_index][reason_index]));
            }
        }
        output.push_str(&format!("# TYPE adx_worker_incidents_total counter\nadx_worker_incidents_total{{reason=\"node_unreachable\"}} {}\n", c.worker_incidents));
        output.push_str("# TYPE adx_environment_recovery_results_total counter\n");
        for (index, result) in ["recovered", "unrecoverable", "closed_by_user"]
            .iter()
            .enumerate()
        {
            output.push_str(&format!(
                "adx_environment_recovery_results_total{{result=\"{result}\"}} {}\n",
                c.recoveries[index]
            ));
        }
        output.push_str(&format!("# TYPE adx_observability_snapshot_age_seconds gauge\nadx_observability_snapshot_age_seconds {}\n", snapshot.refreshed.elapsed().as_secs_f64()));
        let now = now_millis()?;
        output.push_str(&format!("# TYPE adx_observability_directory_updated_timestamp_seconds gauge\nadx_observability_directory_updated_timestamp_seconds {}\n", summary.updated as f64 / 1000.0));
        for name in [
            "adx_environment_creating",
            "adx_environment_create_oldest_wait_seconds",
            "adx_environment_create_wait_age_unknown",
            "adx_environment_create_wait_clock_skew",
        ] {
            output.push_str(&format!("# TYPE {name} gauge\n"));
        }
        for (name, count, oldest, newest, unknown) in [
            ("queued", queued.0, queued.1, queued.2, queued.3),
            (
                "starting",
                summary.starting,
                summary.oldest,
                summary.newest,
                summary.unknown_ages,
            ),
        ] {
            let skewed = newest.is_some_and(|v| v > now);
            output.push_str(&format!("adx_environment_creating{{state=\"{name}\"}} {count}\nadx_environment_create_wait_clock_skew{{state=\"{name}\"}} {}\n",u8::from(skewed)));
            if !skewed {
                output.push_str(&format!(
                    "adx_environment_create_wait_age_unknown{{state=\"{name}\"}} {unknown}\n"
                ));
            }
            if unknown == 0 && !skewed {
                output.push_str(&format!(
                    "adx_environment_create_oldest_wait_seconds{{state=\"{name}\"}} {}\n",
                    oldest.map_or(0, |v| now.saturating_sub(v)) as f64 / 1000.0
                ));
            }
        }
        output.push_str("# TYPE adx_environment_unrecovered gauge\n");
        for status in [
            RecoveryState::Waiting,
            RecoveryState::Recovering,
            RecoveryState::Unrecoverable,
        ] {
            let count = summary
                .unrecovered
                .get(status.as_str())
                .copied()
                .unwrap_or(0);
            output.push_str(&format!(
                "adx_environment_unrecovered{{state=\"{}\"}} {count}\n",
                status.as_str()
            ));
        }
        let unknown = summary.unknown_operations;
        output.push_str(&format!("# TYPE adx_environment_operation_unknown gauge\nadx_environment_operation_unknown {unknown}\n"));
        Ok(output)
    }

    /// Private monitoring interface; excludes specs, credentials and arbitrary runtime data.
    pub async fn interruption_details(&self, query: &str) -> Result<serde_json::Value> {
        let mut filters = BTreeMap::new();
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if value.len() > 2048 {
                return Err(Error::Invalid("observation filter too long".into()));
            }
            if ![
                "reason",
                "worker_id",
                "recovery_state",
                "incident_id",
                "since",
                "until",
                "cursor",
                "limit",
                "include_resolved",
                "operation_unknown",
            ]
            .contains(&key.as_ref())
                || filters
                    .insert(key.into_owned(), value.into_owned())
                    .is_some()
            {
                return Err(Error::Invalid(
                    "invalid or duplicate observation filter".into(),
                ));
            }
        }
        let number = |name: &str, default: u64| -> Result<u64> {
            filters.get(name).map_or(Ok(default), |value| {
                value
                    .parse()
                    .map_err(|_| Error::Invalid(format!("invalid {name}")))
            })
        };
        let limit = number("limit", 100)?;
        let since = number("since", 0)?;
        let until = number("until", u64::MAX)?;
        if limit == 0 || limit > 1000 || since > until {
            return Err(Error::Invalid(
                "invalid observation range or page size".into(),
            ));
        }
        if let Some(reason) = filters.get("reason") {
            InterruptionReason::parse(reason)?;
        }
        if let Some(status) = filters.get("recovery_state") {
            if ![
                "waiting",
                "recovering",
                "unrecoverable",
                "recovered",
                "closed_by_user",
            ]
            .contains(&status.as_str())
            {
                return Err(Error::Invalid("invalid recovery state".into()));
            }
        }
        let resolved = match filters.get("include_resolved").map(String::as_str) {
            None | Some("false") => false,
            Some("true") => true,
            _ => return Err(Error::Invalid("invalid include_resolved".into())),
        };
        let unknown_operations = match filters.get("operation_unknown").map(String::as_str) {
            None | Some("false") => false,
            Some("true") => true,
            _ => return Err(Error::Invalid("invalid operation_unknown".into())),
        };
        if unknown_operations
            && [
                "reason",
                "recovery_state",
                "incident_id",
                "since",
                "until",
                "include_resolved",
            ]
            .iter()
            .any(|key| filters.contains_key(*key))
        {
            return Err(Error::Invalid(
                "operation_unknown supports worker_id and pagination only".into(),
            ));
        }
        let lifecycle = &self.0.lifecycle;
        let recovery = lifecycle.recovery_view()?;
        super::metrics::verify_recovery(lifecycle, recovery.epoch, recovery.generation)?;
        if self
            .0
            .business_fenced
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(Error::Conflict);
        }
        let base = if unknown_operations {
            "unknown"
        } else if resolved || filters.contains_key("recovery_state") {
            "all"
        } else {
            "unresolved"
        };
        let mut choices = vec![(base.to_owned(), String::new())];
        for name in ["worker_id", "reason", "recovery_state", "incident_id"] {
            if let Some(value) = filters.get(name) {
                choices.push((
                    (if unknown_operations {
                        "unknown_worker"
                    } else {
                        name
                    })
                    .to_owned(),
                    value.clone(),
                ));
            }
        }
        let mut selections: Vec<_> = choices
            .into_iter()
            .map(|key| {
                let totals = lifecycle.environments.observation_totals(&key);
                (key, totals)
            })
            .collect();
        selections.sort_by_key(|(_, totals)| totals.0);
        let (mut shard, mut after, cursor_key): (usize, String, Option<(String, String)>) = filters
            .get("cursor")
            .map_or(Ok((0, String::new(), None)), |value| {
                serde_json::from_str::<(usize, String, (String, String))>(value)
                    .map(|(shard, after, key)| (shard, after, Some(key)))
                    .map_err(|_| Error::Invalid("invalid observation cursor".into()))
            })?;
        if shard >= 16 {
            return Err(Error::Invalid("invalid observation cursor".into()));
        }
        // Keep the chosen index across pages even if candidate sizes change.
        let (key, totals) = match cursor_key {
            Some(key) => selections
                .iter()
                .find(|selection| selection.0 == key)
                .ok_or_else(|| Error::Invalid("observation cursor filters changed".into()))?,
            None => &selections[0],
        };
        // One index provides exact totals only when no other predicate narrows it.
        let exact = (unknown_operations || base == "all" || key.0 == base)
            && filters
                .keys()
                .filter(|k| {
                    ["worker_id", "reason", "recovery_state", "incident_id"].contains(&k.as_str())
                })
                .count()
                <= usize::from(key.0 != base)
            && since == 0
            && until == u64::MAX;
        // At most 1024 candidates are copied/examined, including sparse queries.
        const SCAN_LIMIT: usize = 1024;
        let mut scanned = 0;
        let mut page = Vec::new();
        while shard < 16 && scanned < SCAN_LIMIT && page.len() < limit as usize {
            let batch = lifecycle.environments.observation_page(
                shard,
                key,
                &after,
                (SCAN_LIMIT - scanned).min(64),
            );
            if batch.is_empty() {
                shard += 1;
                after.clear();
                continue;
            }
            for detail in batch {
                scanned += 1;
                after = detail.id.clone();
                let matches = if unknown_operations {
                    detail.unknown && filters.get("worker_id").is_none_or(|w| w == &detail.worker)
                } else if let Some(last) = &detail.last {
                    let eq =
                        |name: &str, actual: &str| filters.get(name).is_none_or(|w| w == actual);
                    (resolved
                        || filters.contains_key("recovery_state")
                        || last.recovery_state.unresolved())
                        && eq("reason", last.evidence.reason.as_str())
                        && eq("worker_id", &last.evidence.worker_id)
                        && eq("recovery_state", last.recovery_state.as_str())
                        && eq("incident_id", last.incident_id.as_deref().unwrap_or(""))
                        && last.evidence.detected_at_unix_millis >= since
                        && last.evidence.detected_at_unix_millis <= until
                } else {
                    false
                };
                if matches {
                    page.push(detail);
                }
                if page.len() == limit as usize {
                    break;
                }
            }
        }
        let cursor = (shard < 16)
            .then(|| serde_json::to_string(&(shard, &after, key)))
            .transpose()
            .map_err(|_| Error::Unavailable("observation cursor encoding failed".into()))?;
        let items: Vec<_> = page.into_iter().map(|env| serde_json::json!({"environment_id":env.id,
            "current_worker_id":env.worker,"current_state":env.state,"last_interruption":env.last,"operation_intent":env.intent})).collect();
        super::metrics::verify_recovery(lifecycle, recovery.epoch, recovery.generation)?;
        Ok(
            serde_json::json!({"snapshot_at_unix_millis":now_millis()?, "directory_updated_at_unix_millis":lifecycle.environments.observation_updated(),
            "coordinator_epoch":recovery.epoch, "coverage":if unknown_operations {"current_env_operation_unknown"} else {"current_env_latest_interruption"},
            "pagination":"live_sharded_cursor", "scanned_candidates":scanned,"scan_limit":SCAN_LIMIT,
            "totals_exact":exact, "total_environments":exact.then_some(totals.0), "total_workers":exact.then_some(totals.1), "next_cursor":cursor,"items":items}),
        )
    }
}
