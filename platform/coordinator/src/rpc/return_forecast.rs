use super::{CoordinatorRpc, State};
use crate::forecast::{ReturnFeed, ReturnProfiles};
use adx_core::admission::Startup;
use std::time::Duration;

impl CoordinatorRpc {
    /// Runs only under primary supervision. Dropping the loop cancels polling.
    pub async fn track_return_forecasts(&self) {
        let feed = match ReturnFeed::configured() {
            Ok(Some(feed)) => feed,
            Ok(None) => return std::future::pending().await,
            Err(_) => {
                adx_observability::warn!("invalid return feed, using measured admission");
                return std::future::pending().await;
            }
        };
        let Some(profile) = std::env::var("ADX_RETURN_FOOTPRINT")
            .ok()
            .and_then(|v| Startup::parse(&v).ok())
        else {
            adx_observability::warn!("invalid ADX_RETURN_FOOTPRINT, using measured admission");
            return std::future::pending().await;
        };
        let profiles = ReturnProfiles::configured(profile).unwrap_or_else(|_| {
            adx_observability::warn!("invalid ADX_RETURN_TOOL_FOOTPRINTS, using common footprint");
            ReturnProfiles::uniform(profile)
        });
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut failed = false;
        loop {
            interval.tick().await;
            let Ok(snapshot) = feed.read().await else {
                self.0
                    .state
                    .lock()
                    .await
                    .scheduler
                    .clear_predictive_returns();
                if !failed {
                    adx_observability::warn!("forecast unavailable; retaining measured admission");
                }
                failed = true;
                continue;
            };
            failed = false;
            let mut state = self.0.state.lock().await;
            if state.needs_recovery {
                state.scheduler.clear_predictive_returns();
                continue;
            }
            let Ok(now) = adx_core::observation::now_millis() else {
                state.scheduler.clear_predictive_returns();
                continue;
            };
            let State {
                scheduler,
                nodes,
                specs,
                ..
            } = &mut *state;
            scheduler.observe_profiled_returns(snapshot, &profiles, now, specs, |node, id| {
                nodes
                    .get(node)
                    .and_then(|n| n.session.as_ref())
                    .is_some_and(|s| s.routable && s.id == id)
            });
        }
    }
}
