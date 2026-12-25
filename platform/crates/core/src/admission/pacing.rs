use crate::{Error, Resources, Result};

/// Operator setting for new demand-based starts. Existing grants never spend credits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Pacing {
    #[default]
    Off,
    Progressive,
    Predictive,
}

impl Pacing {
    /// Reject misspelled settings at startup.
    pub fn configured() -> Result<Self> {
        match std::env::var("ADX_ADMISSION_PACING").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("progressive") => Ok(Self::Progressive),
            Ok("predictive") => Ok(Self::Predictive),
            _ => Err(Error::Invalid(
                "measured admission requires progressive or predictive pacing".into(),
            )),
        }
    }
}

/// Three views of a single observation, for admission and decision tracing.
#[derive(Clone, Copy, Debug)]
pub struct StartBudget {
    pub measured: Resources,
    pub paced: Resources,
    pub admitted: Resources,
}

// One start costs one million units. A rate in milli-starts/s times elapsed
// milliseconds produces this unit without floating point or a background timer.
const START: u64 = 1_000_000;

#[derive(Debug, Default)]
pub(crate) struct Pacer {
    pub mode: Pacing,
    last_ms: Option<u64>,
    credit: u64,
}

impl Pacer {
    pub fn observe(&mut self, cores_milli: u64, load: &super::Load) {
        if self.mode == Pacing::Off {
            return;
        }
        let stamp = load.stamp_ms;
        let last = self.last_ms.replace(stamp);
        if load.blocked || load.stale() {
            self.credit = 0;
            return;
        }
        let Some(last) = last else {
            self.credit = START;
            return;
        };
        if stamp <= last {
            return;
        }
        // Without CPU PSI, track spare cores instead of interpreting the
        // missing signal as zero pressure. At most one start per sample.
        // Capacity, memory and stale-data checks remain independent gates.
        let rate = match (self.mode, load.soft_cpu_psi_bps) {
            (Pacing::Progressive, None) => {
                cores_milli.saturating_sub(load.cpu_millis).clamp(250, 6000)
            }
            (_, psi) => {
                let base = (cores_milli / 3).clamp(1000, 10_000);
                let psi = u64::from(psi.unwrap_or_default().min(10_000));
                (base * START / (START + psi * psi)).max(250)
            }
        };
        let refill = rate * (stamp - last).min(250);
        // Preserve the fractional remainder on crossing the threshold, never
        // accumulate a burst or issue two starts against the same sample.
        if self.credit < START {
            self.credit = (self.credit + refill).min(2 * START - 1);
        } else {
            self.credit = START;
        }
    }

    pub fn ready(&self) -> bool {
        self.mode == Pacing::Off || self.credit >= START
    }

    pub fn spend(&mut self) {
        self.credit = self.credit.saturating_sub(START);
    }
}
