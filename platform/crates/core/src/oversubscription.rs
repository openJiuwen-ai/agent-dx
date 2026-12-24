use serde::{Deserialize, Serialize};

/// Deployment-owned ratios for new Environment scheduling reservations.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Oversubscription {
    pub cpu: f64,
    pub memory: f64,
    pub disk: f64,
}
impl PartialEq for Oversubscription {
    fn eq(&self, other: &Self) -> bool {
        [self.cpu, self.memory, self.disk].map(f64::to_bits)
            == [other.cpu, other.memory, other.disk].map(f64::to_bits)
    }
}

impl Eq for Oversubscription {}

impl Default for Oversubscription {
    fn default() -> Self {
        Self {
            cpu: 1.0,
            memory: 1.0,
            disk: 1.0,
        }
    }
}
impl Oversubscription {
    pub fn validate(&self) -> Result<(), &'static str> {
        if [self.cpu, self.memory, self.disk]
            .iter()
            .any(|ratio| !ratio.is_finite() || *ratio < 1.0)
        {
            return Err("oversubscription ratios must be finite and at least 1");
        }
        Ok(())
    }

    /// Round up in the control-plane base unit; a positive limit reserves at least one unit.
    pub fn request(limit: u64, ratio: f64) -> u64 {
        if ratio == 1.0 || limit == 0 {
            return limit;
        }
        if ratio >= u64::MAX as f64 {
            return 1;
        }
        // Configuration validation guarantees a finite ratio >= 1. Convert its
        // round-trip decimal representation to a fraction, so e.g. 1260 / 1.4
        // is exactly 900 rather than a floating-point value just above 900.
        let decimal = ratio.to_string();
        let scale = decimal
            .split_once('.')
            .map_or(0, |(_, digits)| digits.len());
        let denominator = 10_u128.pow(scale as u32);
        let numerator = decimal
            .bytes()
            .filter(|digit| *digit != b'.')
            .fold(0_u128, |value, digit| value * 10 + u128::from(digit - b'0'));
        // For 1 < ratio < 2^64, Display uses decimal digits with at most 16
        // fractional places. Thus limit * denominator fits u128, and the
        // ceiling is in 1..=limit, so its conversion back to u64 is exact.
        (u128::from(limit) * denominator).div_ceil(numerator) as u64
    }
}
