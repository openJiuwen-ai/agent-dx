//! Trusted operator estimates for the work that follows one model response.
use adx_core::{admission::Startup, Error, Result};
use std::collections::BTreeMap;

/// The fallback also covers unclassified calls and older forecast producers.
pub struct ReturnProfiles {
    pub(super) fallback: Startup,
    pub(super) tools: BTreeMap<String, Startup>,
}

impl ReturnProfiles {
    pub fn uniform(fallback: Startup) -> Self {
        Self {
            fallback,
            tools: BTreeMap::new(),
        }
    }

    /// Parse an optional, bounded list of tool=milliCPU:MiB entries.
    /// Reject the entire list on duplicate classes or malformed resources.
    pub fn parse(fallback: Startup, value: &str) -> Result<Self> {
        let mut profiles = Self::uniform(fallback);
        if value.is_empty() {
            return Ok(profiles);
        }
        let invalid = || Error::Invalid("invalid ADX_RETURN_TOOL_FOOTPRINTS".into());
        if value.len() > 8192 {
            return Err(invalid());
        }
        for part in value.split(',') {
            let (class, pair) = part.split_once('=').ok_or_else(invalid)?;
            if profiles.tools.len() >= 64
                || class.len() > 48
                || !class.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
                || !class.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_')
                })
                || !pair.bytes().all(|b| b.is_ascii_digit() || b == b':')
            {
                return Err(invalid());
            }
            let peak = Startup::parse(pair).map_err(|_| invalid())?;
            if profiles.tools.insert(class.into(), peak).is_some() {
                return Err(invalid());
            }
        }
        Ok(profiles)
    }

    /// Load once, before polling. Invalid overrides never invalidate the fallback.
    pub fn configured(fallback: Startup) -> Result<Self> {
        match std::env::var("ADX_RETURN_TOOL_FOOTPRINTS") {
            Ok(v) => Self::parse(fallback, &v),
            Err(std::env::VarError::NotPresent) => Ok(Self::uniform(fallback)),
            Err(_) => Err(Error::Invalid("invalid ADX_RETURN_TOOL_FOOTPRINTS".into())),
        }
    }
}

/// Snapshot counts after identity checks, deduplication and live-ledger validation.
#[derive(Default, Clone, Copy, Debug)]
pub struct ReturnCounts {
    pub accepted: usize,
    pub profiled: usize,
}
