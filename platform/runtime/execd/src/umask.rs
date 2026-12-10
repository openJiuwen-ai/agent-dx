// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in this repository for the complete license text.

//! File-creation mask for the sandbox workload.
//!
//! `runsc` starts the workload with a fixed 0022 mask. EXECD parents every
//! workload command, so the mask is configurable through [`ENV`]. Leaving it
//! unset preserves the earlier behavior. Restores must keep the checkpointed
//! mask, otherwise restored workload processes keep creating 0644/0755 entries
//! while the environment reports a stricter policy.

use std::ffi::OsStr;
use std::io;

/// Environment variable holding the octal mask applied to the sandbox workload.
pub const ENV: &str = "EXECD_UMASK";

/// Mask used when [`ENV`] is absent, matching the earlier `runsc` default.
pub const DEFAULT: u32 = 0o022;

/// Parses an octal mask no larger than `0777`, or selects [`DEFAULT`] when the
/// variable is absent. Non-UTF-8 and out-of-range values are configuration
/// errors rather than a silent fallback to a weaker mask.
pub fn parse(raw: Option<&OsStr>) -> Result<u32, String> {
    let Some(raw) = raw else {
        return Ok(DEFAULT);
    };
    let value = raw
        .to_str()
        .ok_or_else(|| format!("invalid {ENV}: {raw:?}"))?;
    u32::from_str_radix(value.trim(), 8)
        .ok()
        .filter(|mask| *mask <= 0o777)
        .ok_or_else(|| format!("invalid {ENV}: {value:?}"))
}

/// Reads the configured mask from the process environment.
pub fn from_env() -> Result<u32, String> {
    parse(std::env::var_os(ENV).as_deref())
}

/// Applies a mask to the calling process and its future children.
pub fn apply(mask: u32) {
    // SAFETY: umask only changes the file-creation mask of the calling process.
    unsafe { libc::umask(mask as libc::mode_t) };
}

/// Rejects a restore that would keep a mask different from the configured one.
///
/// The checkpointed process environment carries the mask that was effective
/// when the checkpoint was taken; restored processes keep that process state.
/// `gVisor` does not expose the mask through `/proc`, so the saved environment
/// is the portable source of truth. Failing the restore keeps the environment
/// from reporting a policy that the restored workload does not use.
pub fn validate_restore(saved: Option<&OsStr>, configured: Option<&OsStr>) -> io::Result<()> {
    let saved = parse(saved).map_err(io::Error::other)?;
    let configured = parse(configured).map_err(io::Error::other)?;
    check(configured, saved).map_err(io::Error::other)
}

fn check(configured: u32, restored: u32) -> Result<(), String> {
    if configured == restored {
        return Ok(());
    }
    Err(format!(
        "restore cannot change {ENV} from {restored:04o} to {configured:04o}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_mask_uses_default() {
        assert_eq!(parse(None), Ok(DEFAULT));
    }

    #[test]
    fn parses_octal_masks() {
        assert_eq!(parse(Some(OsStr::new("0077"))), Ok(0o077));
        assert_eq!(parse(Some(OsStr::new(" 750 "))), Ok(0o750));
        assert_eq!(parse(Some(OsStr::new("22"))), Ok(0o022));
        assert_eq!(parse(Some(OsStr::new("0"))), Ok(0));
    }

    #[test]
    fn rejects_non_octal_or_out_of_range_masks() {
        for value in ["888", "1000", "7777", "rwx", ""] {
            assert!(parse(Some(OsStr::new(value))).is_err(), "{value}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn rejects_non_utf8_mask() {
        use std::os::unix::ffi::OsStrExt;
        assert!(parse(Some(OsStr::from_bytes(&[0xff]))).is_err());
    }

    #[test]
    fn restore_requires_the_checkpointed_mask() {
        let mask = |value| Some(OsStr::new(value));
        assert!(validate_restore(mask("0077"), mask("0077")).is_ok());
        assert!(validate_restore(mask("0022"), mask("0022")).is_ok());
        assert!(validate_restore(None, mask("0077")).is_err());
        assert!(validate_restore(mask("0077"), None).is_err());
    }
}
