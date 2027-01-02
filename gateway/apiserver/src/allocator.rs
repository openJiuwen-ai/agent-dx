//! Allocator setup for the API process and its embedded Ingress.
/// Enable one jemalloc background thread on GNU/Linux; other builds are unchanged.
///
/// Call once after logging setup, with jemalloc installed as the global allocator.
/// A configuration failure permits continued startup only with background
/// threads confirmed safely disabled; foreground decay then requires allocations.
/// Unknown state, failed rollback or `_RJEM_MALLOC_CONF` pre-enablement returns
/// an error and must stop startup.
pub fn initialize() -> std::io::Result<()> {
    #[cfg(all(
        feature = "apiserver-jemalloc",
        target_os = "linux",
        target_env = "gnu"
    ))]
    {
        use tikv_jemalloc_ctl::{background_thread, max_background_threads};
        if let Some(error) = initialize_with(
            || background_thread::read().map_err(std::io::Error::other),
            || max_background_threads::write(1).map_err(std::io::Error::other),
            |enabled| background_thread::write(enabled).map_err(std::io::Error::other),
        )? {
            adx_observability::warn!(
                %error,
                "jemalloc background reclamation unavailable; continuing with foreground decay"
            );
        }
    }
    Ok(())
}

#[cfg(any(
    test,
    all(
        feature = "apiserver-jemalloc",
        target_os = "linux",
        target_env = "gnu"
    )
))]
// None means enabled; Some(error) means confirmed safe foreground fallback.
fn initialize_with(
    mut read_enabled: impl FnMut() -> std::io::Result<bool>,
    set_limit_one: impl FnOnce() -> std::io::Result<()>,
    mut set_enabled: impl FnMut(bool) -> std::io::Result<()>,
) -> std::io::Result<Option<std::io::Error>> {
    if read_enabled()? {
        return Err(std::io::Error::other(
            "jemalloc background threads were enabled before initialization",
        ));
    }
    // A single slot avoids partially initialized later slots if thread
    // creation fails; jemalloc assigns every arena to this one thread.
    if let Err(error) = set_limit_one() {
        if read_enabled()? {
            return Err(std::io::Error::other(
                "jemalloc background threads are enabled after thread-limit failure",
            ));
        }
        return Ok(Some(error));
    }
    if let Err(error) = set_enabled(true) {
        // Enabling can set the flag before pthread creation fails. Disable
        // exactly once: a failed disable may leave cleanup incomplete.
        set_enabled(false).map_err(|rollback| {
            std::io::Error::other(format!(
                "jemalloc background-thread enable failed ({error}); disable failed: {rollback}"
            ))
        })?;
        if read_enabled()? {
            return Err(std::io::Error::other(
                "jemalloc background threads remain enabled after rollback",
            ));
        }
        return Ok(Some(error));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Fault {
        Success,
        InitialRead,
        PreEnabled,
        Limit,
        LimitRead,
        LimitEnabled,
        Enable,
        Disable,
        RollbackRead,
        RollbackEnabled,
    }

    #[test]
    fn initialization_policy_preserves_safe_states_and_call_order() {
        use Fault::*;
        let start = &["read", "limit-one", "enable"][..];
        let disable = &["read", "limit-one", "enable", "disable"][..];
        let rollback = &["read", "limit-one", "enable", "disable", "read"][..];
        let limit = &["read", "limit-one", "read"][..];
        for (fault, expected, sequence, state) in [
            (Success, Ok(None), start, (true, true)),
            (InitialRead, Err("read"), &["read"][..], (false, false)),
            (PreEnabled, Err("before"), &["read"][..], (true, false)),
            (Limit, Ok(Some("limit")), limit, (false, false)),
            (LimitRead, Err("read"), limit, (false, false)),
            (LimitEnabled, Err("after"), limit, (true, false)),
            (Enable, Ok(Some("enable")), rollback, (false, true)),
            (Disable, Err("disable"), disable, (false, true)),
            (RollbackRead, Err("read"), rollback, (false, true)),
            (RollbackEnabled, Err("remain"), rollback, (true, true)),
        ] {
            let enabled = Cell::new(fault == PreEnabled);
            let limited = Cell::new(false);
            let calls = RefCell::new(Vec::new());
            let result = initialize_with(
                || {
                    let initial = calls.borrow().is_empty();
                    calls.borrow_mut().push("read");
                    if fault == InitialRead
                        || (!initial && matches!(fault, LimitRead | RollbackRead))
                    {
                        Err(std::io::Error::other("read"))
                    } else {
                        Ok(enabled.get())
                    }
                },
                || {
                    calls.borrow_mut().push("limit-one");
                    assert!(!enabled.get());
                    if matches!(fault, Limit | LimitRead | LimitEnabled) {
                        enabled.set(fault == LimitEnabled);
                        Err(std::io::Error::other("limit"))
                    } else {
                        limited.set(true);
                        Ok(())
                    }
                },
                |enable| {
                    calls
                        .borrow_mut()
                        .push(if enable { "enable" } else { "disable" });
                    assert!(limited.get());
                    if enable {
                        // Model jemalloc setting the flag before thread creation fails.
                        enabled.set(true);
                        if fault != Success {
                            return Err(std::io::Error::other("enable"));
                        }
                    } else {
                        assert!(enabled.get(), "failed enable must have changed state");
                        enabled.set(fault == RollbackEnabled);
                        if fault == Disable {
                            return Err(std::io::Error::other("disable"));
                        }
                    }
                    Ok(())
                },
            );
            match (result, expected) {
                (Ok(None), Ok(None)) => {}
                (Ok(Some(error)), Ok(Some(message))) => {
                    assert_eq!(error.to_string(), message);
                }
                (Err(error), Err(message)) => assert!(error.to_string().contains(message)),
                other => panic!("unexpected {fault:?} outcome: {other:?}"),
            }
            assert_eq!(*calls.borrow(), sequence, "{fault:?}");
            assert_eq!((enabled.get(), limited.get()), state, "{fault:?}");
        }
    }
}
