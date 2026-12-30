//! In-sandbox lifecycle hooks. Hooks bypass business activity accounting and
//! never run through a shell.
use super::entrypoint;
use adx_core::lifecycle::LifecycleHook;
use std::{os::unix::process::CommandExt, process::Stdio, time::Duration};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HookExecution {
    pub started: bool,
    pub skipped: bool,
    pub timed_out: bool,
    pub success: bool,
    pub exit_code: Option<i32>,
}
impl HookExecution {
    pub fn result(&self) -> &'static str {
        if self.skipped {
            "skipped"
        } else if !self.started {
            "spawn_failed"
        } else if self.timed_out {
            "timeout"
        } else if self.success {
            "success"
        } else {
            "nonzero"
        }
    }
    pub(crate) fn spawn_failed() -> Self {
        Self {
            started: false,
            skipped: false,
            timed_out: false,
            success: false,
            exit_code: None,
        }
    }
    pub fn failed() -> Self {
        Self::spawn_failed()
    }
    pub fn skipped_budget() -> Self {
        Self {
            started: false,
            skipped: true,
            timed_out: false,
            success: false,
            exit_code: None,
        }
    }
}

struct ProcessGroup {
    id: i32,
    leader_start: Option<u64>,
    armed: bool,
}
impl ProcessGroup {
    fn new(id: i32) -> Self {
        Self {
            id,
            leader_start: u32::try_from(id)
                .ok()
                .and_then(entrypoint::proc_stat)
                .map(|(_, _, started)| started),
            armed: true,
        }
    }
    fn kill(&mut self) {
        if !self.armed {
            return;
        }
        // SAFETY: the positive ID belongs to the private process group created
        // for this hook, so the negative PID targets only its descendants.
        unsafe {
            libc::kill(-self.id, libc::SIGKILL);
        }
        self.armed = false;
    }
    fn kill_after_leader_exit(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(expected) = self.leader_start {
            if let Some((_, group, started)) =
                u32::try_from(self.id).ok().and_then(entrypoint::proc_stat)
            {
                if group == self.id && started != expected {
                    self.armed = false;
                    return;
                }
            }
        }
        self.kill();
    }
}
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.kill_after_leader_exit();
    }
}
pub(crate) async fn run(hook: &LifecycleHook, budget: Duration) -> HookExecution {
    let configured = Duration::from_secs(hook.timeout_seconds);
    let effective = configured.min(budget);
    if effective.is_zero() {
        return HookExecution::skipped_budget();
    }
    let Ok(mut command) = entrypoint::probe_command(&hook.exec.command) else {
        return HookExecution::spawn_failed();
    };
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    command.as_std_mut().process_group(0);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(_) => return HookExecution::spawn_failed(),
    };
    let mut group = child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .map(ProcessGroup::new);
    match tokio::time::timeout(effective, child.wait()).await {
        Ok(Ok(status)) => {
            if let Some(group) = &mut group {
                group.kill_after_leader_exit();
            }
            HookExecution {
                started: true,
                skipped: false,
                timed_out: false,
                success: status.success(),
                exit_code: status.code(),
            }
        }
        Ok(Err(_)) => {
            if let Some(group) = &mut group {
                group.kill_after_leader_exit();
            }
            HookExecution {
                started: true,
                skipped: false,
                timed_out: false,
                success: false,
                exit_code: None,
            }
        }
        Err(_) => {
            if let Some(group) = &mut group {
                group.kill();
            }
            let reaped = tokio::time::timeout(Duration::from_millis(200), child.wait()).await;
            if reaped.is_err() {
                tokio::spawn(async move {
                    let _ = child.wait().await;
                });
            }
            HookExecution {
                started: true,
                skipped: false,
                timed_out: true,
                success: false,
                exit_code: None,
            }
        }
    }
}
