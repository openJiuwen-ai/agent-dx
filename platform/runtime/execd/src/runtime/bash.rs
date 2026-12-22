//! Rust implementation of akernel persistent `bash_*` PTY sessions using portable-pty, a global session table, and sentinels.
//! Semantics match `environment.py`: persistent bash attaches to a PTY, submit writes `cmd; echo SENTINEL$?`, and poll completes after reading the sentinel.

use super::codec::{kw_str, map_value};
use rmpv::Value;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

const EXECD_PROMPT: &str = "__EXECD_PROMPT__ ";

// A descendant may keep the slave PTY open after the shell exits.
const EXIT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Default)]
struct ShellOutput {
    text: String,
    closed: bool,
    drain_deadline: Option<Instant>,
}

impl ShellOutput {
    fn draining(&mut self, now: Instant) -> bool {
        if self.closed {
            return false;
        }
        let deadline = self.drain_deadline.get_or_insert(now + EXIT_DRAIN_TIMEOUT);
        self.closed = now >= *deadline;
        !self.closed
    }
}

struct Session {
    writer: Box<dyn Write + Send>,
    output: Arc<Mutex<ShellOutput>>,
    child: Box<dyn portable_pty::Child + Send + Sync>,
}

fn sessions() -> &'static Mutex<HashMap<String, Session>> {
    static S: OnceLock<Mutex<HashMap<String, Session>>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(HashMap::new()))
}

fn nil() -> Value {
    Value::Nil
}

/// bash_init(session_id, shell) → {error}。
pub fn bash_init(kw: &BTreeMap<String, Value>) -> Value {
    let sid = kw_str(kw, "session_id").unwrap_or_default();
    let shell = kw_str(kw, "shell").unwrap_or_else(|| "/bin/bash".into());
    {
        if sessions().lock().unwrap().contains_key(&sid) {
            return map_value(vec![(
                "error",
                Value::from(format!("session {sid} already exists")),
            )]);
        }
    }
    let pty = portable_pty::native_pty_system();
    let pair = match pty.openpty(portable_pty::PtySize::default()) {
        Ok(p) => p,
        Err(e) => return map_value(vec![("error", Value::from(format!("openpty failed: {e}")))]),
    };
    let mut cmd = portable_pty::CommandBuilder::new(&shell);
    super::child_env::apply_pty(&mut cmd);
    // A deterministic reserved prompt lets clients remove terminal echo
    // without accidentally deleting command output that did not end in a
    // newline (for example `printf value`).
    cmd.env("PS1", EXECD_PROMPT);
    cmd.env("PS2", EXECD_PROMPT);
    // An interactive bash normally reads ~/.bashrc after importing the
    // environment.  A user or image-level bashrc can therefore replace PS1
    // and make the PTY framing ambiguous.  EXECD sessions are an API transport,
    // not a login shell: keep startup deterministic and let callers apply
    // their desired cwd/env through shell.run.
    if shell.rsplit('/').next() == Some("bash") {
        cmd.arg("--noprofile");
        cmd.arg("--norc");
        cmd.arg("-i");
    }
    let child = match pair.slave.spawn_command(cmd) {
        Ok(c) => c,
        Err(e) => return map_value(vec![("error", Value::from(format!("spawn failed: {e}")))]),
    };
    let reader = match pair.master.try_clone_reader() {
        Ok(r) => r,
        Err(e) => return map_value(vec![("error", Value::from(format!("reader failed: {e}")))]),
    };
    let writer = match pair.master.take_writer() {
        Ok(w) => w,
        Err(e) => return map_value(vec![("error", Value::from(format!("writer failed: {e}")))]),
    };
    let output = Arc::new(Mutex::new(ShellOutput::default()));
    let out2 = output.clone();
    std::thread::spawn(move || {
        let mut reader = reader;
        let mut buf = [0u8; 4096];
        loop {
            match reader.read(&mut buf) {
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let mut output = out2.lock().unwrap();
                    if !output.closed {
                        output.text.push_str(&String::from_utf8_lossy(&buf[..n]));
                    }
                }
            }
        }
        out2.lock().unwrap().closed = true;
    });
    sessions().lock().unwrap().insert(
        sid,
        Session {
            writer,
            output,
            child,
        },
    );
    map_value(vec![("error", nil())])
}

/// bash_submit(session_id, command, timeout) → {error}。
pub fn bash_submit(kw: &BTreeMap<String, Value>) -> Value {
    let sid = kw_str(kw, "session_id").unwrap_or_default();
    let command = kw_str(kw, "command").unwrap_or_default();
    let mut s = sessions().lock().unwrap();
    let session = match s.get_mut(&sid) {
        Some(x) => x,
        None => {
            return map_value(vec![(
                "error",
                Value::from(format!("session {sid} not found")),
            )])
        }
    };
    session.output.lock().unwrap().text.clear();
    // Command plus sentinel carrying the exit code. __EXECD_DONE_<n>__ distinguishes echoed `$?` from the actual numeric code.
    let line = format!("{command}\necho __EXECD_DONE_$?__\n");
    match session
        .writer
        .write_all(line.as_bytes())
        .and_then(|_| session.writer.flush())
    {
        Ok(_) => map_value(vec![("error", nil())]),
        Err(e) => map_value(vec![("error", Value::from(e.to_string()))]),
    }
}

/// bash_poll(session_id, wait_timeout) → {status, stdout?, stderr?, exit_code?}。
pub fn bash_poll(kw: &BTreeMap<String, Value>) -> Value {
    let sid = kw_str(kw, "session_id").unwrap_or_default();
    let mut s = sessions().lock().unwrap();
    let session = match s.get_mut(&sid) {
        Some(x) => x,
        None => {
            return map_value(vec![
                ("status", Value::from("error")),
                ("error", Value::from(format!("session {sid} not found"))),
            ])
        }
    };
    let exit = session.child.try_wait();
    // Sample the bytes and reader completion together. Never wait for the reader
    // while holding the session table lock.
    let (out, draining) = {
        let mut output = session.output.lock().unwrap();
        let draining = matches!(exit, Ok(Some(_))) && output.draining(Instant::now());
        (output.text.clone(), draining)
    };
    drop(s);
    // Find __EXECD_DONE_<digits>__: skip echoed `echo __EXECD_DONE_$?__` entries where `$?` is non-numeric.
    let marker = "__EXECD_DONE_";
    let mut from = 0;
    while let Some(rel) = out[from..].find(marker) {
        let pos = from + rel;
        let rest = &out[pos + marker.len()..];
        if let Some(end) = rest.find("__") {
            if let Ok(code) = rest[..end].parse::<i64>() {
                let stdout = out[..pos].to_string();
                return map_value(vec![
                    ("status", Value::from("done")),
                    ("stdout", Value::from(stdout)),
                    ("stderr", Value::from("")),
                    ("exit_code", Value::from(code)),
                ]);
            }
        }
        from = pos + marker.len();
    }
    match exit {
        Ok(Some(status)) if !draining => map_value(vec![
            ("status", Value::from("done")),
            ("stdout", Value::from(out)),
            ("stderr", Value::from("")),
            ("exit_code", Value::from(status.exit_code() as i64)),
        ]),
        Ok(_) => map_value(vec![("status", Value::from("running"))]),
        Err(error) => map_value(vec![
            ("status", Value::from("error")),
            (
                "error",
                Value::from(format!("failed to inspect session {sid}: {error}")),
            ),
        ]),
    }
}

/// bash_destroy(session_id) → {error}。
pub fn bash_destroy(kw: &BTreeMap<String, Value>) -> Value {
    let sid = kw_str(kw, "session_id").unwrap_or_default();
    let removed = sessions().lock().unwrap().remove(&sid);
    if let Some(mut session) = removed {
        // portable-pty sends SIGHUP by PID. Poll may already have reaped the shell.
        if matches!(session.child.try_wait(), Ok(None)) {
            let _ = session.child.kill();
        }
    }
    map_value(vec![("error", nil())])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[(&str, Value)]) -> BTreeMap<String, Value> {
        values
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect()
    }

    fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
        let Value::Map(entries) = value else {
            return None;
        };
        entries
            .iter()
            .find_map(|(name, value)| (name.as_str() == Some(key)).then_some(value))
    }

    fn poll_until_done(session_id: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let result = bash_poll(&args(&[
                ("session_id", Value::from(session_id)),
                ("wait_timeout", Value::from(1)),
            ]));
            if field(&result, "status").and_then(Value::as_str) == Some("done") {
                return result;
            }
            assert!(Instant::now() < deadline, "shell command did not complete");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn deterministic_prompt_preserves_output_without_trailing_newline() {
        let session_id = format!("prompt-test-{}", std::process::id());
        let init = bash_init(&args(&[
            ("session_id", Value::from(session_id.as_str())),
            ("shell", Value::from("/bin/bash")),
        ]));
        assert_eq!(field(&init, "error"), Some(&Value::Nil));

        let export = bash_submit(&args(&[
            ("session_id", Value::from(session_id.as_str())),
            ("command", Value::from("export SDK_E2E=stateful")),
        ]));
        assert_eq!(field(&export, "error"), Some(&Value::Nil));
        let _ = poll_until_done(&session_id);

        let submit = bash_submit(&args(&[
            ("session_id", Value::from(session_id.as_str())),
            ("command", Value::from("printf $SDK_E2E")),
        ]));
        assert_eq!(field(&submit, "error"), Some(&Value::Nil));
        let result = poll_until_done(&session_id);
        let stdout = field(&result, "stdout")
            .and_then(Value::as_str)
            .expect("stdout");
        assert!(
            stdout.contains("stateful__EXECD_PROMPT__ echo __EXECD_DONE_$?__"),
            "unexpected shell framing: {stdout:?}"
        );

        let _ = bash_destroy(&args(&[("session_id", Value::from(session_id.as_str()))]));
    }

    #[test]
    fn exited_shell_waits_for_the_pty_reader() {
        let sid = "exit-before-output";
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "exit 7"])
            .spawn()
            .unwrap();
        child.wait().unwrap();
        let output = Arc::default();
        sessions().lock().unwrap().insert(
            sid.to_owned(),
            Session {
                writer: Box::new(std::io::sink()),
                output: Arc::clone(&output),
                child: Box::new(child),
            },
        );
        let kw = args(&[("session_id", Value::from(sid))]);
        let pending = bash_poll(&kw);
        assert_eq!(
            field(&pending, "status").and_then(Value::as_str),
            Some("running")
        );
        {
            let mut output = output.lock().unwrap();
            output.text.push_str("last bytes");
            output.closed = true;
        }
        let result = bash_poll(&kw);
        bash_destroy(&kw);
        assert_eq!(
            field(&result, "status").and_then(Value::as_str),
            Some("done")
        );
        assert_eq!(
            field(&result, "stdout").and_then(Value::as_str),
            Some("last bytes")
        );
        assert_eq!(field(&result, "exit_code").and_then(Value::as_i64), Some(7));
    }

    #[test]
    fn inherited_pty_does_not_extend_the_drain_deadline_on_each_poll() {
        let mut output = ShellOutput::default();
        let exit = Instant::now();
        assert!(output.draining(exit));
        assert!(output.draining(exit + EXIT_DRAIN_TIMEOUT / 2));
        assert!(!output.draining(exit + EXIT_DRAIN_TIMEOUT));
        assert!(output.closed);
    }

    #[test]
    fn shell_exit_without_sentinel_returns_terminal_result() {
        let session_id = format!("exit-test-{}", std::process::id());
        let init = bash_init(&args(&[
            ("session_id", Value::from(session_id.as_str())),
            ("shell", Value::from("/bin/bash")),
        ]));
        assert_eq!(field(&init, "error"), Some(&Value::Nil));

        let submit = bash_submit(&args(&[
            ("session_id", Value::from(session_id.as_str())),
            ("command", Value::from("printf 'shell-%s' exited; exit 7")),
        ]));
        assert_eq!(field(&submit, "error"), Some(&Value::Nil));

        let result = poll_until_done(&session_id);
        assert_eq!(field(&result, "exit_code").and_then(Value::as_i64), Some(7));
        assert!(
            field(&result, "stdout")
                .and_then(Value::as_str)
                .is_some_and(|stdout| stdout.contains("shell-exited")),
            "unexpected shell result: {result:?}"
        );

        let _ = bash_destroy(&args(&[("session_id", Value::from(session_id.as_str()))]));
    }
}
