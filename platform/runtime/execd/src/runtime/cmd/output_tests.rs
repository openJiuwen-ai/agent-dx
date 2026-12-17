use super::*;

fn field<'a>(value: &'a Value, name: &str) -> &'a Value {
    value
        .as_map()
        .unwrap()
        .iter()
        .find(|(key, _)| key.as_str() == Some(name))
        .map(|(_, value)| value)
        .unwrap_or(&Value::Nil)
}

// Each fixture owns its process group and keeps the shell's background child
// alive until cleanup; no unrelated PID or process group is signalled.
struct CommandFixture {
    id: String,
    pgid: i32,
}

impl CommandFixture {
    fn start(script: &str, timeout: Option<f64>) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = format!(
            "output-regression-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let mut request = BTreeMap::from([
            ("command_id".into(), Value::from(id.clone())),
            ("command".into(), Value::from(script)),
        ]);
        if let Some(timeout) = timeout {
            request.insert("timeout".into(), Value::from(timeout));
        }
        let started = cmd_start(&request);
        assert!(field(&started, "error").is_nil(), "{started:?}");
        Self {
            id,
            pgid: i32::try_from(field(&started, "pid").as_i64().unwrap()).unwrap(),
        }
    }

    fn lookup(&self) -> BTreeMap<String, Value> {
        BTreeMap::from([("command_id".into(), Value::from(self.id.clone()))])
    }

    fn exited(&self) {
        let exit = Arc::clone(&commands().lock().unwrap().get(&self.id).unwrap().exit);
        assert!(wait_exit(&exit, Some(Duration::from_secs(2))).is_some());
    }
}

impl Drop for CommandFixture {
    fn drop(&mut self) {
        // SAFETY: this fixture created and owns the still-live process group.
        unsafe {
            libc::kill(-self.pgid, libc::SIGKILL);
        }
        commands().lock().unwrap().remove(&self.id);
    }
}

#[test]
fn output_uses_remaining_execution_budget_without_blocking_queries() {
    let started = Instant::now();
    let command = CommandFixture::start(
        "printf out; printf err >&2; sleep 0.3; sleep 30 &",
        Some(1.0),
    );
    command.exited();
    let query_started = Instant::now();
    let pending = cmd_get(&command.lookup());
    assert!(query_started.elapsed() < Duration::from_millis(200));
    assert_eq!(field(&pending, "status").as_str(), Some("RUNNING"));
    assert!(field(&pending, "exit_code").is_nil());
    assert!(field(&pending, "finished_at_ms").is_nil());
    let before = watch_snapshot(std::slice::from_ref(&command.id));
    assert_eq!(field(&before[0], "status").as_str(), Some("RUNNING"));

    let mut lookup = command.lookup();
    lookup.insert("timeout".into(), Value::from(0.05));
    let waited = Instant::now();
    assert_eq!(
        field(&cmd_wait(&lookup), "error_code").as_str(),
        Some("WAIT_TIMEOUT")
    );
    let legacy = cmd_poll(&BTreeMap::from([
        ("pid".into(), Value::from(command.pgid)),
        ("wait_timeout".into(), Value::from(0.05)),
    ]));
    assert!(waited.elapsed() < Duration::from_millis(300));
    assert_eq!(field(&legacy, "status").as_str(), Some("running"));
    assert!(field(&legacy, "exit_code").is_nil());

    lookup.insert("timeout".into(), Value::from(3.0));
    let result = cmd_wait(&lookup);
    assert!(
        started.elapsed() < Duration::from_millis(1250),
        "budget restarted after exit"
    );
    assert!(started.elapsed() >= Duration::from_millis(900));
    assert_eq!(field(&result, "status").as_str(), Some("SUCCEEDED"));
    assert_eq!(field(&result, "exit_code").as_i64(), Some(0));
    assert_eq!(field(&result, "stdout").as_str(), Some("out"));
    assert_eq!(field(&result, "stderr").as_str(), Some("err"));
    assert_eq!(field(&result, "output_complete").as_bool(), Some(false));
    for stream in ["stdout", "stderr"] {
        assert_eq!(
            field(&result, &format!("{stream}_end_reason")).as_str(),
            Some("deadline")
        );
    }
    assert_eq!(field(&result, "truncated").as_bool(), Some(true));
    assert!(field(&result, "error_code").is_nil());
    let after = watch_snapshot(std::slice::from_ref(&command.id));
    assert_eq!(field(&after[0], "status").as_str(), Some("SUCCEEDED"));
    assert!(
        field(&after[0], "state_version").as_u64() > field(&before[0], "state_version").as_u64()
    );
    for _ in 0..3 {
        assert_eq!(cmd_get(&command.lookup()), result);
    }
    let legacy = cmd_poll(&BTreeMap::from([("pid".into(), Value::from(command.pgid))]));
    assert_eq!(field(&legacy, "status").as_str(), Some("done"));
    assert_eq!(field(&legacy, "stdout").as_str(), Some("out"));
}

// Signal process exit without imposing a deadline on shell startup. The
// collector must finalize both streams before any query or late write.
fn finish_capture(exit: Arc<ExitState>, stdout: Reader, stderr: Reader) -> CommandSnapshot {
    *exit.code.lock().unwrap() = Some(0);
    *exit.finished_at_ms.lock().unwrap() = Some(now_ms());
    exit.output_deadline.set(Instant::now()).unwrap();
    complete_component(&exit);
    assert!(wait_result(&exit, Some(Duration::from_secs(10))).unwrap());
    CommandSnapshot {
        command_id: "output-deadline".into(),
        pid: 1,
        cmd: String::new(),
        created_at_ms: 0,
        started_at_ms: Some(0),
        stdout,
        stderr,
        exit,
    }
}

#[test]
fn output_finalizes_without_queries_and_late_writes_do_not_mutate_result() {
    let exit = make_exit_state();
    let activity = Arc::new(crate::runtime::activity::enter_command());
    let (stdout, stderr, mut stdout_writer, mut stderr_writer) =
        output::capture_pipes(&exit, &activity).unwrap();
    stdout_writer.write_all(b"before").unwrap();
    let record = finish_capture(exit, stdout, stderr);

    // Closing either reader at the deadline would turn the late write into
    // EPIPE (SIGPIPE for a child with the default signal disposition).
    stdout_writer.write_all(b"late").unwrap();
    stderr_writer.write_all(b"lateerr").unwrap();
    let result = record_value(&record, true);
    assert_eq!(field(&result, "status").as_str(), Some("SUCCEEDED"));
    assert_eq!(
        field(&result, "stdout_end_reason").as_str(),
        Some("deadline")
    );
    assert_eq!(
        field(&result, "stderr_end_reason").as_str(),
        Some("deadline")
    );
    assert_eq!(field(&result, "stdout").as_str(), Some("before"));
    assert_eq!(field(&result, "stderr").as_str(), Some(""));
    assert_eq!(field(&result, "stdout_total_bytes").as_u64(), Some(6));
    assert_eq!(field(&result, "stderr_total_bytes").as_u64(), Some(0));
    assert_eq!(field(&result, "output_complete").as_bool(), Some(false));
}

#[test]
fn output_preserves_tail_after_five_seconds_with_finite_and_unlimited_execution() {
    let commands = [Some(12.0), None].map(|timeout| {
        CommandFixture::start(
        "printf head; sleep 30 >/dev/null 2>&1 & (sleep 6; printf tail; printf err >&2) & exit 17",
        timeout,
    )
    });
    for command in &commands {
        command.exited();
    }
    let exit = Arc::clone(
        &super::commands()
            .lock()
            .unwrap()
            .get(&commands[1].id)
            .unwrap()
            .exit,
    );
    let remaining = exit
        .output_deadline
        .get()
        .unwrap()
        .saturating_duration_since(Instant::now());
    assert!(remaining > Duration::from_secs(599) && remaining <= Duration::from_secs(600));
    let started = Instant::now();
    for command in &commands {
        let mut lookup = command.lookup();
        lookup.insert("timeout".into(), Value::from(10.0));
        let result = cmd_wait(&lookup);
        assert_eq!(field(&result, "status").as_str(), Some("FAILED"));
        assert_eq!(field(&result, "exit_code").as_i64(), Some(17));
        assert_eq!(field(&result, "stdout").as_str(), Some("headtail"));
        assert_eq!(field(&result, "stderr").as_str(), Some("err"));
        assert_eq!(field(&result, "output_complete").as_bool(), Some(true));
        assert_eq!(field(&result, "truncated").as_bool(), Some(false));
    }
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "EOF must complete before the budget expires"
    );
}

#[test]
fn output_distinguishes_single_held_pipe_from_eof() {
    let exit = make_exit_state();
    let activity = Arc::new(crate::runtime::activity::enter_command());
    let (stdout, stderr, mut stdout_writer, stderr_writer) =
        output::capture_pipes(&exit, &activity).unwrap();
    stdout_writer.write_all(b"out").unwrap();
    drop(stderr_writer);

    let record = finish_capture(exit, stdout, stderr);
    let result = record_value(&record, true);
    assert_eq!(field(&result, "status").as_str(), Some("SUCCEEDED"));
    assert_eq!(field(&result, "stdout").as_str(), Some("out"));
    assert_eq!(field(&result, "output_complete").as_bool(), Some(false));
    assert_eq!(
        field(&result, "stdout_end_reason").as_str(),
        Some("deadline")
    );
    assert_eq!(field(&result, "stderr_end_reason").as_str(), Some("eof"));
    assert_eq!(field(&result, "stdout_truncated").as_bool(), Some(true));
    assert_eq!(field(&result, "stderr_truncated").as_bool(), Some(false));
}
