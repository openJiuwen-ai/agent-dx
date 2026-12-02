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
    fn start(script: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = format!(
            "output-regression-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let started = cmd_start(&BTreeMap::from([
            ("command_id".into(), Value::from(id.clone())),
            ("command".into(), Value::from(script)),
        ]));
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
        assert_eq!(wait_exit(&exit, Some(Duration::from_secs(2))), Some(0));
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
fn output_deadline_is_shared_by_streams_queries_and_pid_clients() {
    let command = CommandFixture::start("printf out; printf err >&2; sleep 30 &");
    command.exited();
    let started = Instant::now();
    let result = cmd_get(&command.lookup());
    assert!(
        started.elapsed() < Duration::from_secs(7),
        "two streams must share one five-second deadline: {:?}",
        started.elapsed()
    );
    assert_eq!(field(&result, "status").as_str(), Some("SUCCEEDED"));
    assert_eq!(field(&result, "exit_code").as_i64(), Some(0));
    assert_eq!(field(&result, "stdout").as_str(), Some("out"));
    assert_eq!(field(&result, "stderr").as_str(), Some("err"));
    assert_eq!(field(&result, "output_complete").as_bool(), Some(false));
    assert_eq!(
        field(&result, "stdout_end_reason").as_str(),
        Some("deadline")
    );
    assert_eq!(
        field(&result, "stderr_end_reason").as_str(),
        Some("deadline")
    );
    assert_eq!(field(&result, "truncated").as_bool(), Some(true));
    assert!(field(&result, "error_code").is_nil());
    let started = Instant::now();
    for _ in 0..3 {
        assert_eq!(cmd_get(&command.lookup()), result);
    }
    let legacy = cmd_poll(&BTreeMap::from([("pid".into(), Value::from(command.pgid))]));
    assert_eq!(field(&legacy, "status").as_str(), Some("done"));
    assert_eq!(field(&legacy, "stdout").as_str(), Some("out"));
    assert!(started.elapsed() < Duration::from_millis(500));
}

#[test]
fn output_finalizes_without_queries_and_late_writes_do_not_mutate_result() {
    let marker = tempfile::tempdir().unwrap();
    let path = marker.path().join("writer-alive");
    let command = CommandFixture::start(&format!(
        "printf before; (sleep 6; printf late; printf lateerr >&2; touch '{}'; sleep 24) &",
        path.display()
    ));
    command.exited();
    let deadline = Instant::now() + Duration::from_secs(9);
    while !path.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        path.exists(),
        "late writes must not SIGPIPE the background child"
    );
    let started = Instant::now();
    let result = cmd_get(&command.lookup());
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(field(&result, "stdout").as_str(), Some("before"));
    assert_eq!(field(&result, "stderr").as_str(), Some(""));
    assert_eq!(field(&result, "stdout_total_bytes").as_u64(), Some(6));
    assert_eq!(field(&result, "stderr_total_bytes").as_u64(), Some(0));
    assert_eq!(field(&result, "output_complete").as_bool(), Some(false));
}

#[test]
fn output_collects_tail_before_eof_and_other_commands_remain_responsive() {
    let command = CommandFixture::start(
        "printf head; sleep 30 >/dev/null 2>&1 & (sleep 0.2; printf tail; printf err >&2) &",
    );
    command.exited();
    let result = cmd_wait(&command.lookup());
    assert_eq!(field(&result, "stdout").as_str(), Some("headtail"));
    assert_eq!(field(&result, "stderr").as_str(), Some("err"));
    assert_eq!(field(&result, "output_complete").as_bool(), Some(true));
    assert_eq!(field(&result, "truncated").as_bool(), Some(false));

    let held = CommandFixture::start("sleep 30 &");
    held.exited();
    let lookup = held.lookup();
    let waiter = std::thread::spawn(move || cmd_get(&lookup));
    let other = CommandFixture::start("printf fast; sleep 30 >/dev/null 2>&1 &");
    other.exited();
    let started = Instant::now();
    let result = cmd_get(&other.lookup());
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(field(&result, "stdout").as_str(), Some("fast"));
    assert_eq!(field(&result, "output_complete").as_bool(), Some(true));
    assert_eq!(
        field(&waiter.join().unwrap(), "output_complete").as_bool(),
        Some(false)
    );
}

#[test]
fn output_eviction_releases_buffers_while_descendant_keeps_pipe_open() {
    let command = CommandFixture::start("printf retained; sleep 30 &");
    command.exited();
    let buffer = {
        let records = commands().lock().unwrap();
        Arc::downgrade(&records.get(&command.id).unwrap().stdout.state)
    };
    commands().lock().unwrap().remove(&command.id);
    let deadline = Instant::now() + Duration::from_secs(1);
    while buffer.upgrade().is_some() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        buffer.upgrade().is_none(),
        "pipe collector must not retain expired results"
    );
}

#[test]
fn output_distinguishes_single_held_pipe_from_eof() {
    let command = CommandFixture::start("printf out; sleep 30 2>/dev/null &");
    command.exited();
    let result = cmd_get(&command.lookup());
    assert_eq!(
        field(&result, "stdout_end_reason").as_str(),
        Some("deadline")
    );
    assert_eq!(field(&result, "stderr_end_reason").as_str(), Some("eof"));
    assert_eq!(field(&result, "stdout_truncated").as_bool(), Some(true));
    assert_eq!(field(&result, "stderr_truncated").as_bool(), Some(false));
}
