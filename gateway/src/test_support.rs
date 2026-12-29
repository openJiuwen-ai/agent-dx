//! Test helpers shared by Gateway unit tests.

/// Run the named test in a fresh process when it needs exclusive access to
/// process-global state such as the tracer provider.
///
/// Returns `true` in the parent process after verifying the child ran and
/// passed exactly one test; returns `false` inside the isolated child so its
/// test body can continue.
pub(crate) fn run_isolated_test(test_name: &str, isolated_env: &str) -> bool {
    if std::env::var_os(isolated_env).is_some() {
        return false;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test_name, "--exact", "--nocapture"])
        .env(isolated_env, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && (stdout.contains("1 passed") || stderr.contains("1 passed")),
        "isolated test did not run and pass: status={} stdout={stdout} stderr={stderr}",
        output.status
    );
    true
}
