use adx_coordinator::storage::RedisStore;
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
pub struct Redis {
    dir: tempfile::TempDir,
    child: Option<Child>,
    pub url: String,
    binary: PathBuf,
}
impl Redis {
    pub const COMMAND_TIMEOUT: Duration = Duration::from_secs(2);

    pub async fn new() -> Self {
        let binary = std::env::var_os("ADX_TEST_REDIS_SERVER")
            .unwrap_or_else(|| "redis-server".into())
            .into();
        // Keep Unix socket paths under the macOS/Linux sockaddr_un limit.
        let dir = tempfile::Builder::new()
            .prefix("adx-store-")
            .tempdir_in("/tmp")
            .unwrap();
        let url = format!("redis+unix://{}", dir.path().join("redis.sock").display());
        let mut redis = Self {
            dir,
            child: None,
            url,
            binary,
        };
        redis.start().await;
        redis
    }
    pub async fn start(&mut self) {
        assert!(self.child.is_none());
        let socket = self.dir.path().join("redis.sock");
        let _ = std::fs::remove_file(&socket);
        self.child = Some(
            Command::new(&self.binary)
                .env("LC_ALL", "C")
                .args([
                    "--port",
                    "0",
                    "--save",
                    "",
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "always",
                    "--daemonize",
                    "no",
                ])
                .arg("--unixsocket")
                .arg(&socket)
                .arg("--dir")
                .arg(self.dir.path())
                .arg("--logfile")
                .arg(self.dir.path().join("redis.log"))
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        for _ in 0..200 {
            let status = self.child.as_mut().unwrap().try_wait().unwrap();
            assert!(
                status.is_none(),
                "Redis exited before readiness ({status:?}): {}",
                std::fs::read_to_string(self.dir.path().join("redis.log")).unwrap_or_default()
            );
            if RedisStore::connect(&self.url, "probe", Duration::from_millis(100))
                .await
                .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("Redis readiness timed out");
    }
    pub fn crash(&mut self) {
        let mut child = self.child.take().expect("Redis running");
        child.kill().unwrap();
        child.wait().unwrap();
    }
    pub async fn store(&self) -> RedisStore {
        // Allow AOF fsync and CI scheduling in functional tests. Timing tests
        // connect their own stores with explicit operation budgets.
        self.store_with_timeout(Self::COMMAND_TIMEOUT).await
    }

    pub async fn store_with_timeout(&self, timeout: Duration) -> RedisStore {
        RedisStore::connect(&self.url, "test", timeout)
            .await
            .unwrap()
    }
}
impl Drop for Redis {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Ok(out) = std::env::var("ADX_TEST_EVIDENCE") {
            let name = self.dir.path().file_name().unwrap();
            let target = PathBuf::from(out).join(name);
            let _ = std::fs::create_dir_all(&target);
            let _ = std::fs::copy(self.dir.path().join("redis.log"), target.join("redis.log"));
        }
    }
}
