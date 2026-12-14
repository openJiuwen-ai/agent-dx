//! Supervisor-owned, streaming content-addressed executable store.
use crate::{config::Role, Result};
use reqwest::{
    header::{HeaderValue, AUTHORIZATION},
    redirect::Policy,
    Client,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::watch;

pub const FETCH_BUDGET_SECS: u64 = 120;
const MAX_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug)]
pub struct ArtifactError {
    pub code: &'static str,
    pub message: &'static str,
}
impl std::fmt::Display for ArtifactError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message)
    }
}
impl std::error::Error for ArtifactError {}
fn error(code: &'static str, message: &'static str) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(ArtifactError { code, message })
}

/// Accept either hex case and return the sole canonical cache/journal identity.
pub fn normalize_sha256(value: &str) -> Result<String> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(error(
            "InvalidSha256",
            "SHA-256 must contain 64 hexadecimal digits",
        ));
    }
    Ok(value.to_ascii_lowercase())
}

#[derive(Clone)]
pub enum ArtifactSource {
    Local(PathBuf),
    Http(String),
}
impl ArtifactSource {
    pub(crate) fn select(binary: &Option<PathBuf>, url: &Option<String>) -> Result<Self> {
        match (binary, url) {
            (Some(path), None) => Ok(Self::Local(path.clone())),
            (None, Some(url)) => {
                validate_url(url)?;
                Ok(Self::Http(url.clone()))
            }
            _ => Err(error(
                "InvalidSource",
                "exactly one binary or binary-url is required",
            )),
        }
    }
}

fn validate_url(input: &str) -> Result<reqwest::Url> {
    let url =
        reqwest::Url::parse(input).map_err(|_| error("InvalidUrl", "invalid artifact URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(error(
            "InvalidUrl",
            "artifact URL requires HTTP(S), a host, and no userinfo",
        ));
    }
    Ok(url)
}
fn bearer(token: &str) -> Result<HeaderValue> {
    let mut header = HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|_| error("InvalidToken", "invalid artifact authentication token"))?;
    header.set_sensitive(true);
    Ok(header)
}
async fn http_reader(input: &str, token: Option<&str>) -> Result<reqwest::Response> {
    let url = validate_url(input)?;
    if token.is_some() && url.scheme() != "https" {
        return Err(error(
            "HttpsRequired",
            "artifact authentication requires HTTPS",
        ));
    }
    adx_transport::install_crypto_provider();
    let mut builder = Client::builder()
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(FETCH_BUDGET_SECS))
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd();
    // A loopback artifact server belongs to this host, never to an outbound
    // proxy. Preserve environment proxy configuration for remote repositories.
    if url
        .host_str()
        .is_some_and(|host| host.eq_ignore_ascii_case("localhost"))
        || url
            .host_str()
            .and_then(|host| {
                host.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .ok()
            })
            .is_some_and(|address| address.is_loopback())
    {
        builder = builder.no_proxy();
    }
    let client = builder
        .build()
        .map_err(|_| error("HttpClient", "artifact HTTP client initialization failed"))?;
    let mut request = client.get(url);
    if let Some(token) = token {
        request = request.header(AUTHORIZATION, bearer(token)?);
    }
    let response = request
        .send()
        .await
        .map_err(|_| error("HttpFetch", "artifact HTTP request failed"))?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(error(
            "HttpStatus",
            "artifact server did not return HTTP 200",
        ));
    }
    Ok(response)
}

fn token_file(path: &std::ffi::OsStr) -> Result<Option<String>> {
    if path.to_str().is_some_and(|path| path.trim().is_empty()) {
        return Ok(None);
    }
    let value = fs::read_to_string(path)
        .map_err(|_| error("TokenRead", "artifact authentication file unreadable"))?;
    let value = value.trim();
    Ok((!value.is_empty()).then(|| value.to_owned()))
}

fn cancelled() -> Box<dyn std::error::Error + Send + Sync> {
    error(
        "Cancelled",
        "artifact work cancelled during supervisor shutdown",
    )
}

#[derive(Clone)]
pub(crate) struct Store {
    root: PathBuf,
    writers: Arc<AtomicUsize>,
    lock: Option<Arc<File>>,
    shutdown: watch::Sender<bool>,
}
pub(crate) struct Writer {
    active: Arc<AtomicUsize>,
    _lock: Option<Arc<File>>,
}
impl Drop for Writer {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}
impl Store {
    pub(crate) fn new(state: &Path) -> Self {
        Self {
            root: state.join("artifacts"),
            writers: Arc::default(),
            lock: None,
            shutdown: watch::channel(false).0,
        }
    }
    pub(crate) fn with_lock(mut self, lock: Arc<File>) -> Self {
        self.lock = Some(lock);
        self
    }
    pub(crate) fn writer(&self) -> Writer {
        self.writers.fetch_add(1, Ordering::SeqCst);
        Writer {
            active: self.writers.clone(),
            _lock: self.lock.clone(),
        }
    }
    pub(crate) fn busy(&self) -> bool {
        self.writers.load(Ordering::SeqCst) != 0
    }
    pub(crate) async fn wait_idle(&self) {
        while self.busy() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    pub(crate) fn cancel(&self) {
        self.shutdown.send_replace(true);
    }

    fn check_cancelled(&self) -> Result<()> {
        if *self.shutdown.borrow() {
            return Err(cancelled());
        }
        Ok(())
    }
    pub(crate) fn fetch(
        &self,
        role: Role,
        source: &ArtifactSource,
        expected: &str,
    ) -> Result<PathBuf> {
        self.fetch_bounded(role, source, expected, MAX_BYTES)
    }
    pub(crate) fn resolve_cached(&self, role: Role, expected: &str) -> Result<PathBuf> {
        let sha = normalize_sha256(expected)?;
        let directory = self.root.join(&sha);
        check_directory(&self.root)?;
        check_directory(&directory)?;
        let target = directory.join(role.binary());
        if self.cached(&target, &sha)? {
            Ok(target)
        } else {
            Err(error("CacheMissing", "committed artifact missing"))
        }
    }
    fn fetch_bounded(
        &self,
        role: Role,
        source: &ArtifactSource,
        expected: &str,
        limit: u64,
    ) -> Result<PathBuf> {
        self.check_cancelled()?;
        if let ArtifactSource::Http(url) = source {
            validate_url(url)?;
        }
        let sha = normalize_sha256(expected)?;
        let (directory, target) = self.destination(role, &sha)?;
        if self.cached(&target, &sha)? {
            return Ok(target);
        }
        let token = match std::env::var_os("ADX_ARTIFACT_TOKEN_FILE") {
            Some(path) if matches!(source, ArtifactSource::Http(_)) => token_file(&path)?,
            _ => None,
        };
        self.publish(&directory, &target, &sha, limit, |consume| match source {
            ArtifactSource::Local(path) => stream_file(regular(path)?, consume),
            ArtifactSource::Http(url) => self.stream_http(url, token.as_deref(), consume),
        })
    }

    fn stream_http(
        &self,
        url: &str,
        token: Option<&str>,
        consume: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        // This runs on the blocking artifact worker alongside staging file I/O.
        // Dropping the request/body future cancels network waits, including headers.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut shutdown = self.shutdown.subscribe();
        let result = runtime.block_on(async {
            let mut response = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopping| *stopping) => return Err(cancelled()),
                response = http_reader(url, token) => response?,
            };
            loop {
                let chunk = tokio::select! {
                    biased;
                    _ = shutdown.wait_for(|stopping| *stopping) => return Err(cancelled()),
                    chunk = response.chunk() => chunk.map_err(|_| error("StreamRead", "artifact stream interrupted"))?,
                };
                let Some(chunk) = chunk else { return Ok(()); };
                consume(&chunk)?;
            }
        });
        // Resolver work may already be in the OS. It owns no artifact files.
        runtime.shutdown_background();
        result
    }
    fn destination(&self, role: Role, sha: &str) -> Result<(PathBuf, PathBuf)> {
        private_directory(&self.root)?;
        let directory = self.root.join(sha);
        private_directory(&directory)?;
        let target = directory.join(role.binary());
        Ok((directory, target))
    }
    fn cached(&self, path: &Path, sha: &str) -> Result<bool> {
        match fs::symlink_metadata(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(_) => return Err(error("CacheRead", "artifact cache entry unreadable")),
            Ok(meta) if !meta.is_file() || meta.file_type().is_symlink() => {
                return Err(error(
                    "CacheType",
                    "artifact cache entry must be a regular file",
                ));
            }
            Ok(_) => {}
        }
        let file = regular(path)?;
        if file.metadata()?.permissions().mode() & 0o111 != 0 && digest_file(file)? == sha {
            return Ok(true);
        }
        Err(error("CacheInUse", "corrupted artifact cache entry"))
    }
    fn publish(
        &self,
        directory: &Path,
        target: &Path,
        sha: &str,
        limit: u64,
        stream: impl FnOnce(&mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()>,
    ) -> Result<PathBuf> {
        let part = directory.join(format!(".{}.part", uuid::Uuid::new_v4()));
        let mut created = false;
        let result = (|| {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&part)?;
            created = true;
            let mut hasher = Sha256::new();
            let mut count = 0_u64;
            stream(&mut |chunk| {
                self.check_cancelled()?;
                count = count
                    .checked_add(chunk.len() as u64)
                    .filter(|n| *n <= limit)
                    .ok_or_else(|| error("BodyLimit", "artifact exceeds maximum byte count"))?;
                file.write_all(chunk)?;
                hasher.update(chunk);
                Ok(())
            })?;
            if format!("{:x}", hasher.finalize()) != sha {
                return Err(error("ShaMismatch", "artifact SHA-256 mismatch"));
            }
            file.set_permissions(fs::Permissions::from_mode(0o755))?;
            file.sync_all()?;
            self.check_cancelled()?;
            fs::rename(&part, target)?;
            File::open(directory)?.sync_all()?;
            Ok(target.to_owned())
        })();
        if created {
            let _ = fs::remove_file(part);
        }
        result.map_err(|e| {
            if e.is::<ArtifactError>() {
                e
            } else {
                error("ArtifactIo", "artifact staging I/O failed")
            }
        })
    }
    pub(crate) fn pin_running(&self, mut file: File) -> Result<(PathBuf, String)> {
        let sha = digest_file(file.try_clone()?)?;
        file.rewind()?;
        let (directory, target) = self.destination(Role::Adxlet, &sha)?;
        if !self.cached(&target, &sha)? {
            self.publish(&directory, &target, &sha, MAX_BYTES, |consume| {
                stream_file(file, consume)
            })?;
        }
        Ok((target, sha))
    }
}
fn stream_file(mut file: impl Read, consume: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()> {
    let mut buffer = [0; 65536];
    loop {
        let size = file.read(&mut buffer)?;
        if size == 0 {
            return Ok(());
        }
        consume(&buffer[..size])?;
    }
}
fn regular(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| error("SourceRead", "artifact file unavailable or unsafe"))?;
    if !file.metadata()?.is_file() {
        return Err(error("SourceType", "artifact must be a regular file"));
    }
    Ok(file)
}
fn private_directory(path: &Path) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    let created = match fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(_) => return Err(error("CacheDirectory", "artifact directory unavailable")),
    };
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return Err(error(
            "CacheDirectory",
            "artifact directory must not be a symlink",
        ));
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    if created {
        File::open(path)?.sync_all()?;
        File::open(path.parent().ok_or("cache parent missing")?)?.sync_all()?;
    }
    Ok(())
}
pub(crate) fn digest_file(mut file: File) -> Result<String> {
    let mut hasher = Sha256::new();
    let mut buffer = [0; 65536];
    loop {
        let size = file.read(&mut buffer)?;
        if size == 0 {
            break;
        }
        hasher.update(&buffer[..size]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}
pub(crate) fn running_file(binary: &Path, pid: u32) -> Result<File> {
    // posix_spawn's vfork wakeup can precede installation of the child's mm.
    // Until exec clears PF_FORKNOEXEC, /proc/<pid>/exe may still be our own ELF.
    // Refuse that transient identity; the supervisor samples it again next tick.
    let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let flags = stat
        .rsplit_once(')')
        .and_then(|(_, fields)| fields.split_ascii_whitespace().nth(6))
        .and_then(|flags| flags.parse::<u64>().ok())
        .ok_or_else(|| error("ProcessIdentity", "process flags unavailable"))?;
    // /proc/<pid>/stat field 9 exposes the Linux PF_* flags from sched.h.
    const PF_FORKNOEXEC: u64 = 0x0000_0040;
    if flags & PF_FORKNOEXEC != 0 {
        return Err(error(
            "ProcessStarting",
            "child has not installed its executable",
        ));
    }
    // Linux executable identity comes from the owned Child's running inode. Script
    // fixtures use their source because /proc/exe identifies the interpreter.
    let proc_exe = format!("/proc/{pid}/exe");
    if fs::read_link(&proc_exe)?
        .as_os_str()
        .as_encoded_bytes()
        .ends_with(b" (deleted)")
    {
        return Ok(File::open(proc_exe)?);
    }
    let Ok(mut file) = regular(binary) else {
        return Ok(File::open(format!("/proc/{pid}/exe"))?);
    };
    let mut magic = [0; 4];
    let count = file.read(&mut magic)?;
    if count == 4 && magic == *b"\x7fELF" {
        Ok(File::open(format!("/proc/{pid}/exe"))?)
    } else {
        file.rewind()?;
        Ok(file)
    }
}

#[derive(Debug, Default, serde::Serialize)]
pub(crate) struct GcResult {
    pub dry_run: bool,
    pub skipped: bool,
    pub skip_reason: Option<String>,
    pub kept_sha256: Vec<String>,
    pub removed_sha256: Vec<String>,
    pub errors: Vec<String>,
}
impl GcResult {
    pub(crate) fn skipped(dry_run: bool, reason: &str) -> Self {
        Self {
            dry_run,
            skipped: true,
            skip_reason: Some(reason.into()),
            ..Self::default()
        }
    }
}
impl Store {
    /// Caller excludes upgrades and holds a writer guard until this sweep completes.
    pub(crate) fn gc(&self, roots: Option<BTreeSet<String>>, dry_run: bool) -> GcResult {
        let Some(roots) = roots else {
            return GcResult::skipped(dry_run, "artifact identities or upgrade outcome unknown");
        };
        let mut result = GcResult {
            dry_run,
            kept_sha256: roots.iter().cloned().collect(),
            ..GcResult::default()
        };
        let sweep = (|| -> Result<()> {
            if !self.root.try_exists()? {
                return Ok(());
            }
            check_directory(&self.root)?;
            for entry in fs::read_dir(&self.root)? {
                let entry = entry?;
                let Some(sha) = canonical_directory(&entry.path()) else {
                    result
                        .errors
                        .push("ignored unsafe or foreign artifact entry".into());
                    continue;
                };
                let keep = roots.contains(&sha);
                let mut files = Vec::new();
                let mut known = true;
                for file in fs::read_dir(entry.path())? {
                    let file = file?;
                    let metadata = fs::symlink_metadata(file.path())?;
                    let name = file.file_name();
                    let name = name.to_str().unwrap_or_default();
                    let part = name
                        .strip_prefix('.')
                        .and_then(|s| s.strip_suffix(".part"))
                        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
                    if !(matches!(name, "adxlet" | "adx-relay") || part)
                        || !metadata.is_file()
                        || metadata.file_type().is_symlink()
                    {
                        known = false;
                        break;
                    }
                    if !keep || part {
                        files.push(file.path());
                    }
                }
                if !known {
                    result
                        .errors
                        .push("ignored artifact directory containing foreign entries".into());
                    continue;
                }
                if !dry_run {
                    for file in files {
                        remove_if_present(&file)?;
                    }
                    if keep {
                        File::open(entry.path())?.sync_all()?;
                        continue;
                    }
                    match fs::remove_dir(entry.path()) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                    File::open(&self.root)?.sync_all()?;
                }
                if !keep {
                    result.removed_sha256.push(sha);
                }
            }
            Ok(())
        })();
        if sweep.is_err() {
            result.errors.push("artifact sweep I/O failed".into());
        }
        result.removed_sha256.sort();
        result
    }
}
fn check_directory(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return Err(error("CacheDirectory", "unsafe artifact directory"));
    }
    Ok(())
}
fn canonical_directory(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    let sha = normalize_sha256(name).ok()?;
    if sha != name || check_directory(path).is_err() {
        return None;
    }
    Some(sha)
}
fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
#[path = "artifact_tests.rs"]
pub(crate) mod tests;
