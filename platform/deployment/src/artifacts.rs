//! Supervisor-owned, streaming content-addressed executable store.
use crate::{config::Role, Result};
use reqwest::{
    blocking::Client,
    header::{HeaderValue, AUTHORIZATION},
    redirect::Policy,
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
fn http_reader(input: &str, token: Option<&str>) -> Result<reqwest::blocking::Response> {
    let url = validate_url(input)?;
    if token.is_some() && url.scheme() != "https" {
        return Err(error(
            "HttpsRequired",
            "artifact authentication requires HTTPS",
        ));
    }
    let client = Client::builder()
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(FETCH_BUDGET_SECS))
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .build()
        .map_err(|_| error("HttpClient", "artifact HTTP client initialization failed"))?;
    let mut request = client.get(url);
    if let Some(token) = token {
        request = request.header(AUTHORIZATION, bearer(token)?);
    }
    let response = request
        .send()
        .map_err(|_| error("HttpFetch", "artifact HTTP request failed"))?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(error(
            "HttpStatus",
            "artifact server did not return HTTP 200",
        ));
    }
    Ok(response)
}

#[derive(Clone)]
pub(crate) struct Store {
    root: PathBuf,
    writers: Arc<AtomicUsize>,
    lock: Option<Arc<File>>,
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
        let (_, target) = self.destination(role, &sha)?;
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
        if let ArtifactSource::Http(url) = source {
            validate_url(url)?;
        }
        let sha = normalize_sha256(expected)?;
        let (directory, target) = self.destination(role, &sha)?;
        if self.cached(&target, &sha)? {
            return Ok(target);
        }
        let token = match std::env::var_os("ADX_ARTIFACT_TOKEN_FILE") {
            Some(path) if matches!(source, ArtifactSource::Http(_)) => {
                let value = fs::read_to_string(path)
                    .map_err(|_| error("TokenRead", "artifact authentication file unreadable"))?;
                let value = value.trim().to_owned();
                if value.is_empty() {
                    None
                } else {
                    Some(value)
                }
            }
            _ => None,
        };
        let reader: Box<dyn Read> = match source {
            ArtifactSource::Local(path) => Box::new(regular(path)?),
            ArtifactSource::Http(url) => Box::new(http_reader(url, token.as_deref())?),
        };
        self.publish(reader, &directory, &target, &sha, limit)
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
        mut reader: impl Read,
        directory: &Path,
        target: &Path,
        sha: &str,
        limit: u64,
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
            let mut buffer = [0; 65536];
            loop {
                let size = reader
                    .read(&mut buffer)
                    .map_err(|_| error("StreamRead", "artifact stream interrupted"))?;
                if size == 0 {
                    break;
                }
                count = count
                    .checked_add(size as u64)
                    .filter(|n| *n <= limit)
                    .ok_or_else(|| error("BodyLimit", "artifact exceeds maximum byte count"))?;
                file.write_all(&buffer[..size])?;
                hasher.update(&buffer[..size]);
            }
            if format!("{:x}", hasher.finalize()) != sha {
                return Err(error("ShaMismatch", "artifact SHA-256 mismatch"));
            }
            file.set_permissions(fs::Permissions::from_mode(0o755))?;
            file.sync_all()?;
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
    pub(crate) fn pin_running(&self, binary: &Path, pid: u32) -> Result<(PathBuf, String)> {
        let mut file = running_file(binary, pid)?;
        let sha = digest_file(file.try_clone()?)?;
        file.rewind()?;
        let (directory, target) = self.destination(Role::Adxlet, &sha)?;
        if !self.cached(&target, &sha)? {
            self.publish(file, &directory, &target, &sha, MAX_BYTES)?;
        }
        Ok((target, sha))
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
fn running_file(binary: &Path, pid: u32) -> Result<File> {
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
pub(crate) fn running_digest(binary: &Path, pid: u32) -> Result<String> {
    digest_file(running_file(binary, pid)?)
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
                if roots.contains(&sha) {
                    continue;
                }
                let mut files = Vec::new();
                let mut known = true;
                for file in fs::read_dir(entry.path())? {
                    let file = file?;
                    let metadata = fs::symlink_metadata(file.path())?;
                    if !matches!(file.file_name().to_str(), Some("adxlet" | "adx-relay"))
                        || !metadata.is_file()
                        || metadata.file_type().is_symlink()
                    {
                        known = false;
                        break;
                    }
                    files.push(file.path());
                }
                if !known {
                    result.errors.push(
                        "ignored artifact directory containing foreign or temporary entries".into(),
                    );
                    continue;
                }
                if !dry_run {
                    for file in files {
                        remove_if_present(&file)?;
                    }
                    match fs::remove_dir(entry.path()) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                    File::open(&self.root)?.sync_all()?;
                }
                result.removed_sha256.push(sha);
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
