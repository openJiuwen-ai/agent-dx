//! File-backed command output. Only bounded previews enter JSON responses.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::{mpsc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tempfile::{NamedTempFile, TempPath};

pub(super) const FILE_PREVIEW_LIMIT: usize = 64 * 1024;

const RETENTION: Duration = Duration::from_secs(30 * 60);

#[derive(Clone)]
pub(super) struct OutputFile {
    pub path: String,
    pub size: u64,
    pub expires_at_ms: u64,
}

impl OutputFile {
    pub fn value(&self) -> rmpv::Value {
        super::codec::map_value(vec![
            ("path", self.path.clone().into()),
            ("size", self.size.into()),
            ("expires_at_ms", self.expires_at_ms.into()),
        ])
    }
}

type RetainedFile = (Instant, TempPath);

fn cleanup(receiver: mpsc::Receiver<RetainedFile>) {
    let mut files: VecDeque<RetainedFile> = VecDeque::new();
    loop {
        while files
            .front()
            .is_some_and(|(expiry, _)| Instant::now() >= *expiry)
        {
            // Dropping TempPath unlinks the file; no command/registry lock is held.
            files.pop_front();
        }
        let wait = files
            .front()
            .map_or(Duration::from_secs(60), |(expiry, _)| {
                expiry.saturating_duration_since(Instant::now())
            });
        match receiver.recv_timeout(wait) {
            Ok(file) => files.push_back(file),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
    }
}

pub(super) fn temporary() -> io::Result<NamedTempFile> {
    tempfile::Builder::new()
        .prefix("adx-command-output-")
        .tempfile()
}

pub(super) fn retain(file: NamedTempFile, size: u64) -> io::Result<OutputFile> {
    static CLEANUP: OnceLock<io::Result<mpsc::Sender<RetainedFile>>> = OnceLock::new();
    let sender = CLEANUP.get_or_init(|| {
        let (sender, receiver) = mpsc::channel();
        std::thread::Builder::new()
            .name("command-output-cleanup".into())
            .spawn(move || cleanup(receiver))?;
        Ok(sender)
    });
    let sender = sender
        .as_ref()
        .map_err(|error| io::Error::other(error.to_string()))?;
    let output = OutputFile {
        path: file.path().to_string_lossy().into_owned(),
        size,
        expires_at_ms: (SystemTime::now() + RETENTION)
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_millis() as u64,
    };
    sender
        .send((Instant::now() + RETENTION, file.into_temp_path()))
        .map_err(|_| io::Error::other("command output cleanup is unavailable"))?;
    Ok(output)
}

pub(super) struct CapturedOutput {
    pub text: String,
    pub file: Option<OutputFile>,
    pub size: u64,
}

pub(super) fn capture(file: &mut File, limit: usize) -> io::Result<CapturedOutput> {
    let size = file.metadata()?.len();
    file.seek(SeekFrom::Start(0))?;
    let count = if size > limit as u64 {
        limit.min(FILE_PREVIEW_LIMIT)
    } else {
        size as usize
    };
    let mut preview = Vec::new();
    preview.try_reserve_exact(count).map_err(io::Error::other)?;
    (&mut *file).take(count as u64).read_to_end(&mut preview)?;
    if preview.len() != count {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "command output file became shorter",
        ));
    }
    let reference = if size > limit as u64 {
        let mut snapshot = temporary()?;
        snapshot.write_all(&preview)?;
        // A descendant may still own the original writer. Copy only the observed
        // bytes so downloads see an immutable result, even if it writes later.
        let remaining = size - count as u64;
        if io::copy(&mut (&mut *file).take(remaining), &mut snapshot)? != remaining {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "command output file became shorter",
            ));
        }
        Some(retain(snapshot, size)?)
    } else {
        None
    };
    Ok(CapturedOutput {
        text: String::from_utf8_lossy(&preview).into_owned(),
        file: reference,
        size,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn boundary_and_file_snapshot_preserve_all_bytes() {
        let mut source = tempfile::tempfile().unwrap();
        source.write_all(b"abcd").unwrap();
        let inline = capture(&mut source, 4).unwrap();
        assert_eq!(inline.text, "abcd");
        assert!(inline.file.is_none());
        source.write_all(b"ef").unwrap();
        let output = capture(&mut source, 4).unwrap();
        let file = output.file.unwrap();
        assert_eq!(output.text, "abcd");
        assert_eq!(file.size, 6);
        source.write_all(b"late").unwrap();
        assert_eq!(std::fs::read(&file.path).unwrap(), b"abcdef");
    }

    #[test]
    fn large_files_do_not_duplicate_the_inline_limit_in_responses() {
        let mut source = tempfile::tempfile().unwrap();
        source.set_len(4 * 1024 * 1024 + 1).unwrap();
        let output = capture(&mut source, 4 * 1024 * 1024).unwrap();
        assert_eq!(output.text.len(), FILE_PREVIEW_LIMIT);
        assert_eq!(output.file.unwrap().size, 4 * 1024 * 1024 + 1);
    }

    #[test]
    fn unreadable_output_is_an_error_instead_of_empty_success() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = File::open(directory.path()).unwrap();
        assert!(capture(&mut file, 1024).is_err());
    }

    #[test]
    fn cleanup_unlinks_expired_files() {
        let file = temporary().unwrap();
        let path = file.path().to_owned();
        let (sender, receiver) = mpsc::channel();
        sender
            .send((Instant::now(), file.into_temp_path()))
            .unwrap();
        let worker = std::thread::spawn(move || cleanup(receiver));
        let deadline = Instant::now() + Duration::from_secs(5);
        while path.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        // Keep the sender alive: removal must be expiry, not worker shutdown.
        assert!(!path.exists());
        drop(sender);
        worker.join().unwrap();
    }
}
