//! Bounded command capture, independent of the lifetime of inherited pipe writers.

use super::{
    env_usize, output_limit, BoundedBuffer, COMMAND_RESULT_TRUNCATED, DEFAULT_REGISTRY_MAX_RECORDS,
};
use std::io::{self, PipeReader, PipeWriter, Read};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

pub(super) const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
static ACTIVE_PIPES: AtomicUsize = AtomicUsize::new(0);
static DRAIN_TIMEOUTS: AtomicU64 = AtomicU64::new(0);
static READ_ERRORS: AtomicU64 = AtomicU64::new(0);

pub(super) fn metrics() -> (usize, u64, u64) {
    (
        ACTIVE_PIPES.load(Ordering::Relaxed),
        DRAIN_TIMEOUTS.load(Ordering::Relaxed),
        READ_ERRORS.load(Ordering::Relaxed),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EndReason {
    Reading,
    Eof,
    Deadline,
    ReadError,
}

impl EndReason {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Reading => "reading",
            Self::Eof => "eof",
            Self::Deadline => "deadline",
            Self::ReadError => "read_error",
        }
    }
}

pub(super) struct Capture {
    pub(super) buffer: BoundedBuffer,
    end: EndReason,
}

impl Capture {
    fn finish(&mut self, reason: EndReason) {
        if self.end != EndReason::Reading {
            return;
        }
        self.end = reason;
        match reason {
            EndReason::Deadline => {
                DRAIN_TIMEOUTS.fetch_add(1, Ordering::Relaxed);
            }
            EndReason::ReadError => {
                READ_ERRORS.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        if reason != EndReason::Eof && !self.buffer.truncated {
            self.buffer.truncated = true;
            COMMAND_RESULT_TRUNCATED.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn expire(&mut self, deadline: &OnceLock<Instant>) {
        if deadline.get().is_some_and(|at| Instant::now() >= *at) {
            self.finish(EndReason::Deadline);
        }
    }
}

#[derive(Clone)]
pub(super) struct Reader {
    pub(super) buf: Arc<Mutex<Capture>>,
    deadline: Arc<OnceLock<Instant>>,
}

pub(super) struct Snapshot {
    pub(super) text: String,
    pub(super) total_bytes: u64,
    pub(super) retained_bytes: u64,
    pub(super) truncated: bool,
    pub(super) end: EndReason,
}

impl Reader {
    pub(super) fn snapshot(
        &self,
        wait: bool,
        include_text: bool,
    ) -> Result<Snapshot, &'static str> {
        loop {
            let mut capture = self
                .buf
                .lock()
                .map_err(|_| "command output state is poisoned")?;
            capture.expire(&self.deadline);
            if !wait || capture.end != EndReason::Reading {
                return Ok(Snapshot {
                    text: if include_text {
                        String::from_utf8_lossy(&capture.buffer.data).into_owned()
                    } else {
                        String::new()
                    },
                    total_bytes: capture.buffer.total_bytes,
                    retained_bytes: capture.buffer.data.len() as u64,
                    truncated: capture.buffer.truncated,
                    end: capture.end,
                });
            }
            let deadline = self
                .deadline
                .get()
                .ok_or("command output deadline is unavailable")?;
            let remaining = deadline.saturating_duration_since(Instant::now());
            drop(capture);
            std::thread::sleep(remaining.min(Duration::from_millis(10)));
        }
    }
}

fn new_reader(limit_name: &str, deadline: Arc<OnceLock<Instant>>, end: EndReason) -> Reader {
    Reader {
        buf: Arc::new(Mutex::new(Capture {
            buffer: BoundedBuffer {
                data: Vec::new(),
                total_bytes: 0,
                truncated: false,
                limit: output_limit(limit_name),
            },
            end,
        })),
        deadline,
    }
}

pub(super) fn empty_reader(limit_name: &str) -> Reader {
    new_reader(limit_name, Arc::new(OnceLock::new()), EndReason::Eof)
}

// Result eviction must release the capture buffer even if a descendant keeps
// the pipe open. The collector retains only a weak reference to that buffer.
struct PendingPipe {
    pipe: PipeReader,
    capture: Weak<Mutex<Capture>>,
    deadline: Arc<OnceLock<Instant>>,
}

impl Drop for PendingPipe {
    fn drop(&mut self) {
        ACTIVE_PIPES.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(super) fn has_capacity() -> bool {
    ACTIVE_PIPES.load(Ordering::Acquire).saturating_add(2)
        <= env_usize(
            "EXECD_COMMAND_REGISTRY_MAX_RECORDS",
            DEFAULT_REGISTRY_MAX_RECORDS,
        )
        .saturating_mul(2)
}

pub(super) fn capture_pipe(
    limit_name: &str,
    deadline: Arc<OnceLock<Instant>>,
) -> io::Result<(Reader, PipeWriter)> {
    static COLLECTOR: OnceLock<io::Result<mpsc::Sender<PendingPipe>>> = OnceLock::new();
    let sender = COLLECTOR
        .get_or_init(|| {
            let (sender, receiver) = mpsc::channel();
            std::thread::Builder::new()
                .name("command-output".into())
                .spawn(move || collect(receiver))?;
            Ok(sender)
        })
        .as_ref()
        .map_err(|error| io::Error::other(error.to_string()))?;
    let (pipe, writer) = io::pipe()?;
    // SAFETY: pipe owns this valid descriptor for both calls. Only the read end
    // becomes nonblocking; the child retains normal blocking stdout/stderr.
    let flags = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the owned read descriptor is still live and flags came from F_GETFL.
    if unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let reader = new_reader(limit_name, Arc::clone(&deadline), EndReason::Reading);
    ACTIVE_PIPES.fetch_add(1, Ordering::AcqRel);
    sender
        .send(PendingPipe {
            pipe,
            capture: Arc::downgrade(&reader.buf),
            deadline,
        })
        .map_err(|_| io::Error::other("command output collector stopped"))?;
    Ok((reader, writer))
}

impl PendingPipe {
    fn update(&self, bytes: &[u8], end: EndReason) {
        if let Some(capture) = self.capture.upgrade() {
            if let Ok(mut capture) = capture.lock() {
                capture.expire(&self.deadline);
                if capture.end == EndReason::Reading {
                    if !bytes.is_empty() {
                        capture.buffer.append(bytes);
                    }
                    if end != EndReason::Reading {
                        capture.finish(end);
                    }
                }
            }
        }
    }

    fn read_ready(&mut self) -> bool {
        let mut chunk = [0u8; 8192];
        // Bound work per ready pipe so a continuously writing descendant cannot
        // prevent other commands from draining or finalizing their output.
        for _ in 0..32 {
            match self.pipe.read(&mut chunk) {
                Ok(0) => {
                    self.update(&[], EndReason::Eof);
                    return false;
                }
                Ok(size) => self.update(&chunk[..size], EndReason::Reading),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.update(&[], EndReason::ReadError);
                    return false;
                }
            }
        }
        true
    }
}

fn collect(receiver: mpsc::Receiver<PendingPipe>) {
    let mut pipes: Vec<PendingPipe> = Vec::new();
    loop {
        if pipes.is_empty() {
            match receiver.recv() {
                Ok(pipe) => pipes.push(pipe),
                Err(_) => return,
            }
        }
        pipes.extend(receiver.try_iter());
        let mut descriptors: Vec<_> = pipes
            .iter()
            .map(|pipe| libc::pollfd {
                fd: pipe.pipe.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            })
            .collect();
        let Ok(count) = libc::nfds_t::try_from(descriptors.len()) else {
            for pipe in &pipes {
                pipe.update(&[], EndReason::ReadError);
            }
            pipes.clear();
            continue;
        };
        // SAFETY: descriptors contains count initialized pollfd entries and
        // every pipe stays owned by this thread throughout poll and read.
        let ready = unsafe { libc::poll(descriptors.as_mut_ptr(), count, 20) };
        if ready < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            for pipe in &pipes {
                pipe.update(&[], EndReason::ReadError);
            }
            pipes.clear();
            continue;
        }
        let mut index = 0;
        pipes.retain_mut(|pipe| {
            pipe.update(&[], EndReason::Reading);
            let events = descriptors[index].revents;
            index += 1;
            if events & libc::POLLNVAL != 0 {
                pipe.update(&[], EndReason::ReadError);
                false
            } else {
                events == 0 || pipe.read_ready()
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::fd::OwnedFd;

    #[test]
    fn eof_and_size_truncation_are_independent() {
        let deadline = Arc::new(OnceLock::new());
        let (reader, mut writer) =
            capture_pipe("EXECD_COMMAND_STDOUT_LIMIT_BYTES", Arc::clone(&deadline)).unwrap();
        reader.buf.lock().unwrap().buffer.limit = 4;
        writer.write_all(b"abcdefgh").unwrap();
        drop(writer);
        deadline.set(Instant::now() + DRAIN_TIMEOUT).unwrap();
        let result = reader.snapshot(true, true).unwrap();
        assert_eq!(result.text, "abcd");
        assert_eq!(result.total_bytes, 8);
        assert_eq!(result.end.as_str(), "eof");
        assert!(result.truncated);
    }

    #[test]
    fn read_error_is_not_reported_as_eof() {
        // A real read from a directory fails with EISDIR. Keep sole ownership
        // of the descriptor instead of closing an FD under the collector.
        let directory = tempfile::tempdir().unwrap();
        let fd: OwnedFd = std::fs::File::open(directory.path()).unwrap().into();
        let deadline = Arc::new(OnceLock::new());
        let reader = new_reader(
            "EXECD_COMMAND_STDOUT_LIMIT_BYTES",
            Arc::clone(&deadline),
            EndReason::Reading,
        );
        ACTIVE_PIPES.fetch_add(1, Ordering::AcqRel);
        let mut pending = PendingPipe {
            pipe: PipeReader::from(fd),
            capture: Arc::downgrade(&reader.buf),
            deadline,
        };
        assert!(!pending.read_ready());
        let result = reader.snapshot(false, true).unwrap();
        assert_eq!(result.end.as_str(), "read_error");
        assert!(result.truncated);
    }
}
