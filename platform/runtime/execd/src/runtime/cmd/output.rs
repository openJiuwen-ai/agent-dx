//! Bounded capture owned by a fixed pool; completed results are immutable.

use super::super::activity::CommandActivityGuard;
use super::{complete_component, output_limit, BoundedBuffer, ExitState, COMMAND_RESULT_TRUNCATED};
use std::io::{self, PipeReader, PipeWriter, Read};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixDatagram;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

pub(super) const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(600);
const MAX_COLLECTORS: usize = 8;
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

struct CompletedOutput {
    buffer: BoundedBuffer,
    end: EndReason,
}

#[derive(Default)]
pub(super) struct CaptureState {
    completed: OnceLock<CompletedOutput>,
    total_bytes: AtomicU64,
    retained_bytes: AtomicUsize,
    truncated: AtomicBool,
    // This mutex only pairs the completion predicate with the condition variable.
    // Neither output conversion nor buffer copying runs under it.
    ready: Mutex<()>,
    changed: Condvar,
}

impl CaptureState {
    fn publish_progress(&self, buffer: &BoundedBuffer) {
        self.total_bytes
            .store(buffer.total_bytes, Ordering::Relaxed);
        self.truncated.store(buffer.truncated, Ordering::Relaxed);
        // A progress read that sees retained bytes must also see the total
        // that accounts for them, including the last batch before completion.
        self.retained_bytes
            .store(buffer.data.len(), Ordering::Release);
    }
}

#[derive(Clone)]
pub(super) struct Reader {
    pub(super) state: Arc<CaptureState>,
}

pub(super) struct Snapshot {
    pub(super) text: String,
    pub(super) total_bytes: u64,
    pub(super) retained_bytes: u64,
    pub(super) truncated: bool,
    pub(super) end: EndReason,
    pub(super) file: Option<super::super::command_output::OutputFile>,
    pub(super) error: Option<String>,
}

impl Reader {
    pub(super) fn is_complete(&self) -> bool {
        self.state.completed.get().is_some()
    }

    pub(super) fn wait_until(&self, deadline: Option<Instant>) -> Result<bool, &'static str> {
        if self.is_complete() {
            return Ok(true);
        }
        let mut guard = self
            .state
            .ready
            .lock()
            .map_err(|_| "command output state is poisoned")?;
        while !self.is_complete() {
            guard = if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Ok(false);
                }
                self.state
                    .changed
                    .wait_timeout(guard, remaining)
                    .map_err(|_| "command output state is poisoned")?
                    .0
            } else {
                self.state
                    .changed
                    .wait(guard)
                    .map_err(|_| "command output state is poisoned")?
            };
        }
        Ok(true)
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.state.retained_bytes.load(Ordering::Acquire)
    }

    pub(super) fn snapshot(
        &self,
        wait: bool,
        include_text: bool,
    ) -> Result<Snapshot, &'static str> {
        if wait {
            self.wait_until(None)?;
        }
        if let Some(completed) = self.state.completed.get() {
            return Ok(Snapshot {
                text: if include_text {
                    String::from_utf8_lossy(&completed.buffer.data).into_owned()
                } else {
                    String::new()
                },
                total_bytes: completed.buffer.total_bytes,
                retained_bytes: completed.buffer.data.len() as u64,
                truncated: completed.buffer.truncated,
                end: completed.end,
                file: completed.buffer.file.clone(),
                error: completed.buffer.error.clone(),
            });
        }
        // Running-command APIs return progress metadata, not partial output.
        Ok(Snapshot {
            text: String::new(),
            retained_bytes: self.retained_bytes() as u64,
            total_bytes: self.state.total_bytes.load(Ordering::Relaxed),
            truncated: self.state.truncated.load(Ordering::Relaxed),
            end: EndReason::Reading,
            file: None,
            error: None,
        })
    }
}

fn new_buffer(limit: usize) -> BoundedBuffer {
    BoundedBuffer {
        data: Vec::new(),
        total_bytes: 0,
        truncated: false,
        limit,
        spill: None,
        file: None,
        error: None,
    }
}

pub(super) fn empty_reader(limit_name: &str) -> Reader {
    let state = CaptureState::default();
    let _ = state.completed.set(CompletedOutput {
        buffer: new_buffer(output_limit(limit_name)),
        end: EndReason::Eof,
    });
    Reader {
        state: Arc::new(state),
    }
}

// Only the collector accesses the mutable buffer. Eviction drops the weak
// reference's target, allowing the collector to discard the buffer next turn.
#[derive(Clone)]
struct Completion {
    exit: Weak<ExitState>,
    // Pending output is still command activity, including after the shell exits.
    _activity: Arc<CommandActivityGuard>,
}

struct PendingPipe {
    pipe: PipeReader,
    state: Weak<CaptureState>,
    buffer: Option<BoundedBuffer>,
    deadline: Arc<OnceLock<Instant>>,
    completion: Option<Completion>,
}

impl Drop for PendingPipe {
    fn drop(&mut self) {
        ACTIVE_PIPES.fetch_sub(1, Ordering::AcqRel);
    }
}

enum Registration {
    Pipe(PendingPipe),
    Shutdown,
}

struct Collector {
    sender: mpsc::Sender<Registration>,
    wake: UnixDatagram,
}

impl Collector {
    fn new(index: usize) -> io::Result<Self> {
        let (wake, listener) = UnixDatagram::pair()?;
        wake.set_nonblocking(true)?;
        listener.set_nonblocking(true)?;
        let (sender, receiver) = mpsc::channel();
        std::thread::Builder::new()
            .name(format!("command-output-{index}"))
            .spawn(move || collect(receiver, listener))?;
        Ok(Self { sender, wake })
    }

    fn capture_pipe(
        &self,
        limit: usize,
        deadline: Arc<OnceLock<Instant>>,
        completion: Option<Completion>,
    ) -> io::Result<(Reader, PipeWriter)> {
        let (pipe, writer) = io::pipe()?;
        // SAFETY: pipe owns this descriptor for both calls. Only the read end
        // becomes nonblocking; child stdout/stderr retain blocking semantics.
        let flags = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_GETFL) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the owned descriptor is live and flags came from F_GETFL.
        if unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            return Err(io::Error::last_os_error());
        }
        let reader = Reader {
            state: Arc::new(CaptureState::default()),
        };
        ACTIVE_PIPES.fetch_add(1, Ordering::AcqRel);
        self.sender
            .send(Registration::Pipe(PendingPipe {
                pipe,
                state: Arc::downgrade(&reader.state),
                buffer: Some(new_buffer(limit)),
                deadline,
                completion,
            }))
            .map_err(|_| io::Error::other("command output collector stopped"))?;
        match self.wake.send(&[1]) {
            Ok(_) => {}
            // A full socket already has a wakeup pending. The receiver drains
            // wakeups before the registration queue so no registration is lost.
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error),
        }
        Ok((reader, writer))
    }
}

impl Drop for Collector {
    fn drop(&mut self) {
        let _ = self.sender.send(Registration::Shutdown);
        let _ = self.wake.send(&[1]);
    }
}

pub(super) fn capture_pipes(
    exit: &Arc<ExitState>,
    activity: &Arc<CommandActivityGuard>,
) -> io::Result<(Reader, Reader, PipeWriter, PipeWriter)> {
    static COLLECTORS: OnceLock<io::Result<Vec<Collector>>> = OnceLock::new();
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let collectors = COLLECTORS
        .get_or_init(|| {
            let count = std::thread::available_parallelism()
                .map_or(2, usize::from)
                .clamp(2, MAX_COLLECTORS);
            (0..count).map(Collector::new).collect()
        })
        .as_ref()
        .map_err(|error| io::Error::other(error.to_string()))?;
    // Keep a command's streams together and distribute commands over the pool.
    let collector = &collectors[NEXT.fetch_add(1, Ordering::Relaxed) % collectors.len()];
    let completion = Completion {
        exit: Arc::downgrade(exit),
        _activity: Arc::clone(activity),
    };
    let (stdout, stdout_writer) = collector.capture_pipe(
        output_limit("EXECD_COMMAND_STDOUT_LIMIT_BYTES"),
        Arc::clone(&exit.output_deadline),
        Some(completion.clone()),
    )?;
    let (stderr, stderr_writer) = collector.capture_pipe(
        output_limit("EXECD_COMMAND_STDERR_LIMIT_BYTES"),
        Arc::clone(&exit.output_deadline),
        Some(completion),
    )?;
    Ok((stdout, stderr, stdout_writer, stderr_writer))
}

impl PendingPipe {
    fn finish(&mut self, reason: EndReason) {
        let Some(mut buffer) = self.buffer.take() else {
            return;
        };
        let completion = self.completion.take();
        let exit = completion
            .as_ref()
            .and_then(|completion| completion.exit.upgrade());
        let Some(state) = self.state.upgrade() else {
            return;
        };
        match reason {
            EndReason::Deadline => {
                DRAIN_TIMEOUTS.fetch_add(1, Ordering::Relaxed);
            }
            EndReason::ReadError => {
                READ_ERRORS.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        if reason != EndReason::Eof && !buffer.truncated {
            buffer.truncated = true;
            COMMAND_RESULT_TRUNCATED.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(file) = buffer.spill.take() {
            if buffer.error.is_none() {
                let retained = if let Some(exit) = &exit {
                    super::super::command_output::retain_pending(
                        file,
                        buffer.total_bytes,
                        Arc::clone(&exit.output_retention),
                    )
                } else {
                    super::super::command_output::retain(file, buffer.total_bytes)
                };
                match retained {
                    Ok(file) => buffer.file = Some(file),
                    Err(error) => {
                        buffer.error = Some(format!("command output retention failed: {error}"))
                    }
                }
            }
        }
        if buffer.file.is_some() {
            let previous = buffer.data.len();
            buffer
                .data
                .truncate(super::super::command_output::FILE_PREVIEW_LIMIT);
            super::RETAINED_OUTPUT_BYTES.fetch_sub(previous - buffer.data.len(), Ordering::AcqRel);
            buffer.data.shrink_to_fit();
        }
        if reason == EndReason::ReadError && buffer.error.is_none() {
            buffer.error = Some("command output read failed".into());
        }
        state.publish_progress(&buffer);
        // Move the buffer without copying. Readers take this mutex only to
        // enter the completion wait; completed queries never acquire it.
        {
            let _guard = state.ready.lock().ok();
            let _ = state.completed.set(CompletedOutput {
                buffer,
                end: reason,
            });
            // Publish output before its version, then release result waiters.
            // A collector never takes a command publication or registry lock.
            if let Some(exit) = &exit {
                complete_component(exit);
            }
            state.changed.notify_all();
        }
    }

    fn expire(&mut self) {
        if self.buffer.is_none() {
            return;
        }
        if self.state.strong_count() == 0 {
            self.buffer = None;
            self.completion = None;
        } else if self.deadline.get().is_some_and(|at| Instant::now() >= *at) {
            // Retain bytes already queued when the deadline is observed.
            // One bounded, nonblocking batch cannot wait for a live writer.
            self.read_available();
            self.finish(EndReason::Deadline);
        }
    }

    fn read_ready(&mut self) -> bool {
        self.expire();
        self.read_available()
    }

    fn read_available(&mut self) -> bool {
        let mut chunk = [0u8; 65536];
        // Bound work per pipe while amortizing poll and progress publication.
        for _ in 0..32 {
            match self.pipe.read(&mut chunk) {
                Ok(0) => {
                    self.finish(EndReason::Eof);
                    return false;
                }
                Ok(size) => {
                    if let Some(buffer) = &mut self.buffer {
                        buffer.append(&chunk[..size]);
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    if let Some(buffer) = &mut self.buffer {
                        buffer.error = Some(format!("command output read failed: {error}"));
                    }
                    self.finish(EndReason::ReadError);
                    return false;
                }
            }
        }
        if let (Some(buffer), Some(state)) = (&self.buffer, self.state.upgrade()) {
            state.publish_progress(buffer);
        }
        true
    }
}

fn collect(receiver: mpsc::Receiver<Registration>, wake: UnixDatagram) {
    let mut pipes: Vec<PendingPipe> = Vec::new();
    let mut descriptors = Vec::new();
    loop {
        // Drain the socket before the queue: a racing enqueue either gets
        // consumed below or leaves a readable wakeup for the next poll.
        while wake.recv(&mut [0; 64]).is_ok() {}
        loop {
            match receiver.try_recv() {
                Ok(Registration::Pipe(pipe)) => pipes.push(pipe),
                Ok(Registration::Shutdown) => return,
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => return,
            }
        }
        descriptors.clear();
        descriptors.push(libc::pollfd {
            fd: wake.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        let mut capturing = false;
        for pipe in &mut pipes {
            pipe.expire();
            capturing |= pipe.buffer.is_some();
            descriptors.push(libc::pollfd {
                fd: pipe.pipe.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            });
        }
        let Ok(count) = libc::nfds_t::try_from(descriptors.len()) else {
            for pipe in &mut pipes {
                pipe.finish(EndReason::ReadError);
            }
            pipes.clear();
            continue;
        };
        // Periodic maintenance only while buffers can expire. Idle discarded
        // pipes and empty collectors sleep until registration or pipe activity.
        let timeout = if capturing { 20 } else { -1 };
        // SAFETY: descriptors has count initialized entries whose FDs remain
        // owned by this thread for the duration of poll and read.
        let ready = unsafe { libc::poll(descriptors.as_mut_ptr(), count, timeout) };
        if ready < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            for pipe in &mut pipes {
                pipe.finish(EndReason::ReadError);
            }
            pipes.clear();
            continue;
        }
        let mut index = 1;
        pipes.retain_mut(|pipe| {
            let events = descriptors[index].revents;
            index += 1;
            if events & libc::POLLNVAL != 0 {
                pipe.finish(EndReason::ReadError);
                false
            } else {
                events == 0 || pipe.read_ready()
            }
        });
    }
}

#[cfg(test)]
mod tests;
