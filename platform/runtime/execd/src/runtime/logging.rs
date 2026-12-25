//! Runtime diagnostics must never wait for the container log consumer.
use std::fmt::{self, Write as _};
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Mutex, OnceLock};
use std::time::{Duration, Instant};

const MAX_LINE: usize = 1024;
const WRITER_STACK: usize = 128 * 1024;
const RETRY_DELAY: Duration = Duration::from_secs(1);
type Sender = mpsc::SyncSender<Record>;

// Initialize only after the startup barrier, and only for streams actually used.
// The queues and their threads are process state retained across checkpoint.
static STDOUT: LogStream = LogStream::new();
static STDERR: LogStream = LogStream::new();
pub(super) static STDOUT_DROPPED: AtomicU64 = AtomicU64::new(0);
pub(super) static STDERR_DROPPED: AtomicU64 = AtomicU64::new(0);
pub(super) static ACCESS_DROPPED: AtomicU64 = AtomicU64::new(0);

struct LogStream {
    ready: OnceLock<Sender>,
    retry_after: Mutex<Option<Instant>>,
}

impl LogStream {
    const fn new() -> Self {
        Self {
            ready: OnceLock::new(),
            retry_after: Mutex::new(None),
        }
    }

    fn sender(
        &self,
        now: impl FnOnce() -> Instant,
        start: impl FnOnce() -> Option<Sender>,
    ) -> Option<&Sender> {
        if let Some(sender) = self.ready.get() {
            return Some(sender);
        }
        // Only one producer attempts startup. Others drop the current record.
        let mut retry_after = self.retry_after.try_lock().ok()?;
        if let Some(sender) = self.ready.get() {
            return Some(sender);
        }
        let now = now();
        if retry_after.is_some_and(|deadline| now < deadline) {
            return None;
        }
        let Some(sender) = start() else {
            *retry_after = Some(now + RETRY_DELAY);
            return None;
        };
        Some(self.ready.get_or_init(|| sender))
    }
}

#[derive(Clone, Copy)]
pub(super) enum Level {
    Access,
    Info,
    Warn,
    Error,
}

impl Level {
    fn dropped(self) {
        match self {
            Self::Access | Self::Info => &STDOUT_DROPPED,
            Self::Warn | Self::Error => &STDERR_DROPPED,
        }
        .fetch_add(1, Ordering::Relaxed);
        if matches!(self, Self::Access) {
            ACCESS_DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }
}

// Limit formatting itself, including when an error contains a large string.
struct Line(String);
impl fmt::Write for Line {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let remaining = MAX_LINE - self.0.len();
        if text.len() > remaining {
            self.0
                .push_str(&text[..text.floor_char_boundary(remaining)]);
            return Err(fmt::Error);
        }
        self.0.push_str(text);
        Ok(())
    }
}

struct Record {
    queued: Instant,
    level: Level,
    line: Box<str>,
    trace: String,
}

pub(super) fn log(level: Level, args: fmt::Arguments<'_>) {
    let (sender, label) = match level {
        Level::Access | Level::Info => (
            STDOUT.sender(Instant::now, || writer("execd-stdout", 64, io::stdout())),
            "INFO",
        ),
        Level::Warn | Level::Error => (
            STDERR.sender(Instant::now, || writer("execd-stderr", 16, io::stderr())),
            if matches!(level, Level::Warn) {
                "WARN"
            } else {
                "ERROR"
            },
        ),
    };
    let Some(sender) = sender else {
        level.dropped();
        return;
    };
    let mut line = Line(String::with_capacity(160));
    let _ = write!(line, "[{} {label}] {args}", super::format_local_timestamp());
    let record = Record {
        queued: Instant::now(),
        level,
        line: line.0.into_boxed_str(),
        trace: super::trace_suffix(),
    };
    if sender.try_send(record).is_err() {
        level.dropped();
    }
}

fn writer(name: &str, capacity: usize, mut output: impl Write + Send + 'static) -> Option<Sender> {
    let (sender, receiver) = mpsc::sync_channel::<Record>(capacity);
    std::thread::Builder::new()
        .name(name.into())
        .stack_size(WRITER_STACK)
        .spawn(move || {
            for record in receiver {
                let started = Instant::now();
                if writeln!(output, "{}{}", record.line, record.trace).is_err() {
                    record.level.dropped();
                }
                // Never report a slow stderr write through its own queue.
                let elapsed = started.elapsed();
                if matches!(record.level, Level::Access | Level::Info)
                    && elapsed >= Duration::from_secs(1)
                {
                    execd_warn!(
                        "[execd-access] slow stdout queue_us={} write_us={}{}",
                        started.duration_since(record.queued).as_micros(),
                        elapsed.as_micros(),
                        record.trace
                    );
                }
            }
        })
        .ok()
        .map(|_| sender)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_writer_retries_after_backoff_and_reuses_the_sender() {
        let stream = LogStream::new();
        let mut now = Instant::now();
        for _ in 0..2 {
            assert!(stream.sender(|| now, || None).is_none());
            assert!(stream
                .sender(|| now + RETRY_DELAY / 2, || panic!("retried too early"))
                .is_none());
            now += RETRY_DELAY;
        }

        let (tx, _rx) = mpsc::sync_channel(1);
        let recovered = stream.sender(|| now, || Some(tx)).unwrap();
        let cached = stream
            .sender(
                || panic!("read clock on fast path"),
                || panic!("started twice"),
            )
            .unwrap();
        assert!(std::ptr::eq(recovered, cached));
    }

    #[test]
    fn concurrent_log_does_not_wait_for_or_duplicate_writer_start() {
        let stream = LogStream::new();
        let (started, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        std::thread::scope(|scope| {
            let shared = &stream;
            let first = scope.spawn(move || {
                shared.sender(Instant::now, || {
                    started.send(()).unwrap();
                    resume.recv_timeout(Duration::from_secs(5)).unwrap();
                    Some(mpsc::sync_channel(1).0)
                })
            });
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            let second = stream.sender(Instant::now, || panic!("started twice"));
            release.send(()).unwrap();
            assert!(second.is_none());
            assert!(first.join().unwrap().is_some());
        });
    }

    #[test]
    fn caps_formatted_log_at_utf8_boundary() {
        let mut line = Line(String::new());
        let prefix = "x".repeat(MAX_LINE - 1);
        assert!(write!(line, "{prefix}界more").is_err());
        assert_eq!(line.0, prefix);
    }
}
