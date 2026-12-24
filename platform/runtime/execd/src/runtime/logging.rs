//! Runtime diagnostics must never wait for the container log consumer.
use std::fmt::{self, Write as _};
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, LazyLock};
use std::time::{Duration, Instant};

const MAX_LINE: usize = 1024;
const WRITER_STACK: usize = 128 * 1024;
type Sender = LazyLock<Option<mpsc::SyncSender<Record>>>;

// Initialize only after the startup barrier, and only for streams actually used.
// The queues and their threads are process state retained across checkpoint.
static STDOUT: Sender = LazyLock::new(|| writer("execd-stdout", 64, io::stdout()));
static STDERR: Sender = LazyLock::new(|| writer("execd-stderr", 16, io::stderr()));
pub(super) static STDOUT_DROPPED: AtomicU64 = AtomicU64::new(0);
pub(super) static STDERR_DROPPED: AtomicU64 = AtomicU64::new(0);
pub(super) static ACCESS_DROPPED: AtomicU64 = AtomicU64::new(0);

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
        Level::Access | Level::Info => (&STDOUT, "INFO"),
        Level::Warn => (&STDERR, "WARN"),
        Level::Error => (&STDERR, "ERROR"),
    };
    let Some(sender) = sender.as_ref() else {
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

fn writer(
    name: &str,
    capacity: usize,
    mut output: impl Write + Send + 'static,
) -> Option<mpsc::SyncSender<Record>> {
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
    fn caps_formatted_log_at_utf8_boundary() {
        let mut line = Line(String::new());
        let prefix = "x".repeat(MAX_LINE - 1);
        assert!(write!(line, "{prefix}界more").is_err());
        assert_eq!(line.0, prefix);
    }
}
