use super::{pb, View};
use futures_util::{stream, Stream};
use prost::Message;
use std::{collections::VecDeque, pin::Pin, sync::Arc};
use tokio::sync::{watch, Mutex, Notify};
use tonic::Status;

pub(super) const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_HISTORY_BYTES: usize = 32 * 1024 * 1024;
const MAX_HISTORY_UPDATES: usize = 8192;
const MAX_HISTORY_FRAMES: usize = 4096;

pub type EnvironmentStream =
    Pin<Box<dyn Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send>>;

struct Entry {
    frame: Option<Arc<pb::EnvironmentDirectoryFrame>>,
    updates: usize,
    bytes: usize,
}

#[derive(Default)]
pub(super) struct History {
    entries: VecDeque<Entry>,
    next: u64,
    bytes: usize,
    updates: usize,
}

impl History {
    pub(super) fn publish(&mut self, frame: pb::EnvironmentDirectoryFrame) {
        let bytes = frame.encoded_len();
        let entry = if bytes > MAX_FRAME_BYTES {
            // Keep a cursor for the rejected frame so a reader cannot skip it.
            Entry {
                frame: None,
                updates: 0,
                bytes: 0,
            }
        } else {
            Entry {
                updates: frame.upserts.len() + frame.deleted.len(),
                frame: Some(Arc::new(frame)),
                bytes,
            }
        };
        self.updates += entry.updates;
        self.bytes += entry.bytes;
        self.entries.push_back(entry);
        self.next += 1;
        // Retain an oversized singleton within the hard limit. Empty frames
        // still account for a cursor and memory in the frame-count limit.
        while self.entries.len() > 1
            && (self.bytes > MAX_HISTORY_BYTES
                || self.updates > MAX_HISTORY_UPDATES
                || self.entries.len() > MAX_HISTORY_FRAMES)
        {
            if let Some(entry) = self.entries.pop_front() {
                self.bytes -= entry.bytes;
                self.updates -= entry.updates;
            }
        }
    }

    pub(super) fn cursor(&self) -> u64 {
        self.next
    }

    fn read(&self, cursor: u64) -> Result<Option<Arc<pb::EnvironmentDirectoryFrame>>, Box<Status>> {
        if cursor == self.next {
            return Ok(None);
        }
        let oldest = self.next - self.entries.len() as u64;
        let offset = cursor
            .checked_sub(oldest)
            .and_then(|offset| usize::try_from(offset).ok());
        let entry = offset
            .and_then(|offset| self.entries.get(offset))
            .ok_or_else(|| {
                Status::out_of_range("environment history lost; resubscribe for full snapshot")
            })?;
        entry
            .frame
            .clone()
            .map(Some)
            .ok_or_else(|| Box::new(frame_too_large()))
    }
}

pub(super) fn frame_too_large() -> Status {
    Status::resource_exhausted("environment directory frame exceeds 64 MiB encoded hard limit")
}

pub(super) fn subscriber(
    view: Arc<Mutex<View>>,
    changed: Arc<Notify>,
    full: pb::EnvironmentDirectoryFrame,
    cursor: u64,
    closing: watch::Receiver<bool>,
) -> EnvironmentStream {
    // Tonic backpressure stops the cursor here. A blocked subscriber retains
    // no private backlog, and only clones the next frame when asked for it.
    Box::pin(stream::unfold(
        Some((view, changed, Some(full), cursor, closing)),
        |state| async move {
            let (view, changed, full, mut cursor, mut closing) = state?;
            if *closing.borrow() {
                return None;
            }
            if let Some(full) = full {
                return Some((Ok(full), Some((view, changed, None, cursor, closing))));
            }
            loop {
                let ready = changed.notified();
                tokio::pin!(ready);
                ready.as_mut().enable();
                let next = view.lock().await.environment_history.read(cursor);
                match next {
                    Ok(Some(frame)) => {
                        cursor += 1;
                        break Some((
                            Ok(frame.as_ref().clone()),
                            Some((view.clone(), changed.clone(), None, cursor, closing)),
                        ));
                    }
                    Err(error) => break Some((Err(*error), None)),
                    Ok(None) => tokio::select! {
                        _ = closing.wait_for(|value| *value) => break None,
                        _ = ready => {},
                    },
                }
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_keeps_small_frames_and_detects_a_weighted_gap() {
        let mut history = History::default();
        for _ in 0..100 {
            history.publish(pb::EnvironmentDirectoryFrame::default());
        }
        assert!(history.read(0).unwrap().is_some());
        let large = pb::EnvironmentDirectoryFrame {
            deleted: vec!["id".into(); MAX_HISTORY_UPDATES + 1],
            ..Default::default()
        };
        history.publish(large);
        assert_eq!(
            history.read(99).unwrap_err().code(),
            tonic::Code::OutOfRange
        );
        assert!(history.read(100).unwrap().is_some());
        assert!(history.read(history.cursor()).unwrap().is_none());
        history.publish(pb::EnvironmentDirectoryFrame::default());
        assert_eq!(
            history.read(100).unwrap_err().code(),
            tonic::Code::OutOfRange
        );
    }
}
