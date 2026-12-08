//! Byte-bounded directory transfers. A multipart batch has one visible commit.
use crate::control::{self as pb, directory_batch::Phase};
use prost::Message;
use tonic::Status;

/// Malformed transfers and entries that cannot fit the existing RPC limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    InvalidBatch,
    EntryTooLarge,
    FrameTooLarge,
}

impl From<Error> for Status {
    fn from(error: Error) -> Self {
        match error {
            Error::InvalidBatch => Status::data_loss(
                "invalid environment directory batch boundary, identity, order or size",
            ),
            Error::EntryTooLarge => Status::resource_exhausted(
                "environment directory entry exceeds 64 MiB encoded hard limit",
            ),
            Error::FrameTooLarge => {
                Status::resource_exhausted("environment directory frame exceeds 64 MiB")
            }
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::InvalidBatch => "invalid environment directory batch",
            Self::EntryTooLarge => "environment directory entry exceeds 64 MiB",
            Self::FrameTooLarge => "environment directory frame exceeds 64 MiB",
        })
    }
}
impl std::error::Error for Error {}

pub const TARGET_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

fn item_bytes(len: usize) -> usize {
    1 + prost::length_delimiter_len(len) + len
}

fn payload_bytes(frame: &pb::EnvironmentDirectoryFrame) -> usize {
    frame
        .upserts
        .iter()
        .map(|entry| item_bytes(entry.encoded_len()))
        .sum::<usize>()
        + frame
            .deleted
            .iter()
            .map(|id| item_bytes(id.len()))
            .sum::<usize>()
}

/// Split a committed version without changing its revision boundary. Small
/// deltas stay atomic. Snapshots always have an explicit begin and end.
/// Returns ResourceExhausted if an individual entry cannot fit the hard limit.
pub fn split(
    frame: pb::EnvironmentDirectoryFrame,
) -> Result<Vec<pb::EnvironmentDirectoryFrame>, Error> {
    if !frame.reset && frame.encoded_len() <= TARGET_BYTES {
        return Ok(vec![frame]);
    }
    let batch = pb::DirectoryBatch {
        id: frame.revision,
        index: 0,
        phase: Phase::Begin as i32,
        updates: (frame.upserts.len() + frame.deleted.len()) as u64,
        payload_bytes: payload_bytes(&frame) as u64,
    };
    let header = pb::EnvironmentDirectoryFrame {
        epoch: frame.epoch,
        revision: frame.revision,
        base_revision: frame.base_revision,
        reset: frame.reset,
        batch: Some(batch),
        ..Default::default()
    };
    let mut frames = vec![header.clone()];
    let mut chunk = header.clone();
    let mut bytes = 0;
    // Reserve the maximum encoded header, including a full-width index.
    let mut largest_header = header.clone();
    if let Some(batch) = &mut largest_header.batch {
        batch.index = u64::MAX;
        batch.phase = Phase::Chunk as i32;
    }
    let overhead = largest_header.encoded_len();
    for entry in frame.upserts {
        let size = item_bytes(entry.encoded_len());
        append_chunk(&mut frames, &mut chunk, &header, &mut bytes, size, overhead)?;
        chunk.upserts.push(entry);
    }
    for id in frame.deleted {
        let size = item_bytes(id.len());
        append_chunk(&mut frames, &mut chunk, &header, &mut bytes, size, overhead)?;
        chunk.deleted.push(id);
    }
    if bytes > 0 {
        push_chunk(&mut frames, chunk);
    }
    let mut end = header;
    if let Some(batch) = &mut end.batch {
        batch.index = frames.len() as u64;
        batch.phase = Phase::End as i32;
    }
    frames.push(end);
    Ok(frames)
}

fn push_chunk(
    frames: &mut Vec<pb::EnvironmentDirectoryFrame>,
    mut chunk: pb::EnvironmentDirectoryFrame,
) {
    if let Some(batch) = &mut chunk.batch {
        batch.index = frames.len() as u64;
        batch.phase = Phase::Chunk as i32;
    }
    frames.push(chunk);
}

fn append_chunk(
    frames: &mut Vec<pb::EnvironmentDirectoryFrame>,
    chunk: &mut pb::EnvironmentDirectoryFrame,
    header: &pb::EnvironmentDirectoryFrame,
    bytes: &mut usize,
    size: usize,
    overhead: usize,
) -> Result<(), Error> {
    if size + overhead > MAX_FRAME_BYTES {
        return Err(Error::EntryTooLarge);
    }
    if *bytes > 0 && *bytes + size + overhead > TARGET_BYTES {
        push_chunk(frames, std::mem::replace(chunk, header.clone()));
        *bytes = 0;
    }
    *bytes += size;
    Ok(())
}

#[derive(Default)]
pub struct Assembly {
    pending: Option<pb::EnvironmentDirectoryFrame>,
    index: u64,
    bytes: u64,
    updates: u64,
}

impl Assembly {
    pub fn is_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Returns a complete logical batch only at end. On any malformed frame the
    /// temporary batch is released; a caller must end the subscription.
    pub fn push(
        &mut self,
        frame: pb::EnvironmentDirectoryFrame,
    ) -> Result<Option<pb::EnvironmentDirectoryFrame>, Error> {
        let result = self.accept(frame);
        if result.is_err() {
            self.pending = None;
        }
        result
    }

    fn accept(
        &mut self,
        mut frame: pb::EnvironmentDirectoryFrame,
    ) -> Result<Option<pb::EnvironmentDirectoryFrame>, Error> {
        if frame.encoded_len() > MAX_FRAME_BYTES {
            return Err(Error::FrameTooLarge);
        }
        let Some(batch) = frame.batch else {
            if self.pending.is_some() {
                return Err(invalid());
            }
            return Ok(Some(frame));
        };
        let phase = Phase::try_from(batch.phase).map_err(|_| invalid())?;
        if frame.epoch == 0 || frame.revision == 0 || batch.id != frame.revision {
            return Err(invalid());
        }
        if phase == Phase::Begin {
            if batch.index != 0
                || !frame.upserts.is_empty()
                || !frame.deleted.is_empty()
                || (frame.reset && frame.base_revision != 0)
                || (!frame.reset && frame.revision <= frame.base_revision)
            {
                return Err(invalid());
            }
            // A new full snapshot may replace an unfinished transfer.
            if self.pending.is_some() && !frame.reset {
                return Err(invalid());
            }
            self.pending = Some(frame);
            self.index = 1;
            self.bytes = 0;
            self.updates = 0;
            return Ok(None);
        }
        let pending = self.pending.as_mut().ok_or_else(invalid)?;
        let expected = pending.batch.as_ref().ok_or_else(invalid)?;
        if (
            frame.epoch,
            frame.revision,
            frame.base_revision,
            frame.reset,
        ) != (
            pending.epoch,
            pending.revision,
            pending.base_revision,
            pending.reset,
        ) || batch.id != expected.id
            || batch.index != self.index
            || batch.updates != expected.updates
            || batch.payload_bytes != expected.payload_bytes
        {
            return Err(invalid());
        }
        self.index = self.index.checked_add(1).ok_or_else(invalid)?;
        match phase {
            Phase::Chunk => {
                let bytes = payload_bytes(&frame) as u64;
                let updates = (frame.upserts.len() + frame.deleted.len()) as u64;
                self.bytes = self.bytes.checked_add(bytes).ok_or_else(invalid)?;
                self.updates = self.updates.checked_add(updates).ok_or_else(invalid)?;
                if updates == 0
                    || self.bytes > expected.payload_bytes
                    || self.updates > expected.updates
                {
                    return Err(invalid());
                }
                pending.upserts.append(&mut frame.upserts);
                pending.deleted.append(&mut frame.deleted);
                Ok(None)
            }
            Phase::End => {
                if !frame.upserts.is_empty()
                    || !frame.deleted.is_empty()
                    || self.bytes != expected.payload_bytes
                    || self.updates != expected.updates
                {
                    return Err(invalid());
                }
                let mut complete = self.pending.take().ok_or_else(invalid)?;
                complete.batch = None;
                Ok(Some(complete))
            }
            Phase::Begin => Err(invalid()),
        }
    }
}

fn invalid() -> Error {
    Error::InvalidBatch
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(count: usize, size: usize) -> pb::EnvironmentDirectoryFrame {
        pb::EnvironmentDirectoryFrame {
            epoch: 7,
            revision: 11,
            reset: true,
            upserts: (0..count)
                .map(|id| pb::PublishedEnvironment {
                    node_address: format!("{id:06}{}", "x".repeat(size)),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn directory_100k_roundtrip_exceeds_64_mib_with_bounded_frames() {
        let original = snapshot(100_000, 700);
        let bytes = original.encoded_len();
        assert!(bytes > MAX_FRAME_BYTES);
        let frames = split(original).unwrap();
        let max_bytes = frames.iter().map(Message::encoded_len).max().unwrap();
        assert!(max_bytes <= TARGET_BYTES);
        eprintln!("directory records=100000 legacy_encoded_bytes={bytes} frames={} max_frame_bytes={max_bytes}", frames.len());
        for _ in 0..2 {
            // startup and reconnect
            let mut assembly = Assembly::default();
            for frame in &frames[..frames.len() - 1] {
                assert!(assembly.push(frame.clone()).unwrap().is_none());
            }
            let complete = assembly
                .push(frames.last().unwrap().clone())
                .unwrap()
                .unwrap();
            assert_eq!(complete.upserts.len(), 100_000);
            assert_eq!(complete.encoded_len(), bytes);
            for (id, entry) in complete.upserts.iter().enumerate() {
                assert!(entry.node_address.starts_with(&format!("{id:06}")));
            }
        }
    }

    #[test]
    fn directory_empty_replacement_and_interrupted_boundaries() {
        let frames = split(snapshot(2, TARGET_BYTES)).unwrap();
        for cut in 0..frames.len() {
            let mut assembly = Assembly::default();
            for frame in &frames[..cut] {
                assert!(assembly.push(frame.clone()).unwrap().is_none());
            }
            let mut replacement = snapshot(0, 0);
            replacement.epoch = 8;
            let empty = split(replacement).unwrap();
            assert_eq!(empty.len(), 2);
            assert!(assembly.push(empty[0].clone()).unwrap().is_none());
            let done = assembly.push(empty[1].clone()).unwrap().unwrap();
            assert!(done.upserts.is_empty());
            assert_eq!(done.epoch, 8);
        }
    }

    #[test]
    fn directory_rejects_gaps_mixed_versions_incomplete_end_and_unbounded_record() {
        let frames = split(snapshot(2, TARGET_BYTES)).unwrap();
        for mutation in 0..5 {
            let mut assembly = Assembly::default();
            assembly.push(frames[0].clone()).unwrap();
            let mut bad = frames[1].clone();
            match mutation {
                0 => bad.batch.as_mut().unwrap().index += 1,
                1 => bad.epoch += 1,
                2 => bad.batch.as_mut().unwrap().id += 1,
                3 => bad.batch.as_mut().unwrap().payload_bytes += 1,
                _ => bad = frames.last().unwrap().clone(),
            }
            assert_eq!(
                Status::from(assembly.push(bad).unwrap_err()).code(),
                tonic::Code::DataLoss
            );
            assert!(assembly.pending.is_none());
        }
        assert_eq!(
            Status::from(split(snapshot(1, MAX_FRAME_BYTES)).unwrap_err()).code(),
            tonic::Code::ResourceExhausted
        );
    }

    #[test]
    fn directory_large_delta_keeps_one_commit_boundary() {
        let mut delta = snapshot(100_000, 700);
        assert!(delta.encoded_len() > MAX_FRAME_BYTES);
        delta.reset = false;
        delta.base_revision = 10;
        delta.deleted.push("deleted".into());
        let frames = split(delta).unwrap();
        let mut assembly = Assembly::default();
        for frame in &frames[..frames.len() - 1] {
            assert!(assembly.push(frame.clone()).unwrap().is_none());
        }
        let complete = assembly
            .push(frames.last().unwrap().clone())
            .unwrap()
            .unwrap();
        assert_eq!(
            (complete.epoch, complete.base_revision, complete.revision),
            (7, 10, 11)
        );
        assert!(!complete.reset);
        assert_eq!(complete.upserts.len(), 100_000);
        assert_eq!(complete.deleted, ["deleted"]);
    }
}
