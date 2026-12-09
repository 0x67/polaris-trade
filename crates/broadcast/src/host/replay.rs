//! A file as upstream: its messages are stored in file order, numbered from
//! 1, as one session that ends with the file.

use std::{fs::File, path::PathBuf};

use md_pipeline::{IngestError, IngestFrame, IngestSource, StreamId};
use md_replay::{
    BinaryFileFrame, BinaryFileReplay, CaptureFrame, CaptureReplay, ContainerKind, detect_container,
};

use super::HostError;
use crate::SequenceStore;

const SESSION: [u8; 10] = *b"REPLAY    ";
// messages stored per turn of the loop, so clients are served while a large
// file loads
const BATCH: usize = 4096;

enum Frames {
    Binary(BinaryFileReplay, Vec<BinaryFileFrame>),
    Capture(CaptureReplay<File>, Vec<CaptureFrame>),
}

pub(super) struct ReplayFile {
    path: PathBuf,
    // `None` once the file is stored to its end
    frames: Option<Frames>,
    // stream of the first message
    stream: Option<StreamId>,
}

impl ReplayFile {
    /// Open `path` by its container and start the store's session.
    pub(super) fn open(path: PathBuf, store: &mut SequenceStore) -> Result<Self, HostError> {
        let refused = |reason: String| HostError::Replay {
            path: path.clone(),
            reason,
        };

        let kind = detect_container(&path).map_err(|err| refused(err.to_string()))?;
        let frames = match kind {
            ContainerKind::BinaryFramed => BinaryFileReplay::from_path(&path, 0, 0)
                .map(|file| Frames::Binary(file, Vec::new()))
                .map_err(|err| refused(err.to_string()))?,
            ContainerKind::Gzip => BinaryFileReplay::from_gz(&path, 0, 0)
                .map(|file| Frames::Binary(file, Vec::new()))
                .map_err(|err| refused(err.to_string()))?,
            ContainerKind::Capture => File::open(&path)
                .map_err(|err| refused(err.to_string()))
                .and_then(|file| {
                    CaptureReplay::from_reader(file).map_err(|err| refused(err.to_string()))
                })
                .map(|file| Frames::Capture(file, Vec::new()))?,
            // a pcap frame is a whole network packet, and the store takes one
            // message per append
            ContainerKind::Pcap => return Err(refused("pcap files are not supported".into())),
        };

        store.start_session(SESSION);
        Ok(Self {
            path,
            frames: Some(frames),
            stream: None,
        })
    }

    /// Store the next batch. True while the file has more.
    pub(super) fn poll(&mut self, store: &mut SequenceStore) -> Result<bool, HostError> {
        let Some(frames) = &mut self.frames else {
            return Ok(false);
        };
        let stored = match frames {
            Frames::Binary(file, batch) => store_batch(file, batch, store, &mut self.stream),
            Frames::Capture(file, batch) => store_batch(file, batch, store, &mut self.stream),
        };
        let more = stored.map_err(|reason| HostError::Replay {
            path: self.path.clone(),
            reason,
        })?;
        if more {
            return Ok(true);
        }

        // both readers end on a fault as on the end of the file, and keep it
        let fault = match frames {
            Frames::Binary(file, _) => file.io_error().map(ToString::to_string),
            Frames::Capture(file, _) => file.error().map(ToString::to_string),
        };
        self.frames = None;
        if let Some(reason) = fault {
            return Err(HostError::Replay {
                path: self.path.clone(),
                reason,
            });
        }

        store.end_session();
        tracing::info!(
            path = %self.path.display(),
            messages = store.next_sequence() - 1,
            "replay file stored"
        );
        Ok(false)
    }
}

// False at the end of the source. The error says why a message was not
// stored.
fn store_batch<S: IngestSource>(
    source: &mut S,
    batch: &mut Vec<S::Frame>,
    store: &mut SequenceStore,
    stream: &mut Option<StreamId>,
) -> Result<bool, String> {
    batch.clear();
    match source.recv_batch(batch, BATCH) {
        Ok(0) | Err(IngestError::Closed) => return Ok(false),
        // a file reader has no frame pool to run out of
        Ok(_) | Err(IngestError::PoolExhausted { .. }) => {}
    }

    for frame in batch.iter() {
        // a stream has its own sequence numbers, and the store has one set
        if *stream.get_or_insert(frame.stream()) != frame.stream() {
            return Err("the file has more than one stream".into());
        }
        store
            .append(store.next_sequence(), frame.payload())
            .map_err(|err| err.to_string())?;
    }
    Ok(true)
}
