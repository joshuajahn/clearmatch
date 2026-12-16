//! Durable, crash-recoverable processing node.
//!
//! Layout of a pipeline directory:
//! * `input.cmlog`  — write-ahead log of every accepted input event (source of truth)
//! * `output.cmlog` — the output stream (matches, breaks, ...)
//! * `engine.snap`  — periodic snapshot: engine state + input log position
//!
//! Recovery = restore the latest snapshot, then deterministically replay the input
//! log from the snapshot's position. Outputs regenerated during replay carry the same
//! sequence numbers as before the crash, so any that already reached `output.cmlog`
//! are skipped. The result is an output log identical to an uninterrupted run:
//! no lost and no duplicated matches.

use crate::engine::{Config, Engine};
use crate::event::Event;
use crate::log::{write_atomic, LogReader, LogWriter};
use crate::outcome::Output;
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize)]
struct Snapshot {
    input_records: u64,
    input_bytes: u64,
    engine: Vec<u8>,
}

pub struct Pipeline {
    dir: PathBuf,
    engine: Engine,
    input: LogWriter<Event>,
    output: LogWriter<Output>,
    /// Highest output seq durably in `output.cmlog`.
    persisted_out: u64,
    checkpoint_every: u64,
    since_checkpoint: u64,
    scratch: Vec<Output>,
}

/// What happened during [`Pipeline::open`].
#[derive(Debug, Clone, Default)]
pub struct Recovery {
    pub snapshot_input_records: u64,
    pub replayed_events: u64,
    pub regenerated_outputs: u64,
    pub skipped_duplicate_outputs: u64,
}

impl Pipeline {
    pub fn open(dir: &Path, cfg: Config, checkpoint_every: u64) -> io::Result<(Self, Recovery)> {
        std::fs::create_dir_all(dir)?;
        let snap_path = dir.join("engine.snap");
        let (engine, in_records, in_bytes) = if snap_path.exists() {
            let bytes = std::fs::read(&snap_path)?;
            let s: Snapshot = bincode::deserialize(&bytes).map_err(io::Error::other)?;
            let e = Engine::restore(&s.engine).map_err(io::Error::other)?;
            (e, s.input_records, s.input_bytes)
        } else {
            (Engine::new(cfg), 0, 0)
        };
        let input = LogWriter::<Event>::open(&dir.join("input.cmlog"))?;
        let output = LogWriter::<Output>::open(&dir.join("output.cmlog"))?;
        // Output seqs are gap-free from 1, so the record count is the last persisted seq.
        let persisted_out = output.records();
        let mut p = Pipeline {
            dir: dir.to_path_buf(),
            engine,
            input,
            output,
            persisted_out,
            checkpoint_every: checkpoint_every.max(1),
            since_checkpoint: 0,
            scratch: Vec::new(),
        };
        let mut rec = Recovery { snapshot_input_records: in_records, ..Default::default() };
        // Replay the tail of the input log that the snapshot does not cover.
        p.input.flush()?;
        let mut reader = LogReader::<Event>::open_at(&dir.join("input.cmlog"), in_bytes)?;
        while let Some(ev) = reader.next_record()? {
            rec.replayed_events += 1;
            p.engine.process(&ev, &mut p.scratch);
            let (r, s) = p.write_outputs()?;
            rec.regenerated_outputs += r;
            rec.skipped_duplicate_outputs += s;
        }
        p.output.sync()?;
        Ok((p, rec))
    }

    fn write_outputs(&mut self) -> io::Result<(u64, u64)> {
        let (mut written, mut skipped) = (0, 0);
        for o in self.scratch.drain(..) {
            if o.seq <= self.persisted_out {
                skipped += 1;
                continue;
            }
            debug_assert_eq!(o.seq, self.persisted_out + 1, "output stream must be gap-free");
            self.output.append(&o)?;
            self.persisted_out = o.seq;
            written += 1;
        }
        Ok((written, skipped))
    }

    /// Accept one event: write-ahead log it, run the engine, persist outputs.
    pub fn ingest(&mut self, ev: &Event) -> io::Result<()> {
        self.input.append(ev)?;
        self.engine.process(ev, &mut self.scratch);
        self.write_outputs()?;
        self.since_checkpoint += 1;
        if self.since_checkpoint >= self.checkpoint_every {
            self.checkpoint()?;
        }
        Ok(())
    }

    /// Group commit: fsync both logs, then atomically replace the snapshot.
    pub fn checkpoint(&mut self) -> io::Result<()> {
        self.input.sync()?;
        self.output.sync()?;
        let snap = Snapshot {
            input_records: self.input.records(),
            input_bytes: self.input.position(),
            engine: self.engine.snapshot(),
        };
        write_atomic(&self.dir.join("engine.snap"), &bincode::serialize(&snap).map_err(io::Error::other)?)?;
        self.since_checkpoint = 0;
        Ok(())
    }

    /// End of stream: declare remaining breaks and checkpoint.
    pub fn finish(&mut self) -> io::Result<()> {
        self.engine.flush(&mut self.scratch);
        self.write_outputs()?;
        self.checkpoint()
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Test hook: flush the logs to the OS but skip the snapshot, then leave a torn
    /// frame at the end of the input log, as a crash mid-write would.
    #[doc(hidden)]
    pub fn crash_with_torn_write(mut self, ev: &Event) -> io::Result<()> {
        self.output.flush()?;
        self.input.write_torn_frame(ev)?;
        Ok(())
    }

    /// Test hook: flush buffered bytes (as the OS would after a process crash) and drop.
    #[doc(hidden)]
    pub fn crash(mut self) -> io::Result<()> {
        self.input.flush()?;
        self.output.flush()?;
        Ok(())
    }
}

/// Read a whole output log.
pub fn read_outputs(path: &Path) -> io::Result<Vec<Output>> {
    LogReader::<Output>::open(path)?.collect()
}
