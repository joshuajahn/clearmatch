//! Append-only, checksummed record log.
//!
//! Frame format: `[len: u32 LE][crc32(payload): u32 LE][payload: len bytes]`.
//! A crash can leave a torn final frame; [`LogReader`] stops at the first frame
//! that is short or fails its checksum, and [`LogWriter::open`] truncates it
//! away so appends resume from the last durable record.

use serde::{de::DeserializeOwned, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::marker::PhantomData;
use std::path::Path;

const HEADER: usize = 8;
const MAX_FRAME: u32 = 64 << 20;

pub struct LogWriter<T> {
    w: BufWriter<File>,
    records: u64,
    pos: u64,
    buf: Vec<u8>,
    _t: PhantomData<T>,
}

impl<T: Serialize + DeserializeOwned> LogWriter<T> {
    /// Open (or create) a log for appending. Any torn tail is truncated.
    /// Returns the writer and the number of valid records already present.
    pub fn open(path: &Path) -> io::Result<Self> {
        let (valid_bytes, records) = if path.exists() {
            scan::<T>(path)?
        } else {
            (0, 0)
        };
        let mut f = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)?;
        f.set_len(valid_bytes)?;
        f.seek(SeekFrom::End(0))?;
        Ok(LogWriter {
            w: BufWriter::with_capacity(1 << 20, f),
            records,
            pos: valid_bytes,
            buf: Vec::new(),
            _t: PhantomData,
        })
    }

    pub fn records(&self) -> u64 {
        self.records
    }

    /// Byte offset just past the last appended frame.
    pub fn position(&self) -> u64 {
        self.pos
    }

    pub fn append(&mut self, rec: &T) -> io::Result<()> {
        self.buf.clear();
        bincode::serialize_into(&mut self.buf, rec).map_err(io::Error::other)?;
        let crc = crc32fast::hash(&self.buf);
        self.w.write_all(&(self.buf.len() as u32).to_le_bytes())?;
        self.w.write_all(&crc.to_le_bytes())?;
        self.w.write_all(&self.buf)?;
        self.records += 1;
        self.pos += (HEADER + self.buf.len()) as u64;
        Ok(())
    }

    /// Flush buffered frames to the OS.
    pub fn flush(&mut self) -> io::Result<()> {
        self.w.flush()
    }

    /// Flush and fsync: everything appended so far survives power loss.
    pub fn sync(&mut self) -> io::Result<()> {
        self.w.flush()?;
        self.w.get_ref().sync_data()
    }

    /// Simulate a crash mid-write: write only a prefix of a frame, unflushed state discarded.
    #[doc(hidden)]
    pub fn write_torn_frame(&mut self, rec: &T) -> io::Result<()> {
        self.buf.clear();
        bincode::serialize_into(&mut self.buf, rec).map_err(io::Error::other)?;
        let crc = crc32fast::hash(&self.buf);
        self.w.write_all(&(self.buf.len() as u32).to_le_bytes())?;
        self.w.write_all(&crc.to_le_bytes())?;
        self.w.write_all(&self.buf[..self.buf.len() / 2])?;
        self.w.flush()
    }
}

/// Returns (bytes covered by valid frames, number of valid frames).
fn scan<T: DeserializeOwned>(path: &Path) -> io::Result<(u64, u64)> {
    let mut r = LogReader::<T>::open(path)?;
    let mut n = 0;
    while r.next_raw()?.is_some() {
        n += 1;
    }
    Ok((r.offset, n))
}

pub struct LogReader<T> {
    r: BufReader<File>,
    offset: u64,
    buf: Vec<u8>,
    _t: PhantomData<T>,
}

impl<T: DeserializeOwned> LogReader<T> {
    pub fn open(path: &Path) -> io::Result<Self> {
        Self::open_at(path, 0)
    }

    /// Open positioned at a frame boundary previously returned by [`LogWriter::position`].
    pub fn open_at(path: &Path, offset: u64) -> io::Result<Self> {
        let mut f = File::open(path)?;
        f.seek(SeekFrom::Start(offset))?;
        Ok(LogReader {
            r: BufReader::with_capacity(1 << 20, f),
            offset,
            buf: Vec::new(),
            _t: PhantomData,
        })
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    fn next_raw(&mut self) -> io::Result<Option<()>> {
        let mut h = [0u8; HEADER];
        if !read_full(&mut self.r, &mut h)? {
            return Ok(None);
        }
        let len = u32::from_le_bytes(h[0..4].try_into().unwrap());
        let crc = u32::from_le_bytes(h[4..8].try_into().unwrap());
        if len > MAX_FRAME {
            return Ok(None);
        }
        self.buf.resize(len as usize, 0);
        if !read_full(&mut self.r, &mut self.buf)? || crc32fast::hash(&self.buf) != crc {
            return Ok(None);
        }
        self.offset += (HEADER + len as usize) as u64;
        Ok(Some(()))
    }

    /// Next valid record, or `None` at end of log / first torn frame.
    pub fn next_record(&mut self) -> io::Result<Option<T>> {
        match self.next_raw()? {
            None => Ok(None),
            Some(()) => bincode::deserialize(&self.buf)
                .map(Some)
                .map_err(io::Error::other),
        }
    }
}

impl<T: DeserializeOwned> Iterator for LogReader<T> {
    type Item = io::Result<T>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_record().transpose()
    }
}

/// Read exactly `buf.len()` bytes; `Ok(false)` on clean or partial EOF.
fn read_full(r: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
    let mut got = 0;
    while got < buf.len() {
        match r.read(&mut buf[got..])? {
            0 => return Ok(false),
            n => got += n,
        }
    }
    Ok(true)
}

/// Write `bytes` to `path` atomically (temp file + fsync + rename).
pub fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        if let Ok(d) = File::open(dir) {
            let _ = d.sync_all();
        }
    }
    Ok(())
}
