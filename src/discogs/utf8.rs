//! A UTF-8 cleaning reader that records where it replaced bytes.
//!
//! quick-xml 0.42 validates UTF-8 while reading and ends the reader for good after an
//! encoding error, so the decompressed dump is cleaned before quick-xml sees it: every
//! invalid byte sequence becomes U+FFFD, as `String::from_utf8_lossy` does (one per maximal
//! invalid subpart). Unlike a lossy decoder, [`Utf8Sanitizer`] also records the output
//! offset of every replacement, so the parser can tell which records came out of damaged
//! bytes and count them, instead of publishing them as if they were clean.

use std::collections::VecDeque;
use std::io::{self, Read};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// How much of the inner reader is read at a time.
const CHUNK: usize = 64 * 1024;

/// The UTF-8 encoding of U+FFFD REPLACEMENT CHARACTER.
const REPLACEMENT: &[u8] = "\u{FFFD}".as_bytes();

/// The UTF-8 byte order mark. Dropped from the start of the stream.
const BOM: &[u8] = b"\xEF\xBB\xBF";

/// Where a [`Utf8Sanitizer`] replaced bytes, shared with whoever reads its output.
///
/// The reader runs ahead of its consumer by at most its buffers, and the consumer takes
/// offsets off the front as it passes them ([`Replacements::take_before`]), so the queue
/// stays bounded however damaged the stream is.
#[derive(Debug, Default)]
pub struct Replacements {
    total: AtomicU64,
    taken: AtomicU64,
    offsets: Mutex<VecDeque<u64>>,
}

impl Replacements {
    /// Every replacement made so far.
    pub fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    fn record(&self, offset: u64) {
        self.offsets.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push_back(offset);
        self.total.fetch_add(1, Ordering::Relaxed);
    }

    /// Remove every recorded offset before `end` and return how many of them are at or after
    /// `start`: the replacements inside the output range `start..end`.
    pub fn take_before(&self, start: u64, end: u64) -> u64 {
        // Nothing new since the last call: the common case of a clean stream takes no lock.
        if self.taken.load(Ordering::Relaxed) == self.total.load(Ordering::Relaxed) {
            return 0;
        }
        let mut offsets = self.offsets.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut inside = 0;
        while let Some(&offset) = offsets.front() {
            if offset >= end {
                break;
            }
            offsets.pop_front();
            self.taken.fetch_add(1, Ordering::Relaxed);
            if offset >= start {
                inside += 1;
            }
        }
        inside
    }
}

/// Reads `inner` and yields valid UTF-8: the same bytes where they were valid, U+FFFD where
/// they were not, and no leading byte order mark. See the module documentation.
pub struct Utf8Sanitizer<R> {
    inner: R,
    /// Bytes read from `inner` and not yet cleaned: an incomplete sequence at the end of the
    /// last chunk, which the next chunk may complete.
    input: Vec<u8>,
    /// Cleaned bytes not yet handed out.
    output: Vec<u8>,
    output_position: usize,
    /// Cleaned bytes handed out before `output`.
    written: u64,
    eof: bool,
    at_start: bool,
    replacements: Arc<Replacements>,
}

impl<R: Read> Utf8Sanitizer<R> {
    pub fn new(inner: R, replacements: Arc<Replacements>) -> Self {
        Self {
            inner,
            input: Vec::with_capacity(CHUNK + 4),
            output: Vec::with_capacity(CHUNK + 16),
            output_position: 0,
            written: 0,
            eof: false,
            at_start: true,
            replacements,
        }
    }

    fn replace(&mut self) {
        self.replacements.record(self.written + self.output.len() as u64);
        self.output.extend_from_slice(REPLACEMENT);
    }

    /// Read the next chunk of `inner` and clean it into `output`.
    fn refill(&mut self) -> io::Result<()> {
        self.written += self.output.len() as u64;
        self.output.clear();
        self.output_position = 0;

        if !self.eof {
            let kept = self.input.len();
            self.input.resize(kept + CHUNK, 0);
            let read = loop {
                match self.inner.read(&mut self.input[kept..]) {
                    Ok(read) => break read,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        self.input.truncate(kept);
                        return Err(e);
                    }
                }
            };
            self.input.truncate(kept + read);
            self.eof = read == 0;
        }

        let input = std::mem::take(&mut self.input);
        let mut rest: &[u8] = &input;
        if self.at_start {
            if rest.len() < BOM.len() && !self.eof && BOM.starts_with(rest) {
                // Too short to tell yet whether the stream starts with a byte order mark.
                self.input = input;
                return Ok(());
            }
            self.at_start = false;
            rest = rest.strip_prefix(BOM).unwrap_or(rest);
        }

        loop {
            match std::str::from_utf8(rest) {
                Ok(valid) => {
                    self.output.extend_from_slice(valid.as_bytes());
                    rest = &[];
                    break;
                }
                Err(e) => {
                    let (valid, after) = rest.split_at(e.valid_up_to());
                    self.output.extend_from_slice(valid);
                    match e.error_len() {
                        Some(invalid) => {
                            self.replace();
                            rest = &after[invalid..];
                        }
                        None if self.eof => {
                            // The stream ends inside a sequence: it can never be completed.
                            self.replace();
                            rest = &[];
                            break;
                        }
                        None => {
                            // An incomplete sequence the next chunk may complete.
                            rest = after;
                            break;
                        }
                    }
                }
            }
        }

        let keep = rest.len();
        let mut input = input;
        input.drain(..input.len() - keep);
        self.input = input;
        Ok(())
    }
}

impl<R: Read> Read for Utf8Sanitizer<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        while self.output_position == self.output.len() {
            if self.eof && self.input.is_empty() {
                return Ok(0);
            }
            self.refill()?;
        }
        let available = &self.output[self.output_position..];
        let count = available.len().min(buf.len());
        buf[..count].copy_from_slice(&available[..count]);
        self.output_position += count;
        Ok(count)
    }
}

#[cfg(test)]
#[path = "tests/utf8_tests.rs"]
mod tests;
