//! A UTF-8 cleaning reader that records where it replaced bytes.
//!
//! quick-xml 0.42 validates UTF-8 while reading and ends the reader for good after an
//! encoding error, so the decompressed dump is cleaned before quick-xml sees it: every
//! invalid byte sequence becomes U+FFFD, as `String::from_utf8_lossy` does (one per maximal
//! invalid subpart). Unlike a lossy decoder, [`Utf8Sanitizer`] also records the output
//! offset of every replacement, so the parser can tell which records came out of damaged
//! bytes and count them, instead of publishing them as if they were clean.
//!
//! Replacements are kept as runs that never cross a `<`. Every record starts with a `<` and
//! a run's tail past a record's end lies before the next `<`, so a run is always wholly
//! inside one record or wholly outside every record: grouping replacements into runs never
//! changes which record is counted as damaged. A long stretch of bad bytes in one text node
//! is one run, however long.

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

/// The most runs [`Replacements`] holds by default.
///
/// The parser drains every run before the event it is about to read, so the runs pending are
/// those of the current event plus the reader's lookahead: at most the sanitizer's unread
/// output ([`MAX_OUTPUT`]) and the parser's [`READ_BUFFER`]. A run ends only at a `<`
/// followed by another replacement, at least 4 output bytes, so the lookahead holds fewer than
/// [`MAX_LOOKAHEAD_RUNS`]. More runs than that can only come from one event with `<` inside it
/// (a CDATA section or a comment); then the oldest two runs, both inside that event, are merged,
/// which keeps every count and every record's attribution. At 24 bytes a run this is 3 MiB.
pub const MAX_PENDING_RUNS: usize = 1 << 17;

/// The buffer the parser reads the sanitizer's output through.
pub const READ_BUFFER: usize = 8 * 1024;

/// The most output one refill makes: every input byte of a chunk (and up to 3 carried over)
/// replaced by a 3-byte U+FFFD.
const MAX_OUTPUT: usize = (CHUNK + 3) * REPLACEMENT.len();

/// The most runs the reader's lookahead can hold (see [`MAX_PENDING_RUNS`]).
pub const MAX_LOOKAHEAD_RUNS: usize = (MAX_OUTPUT + READ_BUFFER) / 4 + 1;

const _: () = assert!(MAX_LOOKAHEAD_RUNS < MAX_PENDING_RUNS, "the cap must exceed what the lookahead alone can hold");

/// `count` replacements at output offsets `first..=last`, with no `<` between them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Run {
    first: u64,
    last: u64,
    count: u64,
}

/// Where a [`Utf8Sanitizer`] replaced bytes, shared with the parser that reads its output.
///
/// The parser must call [`Replacements::drain_before`] before every event it reads and
/// [`Replacements::finish`] at the end of every record; then the runs held stay under
/// [`MAX_PENDING_RUNS`] (see there), and runs before a record never reach it.
#[derive(Debug)]
pub struct Replacements {
    total: AtomicU64,
    taken: AtomicU64,
    cap: usize,
    max_pending: AtomicU64,
    runs: Mutex<VecDeque<Run>>,
}

impl Default for Replacements {
    fn default() -> Self {
        Self::with_cap(MAX_PENDING_RUNS)
    }
}

impl Replacements {
    /// Hold at most `cap` runs (at least 2).
    pub fn with_cap(cap: usize) -> Self {
        Self {
            total: AtomicU64::new(0),
            taken: AtomicU64::new(0),
            cap: cap.max(2),
            max_pending: AtomicU64::new(0),
            runs: Mutex::new(VecDeque::new()),
        }
    }

    /// Every replacement made so far.
    pub fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    /// The most runs held at once so far.
    pub fn max_pending_runs(&self) -> u64 {
        self.max_pending.load(Ordering::Relaxed)
    }

    /// Record a replacement at `offset`. `same_run` says no `<` was written since the last one.
    fn record(&self, offset: u64, same_run: bool) {
        let mut runs = self.runs.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        match runs.back_mut() {
            Some(run) if same_run => {
                run.last = offset;
                run.count += 1;
            }
            _ => {
                if runs.len() >= self.cap
                    && let Some(oldest) = runs.pop_front()
                    && let Some(next) = runs.front_mut()
                {
                    // Both lie in the event being read (see MAX_PENDING_RUNS): merging them
                    // changes no count and no record's attribution.
                    next.first = oldest.first;
                    next.count += oldest.count;
                }
                runs.push_back(Run { first: offset, last: offset, count: 1 });
            }
        }
        self.max_pending.fetch_max(runs.len() as u64, Ordering::Relaxed);
        self.total.fetch_add(1, Ordering::Relaxed);
    }

    /// Remove the runs that end before `end`, and return how many replacements of them start at
    /// or after `start`. Called before each event with `end` at the event's start: a run reaching
    /// into the event stays for a later call.
    pub fn drain_before(&self, start: u64, end: u64) -> u64 {
        self.take(start, |run| run.last < end)
    }

    /// Remove the runs that start before `end`, a record's end, and return how many
    /// replacements of them start at or after `start`, the record's start. A run that starts
    /// inside the record and runs past its end (bad bytes in its end tag and after) counts for
    /// the record; its tail lies before the next `<`, so in no other record.
    pub fn finish(&self, start: u64, end: u64) -> u64 {
        self.take(start, |run| run.first < end)
    }

    fn take(&self, start: u64, done: impl Fn(&Run) -> bool) -> u64 {
        // Nothing pending: the common case of a clean stream takes no lock.
        if self.taken.load(Ordering::Relaxed) == self.total.load(Ordering::Relaxed) {
            return 0;
        }
        let mut runs = self.runs.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let (mut inside, mut taken) = (0, 0);
        while let Some(run) = runs.front().copied().filter(|run| done(run)) {
            runs.pop_front();
            taken += run.count;
            if run.first >= start {
                inside += run.count;
            }
        }
        self.taken.fetch_add(taken, Ordering::Relaxed);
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
    /// No `<` was written since the last replacement, so the next one joins its run.
    same_run: bool,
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
            same_run: false,
            replacements,
        }
    }

    fn replace(&mut self) {
        self.replacements.record(self.written + self.output.len() as u64, self.same_run);
        self.output.extend_from_slice(REPLACEMENT);
        self.same_run = true;
    }

    /// Write valid bytes, noting a `<` among them. Only scanned while it matters: after a
    /// replacement and before the first `<` that follows it.
    fn emit(&mut self, valid: &[u8]) {
        if self.same_run && valid.contains(&b'<') {
            self.same_run = false;
        }
        self.output.extend_from_slice(valid);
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
                    self.emit(valid.as_bytes());
                    rest = &[];
                    break;
                }
                Err(e) => {
                    let (valid, after) = rest.split_at(e.valid_up_to());
                    self.emit(valid);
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
