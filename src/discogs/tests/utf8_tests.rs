use super::*;

/// A reader that hands out at most `step` bytes per call, to split sequences across chunks.
struct Trickle<'a> {
    bytes: &'a [u8],
    step: usize,
}

impl Read for Trickle<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let count = self.bytes.len().min(self.step).min(buf.len());
        buf[..count].copy_from_slice(&self.bytes[..count]);
        self.bytes = &self.bytes[count..];
        Ok(count)
    }
}

fn clean(bytes: &[u8], step: usize) -> (String, Replacements) {
    let replacements = Arc::new(Replacements::default());
    let mut reader = Utf8Sanitizer::new(Trickle { bytes, step }, replacements.clone());
    let mut out = Vec::new();
    reader.read_to_end(&mut out).unwrap();
    drop(reader);
    let text = String::from_utf8(out).expect("the output is always valid UTF-8");
    (text, Arc::into_inner(replacements).unwrap())
}

/// The runs held, as (first, last, count).
fn runs(replacements: &Replacements) -> Vec<(u64, u64, u64)> {
    replacements.runs.lock().unwrap().iter().map(|run| (run.first, run.last, run.count)).collect()
}

#[test]
fn valid_text_passes_through_unchanged_whatever_the_chunking() {
    let text = "Beyoncé — Ελληνικά 日本語 🎵 and a genuine \u{FFFD} in the source";
    for step in [1, 2, 3, 5, 64 * 1024] {
        let (out, replacements) = clean(text.as_bytes(), step);
        assert_eq!(out, text, "step {step}");
        assert_eq!(replacements.total(), 0, "a U+FFFD present in the source is not a replacement (step {step})");
    }
}

#[test]
fn invalid_bytes_match_from_utf8_lossy_and_are_recorded_where_they_land() {
    let bytes = b"caf\xe9 \xff ok <x> \xe2\x82 end \xf0\x9f\x8e";
    let expected = String::from_utf8_lossy(bytes).into_owned();
    for step in [1, 2, 3, 7, 64 * 1024] {
        let (out, replacements) = clean(bytes, step);
        assert_eq!(out, expected, "step {step}");
        let found: Vec<u64> = out.match_indices('\u{FFFD}').map(|(index, _)| index as u64).collect();
        assert_eq!(replacements.total(), 4, "step {step}");
        // The two before `<x>` share a run, the two after it share another.
        assert_eq!(runs(&replacements), vec![(found[0], found[1], 2), (found[2], found[3], 2)], "step {step}");
    }
}

#[test]
fn a_leading_byte_order_mark_is_dropped_and_a_later_one_kept() {
    let (out, replacements) = clean(b"\xEF\xBB\xBF<artists>\xEF\xBB\xBF</artists>", 1);
    assert_eq!(out, "<artists>\u{FEFF}</artists>");
    assert_eq!(replacements.total(), 0);
}

#[test]
fn a_long_bad_stretch_with_no_markup_is_one_run() {
    let bytes: Vec<u8> = b"<name>".iter().copied().chain(std::iter::repeat_n(*b"a\xff", 200_000).flatten()).chain(*b"</name>").collect();
    let (_, replacements) = clean(&bytes, 64 * 1024);
    assert_eq!(replacements.total(), 200_000);
    assert_eq!(runs(&replacements).len(), 1);
    assert_eq!(replacements.max_pending_runs(), 1);
}

#[test]
fn drain_and_finish_count_each_replacement_once_for_the_range_it_starts_in() {
    let replacements = Replacements::default();
    replacements.record(2, false);
    replacements.record(10, false);
    replacements.record(11, true);
    replacements.record(30, false);
    replacements.record(40, true);
    // A record at 5..: the run at 2 is before it, the run 10..=11 inside it.
    assert_eq!(replacements.drain_before(5, 20), 2);
    // The run 30..=40 reaches past 35, so draining before 35 keeps it...
    assert_eq!(replacements.drain_before(5, 35), 0);
    // ...and the record's end at 35 takes all of it: it started inside.
    assert_eq!(replacements.finish(5, 35), 2);
    assert_eq!(replacements.finish(0, u64::MAX), 0);
    assert_eq!(replacements.total(), 5);
}

#[test]
fn the_cap_merges_the_oldest_runs_and_keeps_every_count() {
    let replacements = Replacements::with_cap(3);
    for offset in [0, 10, 20, 30, 40] {
        replacements.record(offset, false);
    }
    assert_eq!(runs(&replacements).len(), 3, "the cap holds");
    assert_eq!(replacements.max_pending_runs(), 3);
    assert_eq!(replacements.total(), 5);
    // The oldest three became one run starting where the first did: a range holding them
    // still counts all three, and later ranges theirs.
    assert_eq!(runs(&replacements)[0], (0, 20, 3));
    assert_eq!(replacements.finish(0, 25), 3);
    assert_eq!(replacements.finish(25, 35), 1);
    assert_eq!(replacements.finish(35, 45), 1);
}
