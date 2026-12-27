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

fn clean(bytes: &[u8], step: usize) -> (String, Vec<u64>) {
    let replacements = Arc::new(Replacements::default());
    let mut reader = Utf8Sanitizer::new(Trickle { bytes, step }, replacements.clone());
    let mut out = Vec::new();
    reader.read_to_end(&mut out).unwrap();
    let text = String::from_utf8(out).expect("the output is always valid UTF-8");
    let offsets = replacements.offsets.lock().unwrap().iter().copied().collect();
    (text, offsets)
}

#[test]
fn valid_text_passes_through_unchanged_whatever_the_chunking() {
    let text = "Beyoncé — Ελληνικά 日本語 🎵 and a genuine \u{FFFD} in the source";
    for step in [1, 2, 3, 5, 64 * 1024] {
        let (out, offsets) = clean(text.as_bytes(), step);
        assert_eq!(out, text, "step {step}");
        assert!(offsets.is_empty(), "a U+FFFD present in the source is not a replacement (step {step})");
    }
}

#[test]
fn invalid_bytes_match_from_utf8_lossy_and_are_recorded_where_they_land() {
    let bytes = b"caf\xe9 \xff ok \xe2\x82 end \xf0\x9f\x8e";
    let expected = String::from_utf8_lossy(bytes).into_owned();
    for step in [1, 2, 3, 7, 64 * 1024] {
        let (out, offsets) = clean(bytes, step);
        assert_eq!(out, expected, "step {step}");
        let found: Vec<u64> = out.match_indices('\u{FFFD}').map(|(index, _)| index as u64).collect();
        assert_eq!(offsets, found, "each replacement is recorded at its output offset (step {step})");
    }
}

#[test]
fn a_leading_byte_order_mark_is_dropped_and_a_later_one_kept() {
    let (out, offsets) = clean(b"\xEF\xBB\xBF<artists>\xEF\xBB\xBF</artists>", 1);
    assert_eq!(out, "<artists>\u{FEFF}</artists>");
    assert!(offsets.is_empty());
}

#[test]
fn take_before_counts_only_the_range_and_drains_what_it_passed() {
    let replacements = Replacements::default();
    for offset in [2, 10, 11, 30] {
        replacements.record(offset);
    }
    assert_eq!(replacements.take_before(5, 20), 2, "10 and 11 are inside 5..20; 2 is before it");
    assert_eq!(replacements.take_before(0, 25), 0, "2, 10 and 11 were already taken");
    assert_eq!(replacements.take_before(25, 31), 1);
    assert_eq!(replacements.total(), 4);
}
