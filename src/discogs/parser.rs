use anyhow::{Context, Result, bail};
use encoding_rs_io::DecodeReaderBytesBuilder;
use flate2::read::MultiGzDecoder;
use quick_xml::events::Event;
use quick_xml::{Reader, XmlVersion};
use serde_json::{Map, Value};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use tokio::sync::mpsc;
use tracing::{debug, error, warn};

use crate::types::{DataMessage, DataType};

/// How many malformed records [`XmlParser::parse_file`] names by position, and logs one by
/// one with their cause. A corrupt dump can hold millions of them; the count covers all of
/// them, but only this many are named, so the log and the state marker stay bounded.
pub const MALFORMED_RECORD_SAMPLE: usize = 5;

/// What [`XmlParser::parse_file`] did with one dump file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParseSummary {
    /// Records parsed and sent downstream.
    pub records: u64,
    /// Records dropped because they held an XML error, and so never sent. One per record,
    /// however many errors it held.
    pub malformed_records: u64,
    /// Where the reader reported the first [`MALFORMED_RECORD_SAMPLE`] malformed records, as
    /// positions in the decompressed stream, for finding them in the dump.
    pub first_malformed_positions: Vec<u64>,
}

/// The names of the elements open at the reader's position, outermost first.
///
/// A record is a target element directly inside the root (depth 2). Discogs also nests
/// elements with the record's own name inside records (`<sublabels><label id="..">`),
/// so after a malformed record the parser must still know the real depth to find the
/// next record. quick-xml's own end-tag check cannot give it: it pops exactly one open
/// name per end tag, so after `<artist><name>x</artist>` it still has `<artist>` open
/// and every later record looks nested. The parser turns that check off and matches
/// end tags against this stack instead, recovering by name (see `parse_file`).
#[derive(Debug, Default)]
struct OpenElements {
    names: String,
    starts: Vec<usize>,
}

impl OpenElements {
    fn depth(&self) -> usize {
        self.starts.len()
    }

    fn push(&mut self, name: &str) {
        self.starts.push(self.names.len());
        self.names.push_str(name);
    }

    fn name_at(&self, index: usize) -> &str {
        let end = self.starts.get(index + 1).copied().unwrap_or(self.names.len());
        &self.names[self.starts[index]..end]
    }

    fn innermost(&self) -> &str {
        self.depth().checked_sub(1).map_or("", |index| self.name_at(index))
    }

    /// Index of the innermost open element called `name`.
    fn find(&self, name: &str) -> Option<usize> {
        (0..self.depth()).rev().find(|&index| self.name_at(index) == name)
    }

    /// Close every element at `index` and inside it.
    fn close_from(&mut self, index: usize) {
        if let Some(&start) = self.starts.get(index) {
            self.names.truncate(start);
            self.starts.truncate(index);
        }
    }
}

/// Malformed-record accounting for one file: each record with an XML error is dropped
/// and counted once, however many errors it holds.
///
/// Dropping is not fatal here. Whether that many dropped records fails the file is the
/// caller's policy (`DISCOGS_MAX_MALFORMED_RECORDS`), applied to the returned
/// [`ParseSummary`], so the parser reads to the end and the count is the whole file's.
struct MalformedRecords<'a> {
    file_path: &'a Path,
    target_element: &'static str,
    count: u64,
    first_positions: Vec<u64>,
    /// The current record has already been dropped and counted; cleared when the next
    /// record starts.
    skipping: bool,
}

impl<'a> MalformedRecords<'a> {
    fn new(file_path: &'a Path, target_element: &'static str) -> Self {
        Self { file_path, target_element, count: 0, first_positions: Vec::new(), skipping: false }
    }

    fn summary(self, records: u64) -> ParseSummary {
        ParseSummary { records, malformed_records: self.count, first_malformed_positions: self.first_positions }
    }

    /// Drop the record being parsed because of `reason`.
    fn skip(&mut self, position: u64, reason: &dyn std::fmt::Display) {
        crate::telemetry::record_error(crate::telemetry::Stage::Parse);
        if self.skipping {
            debug!("⏭️ Further XML error at position {} in a record already skipped: {}", position, reason);
            return;
        }
        self.skipping = true;
        self.count += 1;
        if self.first_positions.len() < MALFORMED_RECORD_SAMPLE {
            self.first_positions.push(position);
            warn!(
                "⚠️ Skipping malformed XML record #{} at position {} of {:?}, resyncing on the next <{}> directly inside the root: {}",
                self.count, position, self.file_path, self.target_element, reason
            );
        } else {
            debug!("⏭️ Skipping malformed XML record #{} at position {}: {}", self.count, position, reason);
        }
    }
}

/// Represents an element being parsed with its attributes and children
#[derive(Debug)]
struct ElementContext {
    attributes: Map<String, Value>,
    children: Map<String, Value>,
    text_content: String,
}

impl ElementContext {
    fn new() -> Self {
        Self { attributes: Map::new(), children: Map::new(), text_content: String::new() }
    }

    /// Create a new element context, parsing attributes from an XML element.
    ///
    /// Attribute values are decoded and entity-unescaped through quick-xml's
    /// unescape API so `&amp;`, `&lt;`, numeric char refs, etc. resolve the
    /// same way they do for element text (see the `Event::GeneralRef`
    /// handling in `parse_file`). Falls back to a raw, non-unescaped decode
    /// if the escape sequence is malformed, so a single bad attribute cannot
    /// abort parsing of an otherwise-valid record.
    fn with_attributes(e: &quick_xml::events::BytesStart<'_>) -> Self {
        let mut ctx = Self::new();
        for attr in e.attributes().flatten() {
            let key = attr.key.as_ref().to_owned();
            let value = attr.normalized_value(XmlVersion::Implicit1_0).map(|c| c.into_owned()).unwrap_or_else(|err| {
                warn!("⚠️ Failed to unescape XML attribute '{}': {:#}", key, err);
                attr.value.as_ref().to_owned()
            });
            ctx.attributes.insert(key, Value::String(value));
        }
        ctx
    }

    /// Convert this element to a JSON value, combining attributes, text, and children
    fn into_value(self) -> Value {
        let mut result = Map::new();

        // Add attributes with @ prefix (matching xmltodict behavior exactly)
        for (key, value) in self.attributes {
            result.insert(format!("@{}", key), value);
        }

        // Preserve text content as-is (matching xmltodict which does not trim whitespace)
        let text = &self.text_content;
        let has_text = !text.trim().is_empty();

        if self.children.is_empty() {
            if result.is_empty() && has_text {
                // Just text content, return as string
                return Value::String(text.to_string());
            } else if has_text {
                // Has attributes and text, use #text for the text content
                result.insert("#text".to_string(), Value::String(text.to_string()));
            }
        } else if has_text {
            // Has children AND text (mixed content) — preserve text as #text
            // (matching xmltodict behavior)
            result.insert("#text".to_string(), Value::String(text.to_string()));
        }

        // Add children
        for (key, value) in self.children {
            result.insert(key, value);
        }

        if result.is_empty() && has_text {
            Value::String(text.to_string())
        } else if result.is_empty() {
            Value::Null
        } else {
            Value::Object(result)
        }
    }

    /// Add a child element, handling the case where multiple children have the same name
    fn add_child(&mut self, child_name: String, child_value: Value) {
        if let Some(existing) = self.children.get_mut(&child_name) {
            // Already have a child with this name, convert to or append to array
            match existing {
                Value::Array(arr) => {
                    arr.push(child_value);
                }
                _ => {
                    // Convert single value to array
                    let old_value = existing.take();
                    *existing = Value::Array(vec![old_value, child_value]);
                }
            }
        } else {
            // First child with this name
            self.children.insert(child_name, child_value);
        }
    }
}

pub struct XmlParser {
    data_type: DataType,
    sender: mpsc::Sender<DataMessage>,
    capture_raw_xml: bool,
}

impl XmlParser {
    pub fn new(data_type: DataType, sender: mpsc::Sender<DataMessage>) -> Self {
        Self { data_type, sender, capture_raw_xml: false }
    }

    pub fn with_options(data_type: DataType, sender: mpsc::Sender<DataMessage>, capture_raw_xml: bool) -> Self {
        Self { data_type, sender, capture_raw_xml }
    }

    /// Parse a gzipped Discogs dump and send each record to the pipeline.
    ///
    /// Returns a [`ParseSummary`]: the records sent and the malformed records dropped.
    /// `Ok` means the whole dump was read: the gzip stream ended cleanly (every member,
    /// CRC and length trailers included), the expected root element (`<artists>`,
    /// `<labels>`, `<masters>` or `<releases>`) opened and closed, and at least one record
    /// came out of it. Anything less is an error, so a truncated, empty or wrong file is
    /// never reported as complete.
    ///
    /// A record holding an XML error is dropped, **counted** in the summary, and parsing
    /// resumes at the next record directly inside the root element: an element of the
    /// record's name nested in the dropped record (`<sublabels><label>`) is not a record
    /// (see [`OpenElements`]). The first [`MALFORMED_RECORD_SAMPLE`] are logged at `warn`
    /// with their position and cause, and a file with any ends with a `warn` summary. `Ok`
    /// does not mean nothing was lost: whether the count fails the file is the caller's
    /// policy, not the parser's.
    ///
    /// The one early `Ok` is a dropped receiver: a downstream stage stopped, and that
    /// stage's own error is what fails the file.
    pub async fn parse_file(&self, file_path: &Path) -> Result<ParseSummary> {
        // `file_path` comes from operator-controlled config (CLI/config file), not HTTP input.
        let file = File::open(file_path).context(format!("Failed to open file: {:?}", file_path))?; // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path

        // Publish `groovemap.extraction.file.progress` from the COMPRESSED side of the
        // stream: the on-disk size is known up front, whereas the uncompressed record count
        // is not known until the dump has been fully read. A metadata failure yields 0, which
        // the reader reports as ratio 0.0 rather than dividing by zero.
        let total_bytes = file.metadata().map(|m| m.len()).unwrap_or(0);
        let counted = crate::telemetry::progress_reader(file, total_bytes, self.data_type.as_str());

        // Multi-member aware: a gzip file may hold several concatenated members (pigz,
        // `cat a.gz b.gz`), and `GzDecoder` stops silently after the first one.
        let decoder = MultiGzDecoder::new(counted);
        // quick-xml 0.42 validates UTF-8 while reading and permanently ends the reader
        // after an encoding error. Normalize the decompressed stream first so malformed
        // source bytes remain visible as U+FFFD without buffering multi-GB dumps in memory.
        let utf8_reader = DecodeReaderBytesBuilder::new().encoding(Some(encoding_rs::UTF_8)).build(decoder);
        let buf_reader = BufReader::new(utf8_reader);

        let mut reader = Reader::from_reader(buf_reader);

        // Discogs dumps are known to ship records containing a bare `&` that does not
        // start an entity reference (e.g. `<title>Tom & Jerry</title>`). quick-xml < 0.39
        // emitted those bytes as text; 0.39+ returns `IllFormed(UnclosedReference)` unless
        // `allow_dangling_amp` is set. Restore the tolerant behaviour so a single legacy
        // escaping defect does not abort a multi-GB dump.
        reader.config_mut().allow_dangling_amp = true;
        // End tags are matched against `open` below, not by quick-xml: its check pops one
        // open name per end tag whatever the name, which leaves its depth wrong after a
        // malformed record (see `OpenElements`). With both settings off, every end tag
        // comes back as an `End` event carrying the name as written.
        reader.config_mut().check_end_names = false;
        reader.config_mut().allow_unmatched_ends = true;

        // Determine the root and record elements based on data type
        let (root_element, target_element) = match self.data_type {
            DataType::Artists => ("artists", "artist"),
            DataType::Labels => ("labels", "label"),
            DataType::Masters => ("masters", "master"),
            DataType::Releases => ("releases", "release"),
        };

        let mut buf = Vec::new();
        let mut record_count = 0u64;
        let mut in_target_element = false;

        // Stack of element contexts for building nested structure
        let mut element_stack: Vec<ElementContext> = Vec::new();
        // The elements open in the document; its depth decides what is a record.
        let mut open = OpenElements::default();

        // Per-record fault isolation state: a malformed record is dropped, and parsing
        // resumes at the next `<target_element>` directly inside the root instead of
        // aborting the file.
        let mut malformed = MalformedRecords::new(file_path, target_element);
        let mut last_error_position = u64::MAX;

        // Whole-document state: the dump's root element must open, with the name this
        // data type's dump uses, and close again before end of input.
        let mut root_opened = false;
        let mut root_closed = false;

        loop {
            let event = match reader.read_event_into(&mut buf) {
                Ok(event) => event,
                Err(quick_xml::Error::Io(e)) => {
                    // The file or the gzip stream failed: truncated download, bad or missing
                    // CRC trailer, not gzip at all. No record after this point can be read,
                    // so this is never a skippable "malformed record".
                    crate::telemetry::record_error(crate::telemetry::Stage::Parse);
                    let position = reader.buffer_position();
                    error!("❌ I/O error reading {:?} at decompressed position {} after {} records: {:#}", file_path, position, record_count, e);
                    return Err(anyhow::Error::new(quick_xml::Error::Io(e))).context(format!(
                        "Failed to read {file_path:?} at decompressed position {position} after {record_count} records (truncated or corrupt gzip?)"
                    ));
                }
                Err(e) if !root_opened || root_closed => {
                    // Outside the root element there is no record to skip and nothing to
                    // resynchronize on: the document itself is broken.
                    crate::telemetry::record_error(crate::telemetry::Stage::Parse);
                    let position = reader.buffer_position();
                    error!("❌ XML error outside the <{}> root element of {:?} at position {}: {:#}", root_element, file_path, position, e);
                    return Err(e).context(format!("XML error outside the <{root_element}> root element of {file_path:?} at position {position}"));
                }
                Err(e) => {
                    // Any other reader error inside the root. Mismatched end tags never get
                    // here (they are matched against `open` in the `End` arm); what is left
                    // either consumes the bad markup and lets parsing go on, or stops the
                    // reader, in which case the root never closes and the file fails below.
                    // No start or end tag was read, so `open` stays as it is.
                    let position = reader.buffer_position();

                    // A repeated error at the same byte offset means the reader made no
                    // forward progress and cannot recover — abort rather than spin forever.
                    if position == last_error_position {
                        crate::telemetry::record_error(crate::telemetry::Stage::Parse);
                        error!("❌ Unrecoverable XML error at position {} (no forward progress): {:#}", position, e);
                        return Err(e).context(format!("Unrecoverable XML parse error at position {position}"));
                    }
                    last_error_position = position;

                    malformed.skip(position, &e);
                    element_stack.clear();
                    in_target_element = false;

                    buf.clear();
                    continue;
                }
            };

            match event {
                Event::Start(e) => {
                    let name = e.name().as_ref().to_owned();
                    open.push(&name);
                    let depth = open.depth();

                    if depth == 1 {
                        check_root(&name, root_element, root_closed, file_path)?;
                        root_opened = true;
                    }

                    if name == target_element && depth == 2 {
                        // Start of a new record at depth 2 (inside container like <artists>).
                        // A same-name element deeper down (`<sublabels><label>`) is not one.
                        if malformed.skipping {
                            debug!("🔄 Resynchronized on <{}> at position {}", target_element, reader.buffer_position());
                            malformed.skipping = false;
                        }
                        in_target_element = true;
                        element_stack.clear();
                    }

                    if in_target_element {
                        element_stack.push(ElementContext::with_attributes(&e));
                    }
                }

                Event::Empty(e) => {
                    // Self-closing element like <artist id="123" />
                    let name = e.name().as_ref().to_owned();
                    let depth = open.depth() + 1;

                    if depth == 1 {
                        // `<artists/>`: a root with no records in it (rejected below).
                        check_root(&name, root_element, root_closed, file_path)?;
                        root_opened = true;
                        root_closed = true;
                    }

                    if name == target_element && depth == 2 {
                        // Self-closing target element (unlikely but handle it)
                        malformed.skipping = false;
                        element_stack.clear();

                        // Send immediately since it's self-closing
                        let record = ElementContext::with_attributes(&e).into_value();
                        if let Value::Object(ref obj) = record {
                            let id = obj.get("@id").or_else(|| obj.get("id")).and_then(|v| v.as_str()).unwrap_or("unknown").to_string();
                            let raw_xml = if self.capture_raw_xml {
                                Some(reconstruct_xml(target_element, &record))
                            } else {
                                None
                            };
                            let message = DataMessage { id, sha256: String::new(), dump_version: String::new(), data: record.clone(), raw_xml };

                            if self.sender.send(message).await.is_err() {
                                warn!("⚠️ Receiver dropped, stopping parsing");
                                return Ok(malformed.summary(record_count));
                            }
                            record_count += 1;
                        }

                        in_target_element = false;
                    } else if in_target_element {
                        // Self-closing child element
                        let child_value = ElementContext::with_attributes(&e).into_value();

                        // Add to parent if we have one
                        if let Some(parent) = element_stack.last_mut() {
                            parent.add_child(name, child_value);
                        }
                    }
                }

                Event::End(e) => {
                    let name = e.name().as_ref().to_owned();
                    let depth = open.depth();

                    if depth == 0 {
                        // Nothing is open: an end tag before the root or after it closed.
                        crate::telemetry::record_error(crate::telemetry::Stage::Parse);
                        let position = reader.buffer_position();
                        error!("❌ End tag </{}> outside the <{}> root element of {:?} at position {}", name, root_element, file_path, position);
                        bail!(
                            "XML error outside the <{root_element}> root element of {file_path:?} at position {position}: end tag </{name}> closes nothing"
                        );
                    }

                    match open.find(&name) {
                        // The end tag of the innermost open element: well-formed.
                        Some(index) if index + 1 == depth => {}
                        // It closes an outer element while inner ones were never closed
                        // (`<artist><name>x</artist>`). Close them all with it, as its author
                        // meant, so the next record is still found directly inside the root.
                        // This is also how `</artists>` ends the file after such a record.
                        Some(index) => {
                            let position = reader.buffer_position();
                            let reason = format!("</{name}> closes <{name}> while <{}> is still open", open.innermost());
                            malformed.skip(position, &reason);
                            element_stack.clear();
                            in_target_element = false;
                            open.close_from(index);
                            if index == 0 {
                                debug!("🔚 </{}> closed the root element at position {} with elements still open", root_element, position);
                                root_closed = true;
                            }
                            buf.clear();
                            continue;
                        }
                        // It matches nothing open: a misspelt end tag (`<name>x</nome>`) or a
                        // stray one. Take it as the end of the innermost element, as quick-xml
                        // does, but never as the end of the root: only `</artists>` ends that.
                        None => {
                            let position = reader.buffer_position();
                            let reason = format!("</{name}> does not match the open <{}>", open.innermost());
                            malformed.skip(position, &reason);
                            element_stack.clear();
                            in_target_element = false;
                            if depth > 1 {
                                open.close_from(depth - 1);
                            }
                            buf.clear();
                            continue;
                        }
                    }

                    if depth == 1 {
                        root_closed = true;
                    }

                    if in_target_element && let Some(context) = element_stack.pop() {
                        let element_value = context.into_value();

                        if name == target_element && depth == 2 {
                            // End of record, send it
                            if let Value::Object(obj) = element_value {
                                // Get ID - try @id first (attribute), then id (child element)
                                let id = obj.get("@id").or_else(|| obj.get("id")).and_then(|v| v.as_str()).unwrap_or("unknown").to_string();

                                // For releases/masters with an @id attribute, the old pyextractor
                                // added a synthetic "id" field alongside @id; drop any such child
                                // so the attribute is the one id. Artists and labels carry theirs
                                // as an <id> child (no @id), kept here as record data. Either way
                                // the normalized record holds `id`, and the hash covers it;
                                // DataMessage's serializer writes it once, in the envelope.
                                let mut final_obj = obj;
                                if final_obj.contains_key("@id") {
                                    final_obj.remove("id");
                                }

                                let final_value = Value::Object(final_obj);
                                let raw_xml = if self.capture_raw_xml {
                                    Some(reconstruct_xml(target_element, &final_value))
                                } else {
                                    None
                                };
                                let message =
                                    DataMessage { id: id.clone(), sha256: String::new(), dump_version: String::new(), data: final_value, raw_xml };

                                if self.sender.send(message).await.is_err() {
                                    warn!("⚠️ Receiver dropped, stopping parsing");
                                    return Ok(malformed.summary(record_count));
                                }

                                record_count += 1;
                                if record_count.is_multiple_of(1000) {
                                    debug!("📊 Parsed {} {} records", record_count, self.data_type);
                                }
                            }

                            in_target_element = false;
                        } else {
                            // End of child element, add to parent
                            if let Some(parent) = element_stack.last_mut() {
                                parent.add_child(name, element_value);
                            }
                        }
                    }

                    open.close_from(depth - 1);
                }

                Event::Text(e) => {
                    if in_target_element && let Some(context) = element_stack.last_mut() {
                        context.text_content.push_str(e.as_ref());
                    }
                }

                // In quick-xml 0.39+, entity references (&amp; &lt; etc.) are emitted as
                // separate GeneralRef events rather than being included in Event::Text bytes.
                Event::GeneralRef(e) => {
                    if in_target_element && let Some(context) = element_stack.last_mut() {
                        if e.is_char_ref() {
                            match e.resolve_char_ref() {
                                Ok(Some(ch)) => context.text_content.push(ch),
                                Ok(None) => {
                                    warn!("⚠️ Unresolvable character reference in XML, dropping");
                                    context.text_content.push('\u{FFFD}');
                                }
                                Err(err) => {
                                    warn!("⚠️ Malformed character reference in XML: {:#}", err);
                                    context.text_content.push('\u{FFFD}');
                                }
                            }
                        } else {
                            match e.as_ref() {
                                "amp" => context.text_content.push('&'),
                                "lt" => context.text_content.push('<'),
                                "gt" => context.text_content.push('>'),
                                "apos" => context.text_content.push('\''),
                                "quot" => context.text_content.push('"'),
                                name => context.text_content.push_str(&format!("&{};", name)),
                            }
                        }
                    }
                }

                Event::CData(e) => {
                    if in_target_element && let Some(context) = element_stack.last_mut() {
                        context.text_content.push_str(e.as_ref());
                    }
                }

                Event::Eof => break,

                _ => {} // Ignore other events (comments, declarations, etc.)
            }

            buf.clear();
        }

        let malformed_records = malformed.count;
        if malformed_records > 0 {
            warn!(
                "⚠️ Skipped {} malformed XML record(s) while parsing {:?} ({} records parsed); first position(s): {:?}",
                malformed_records, file_path, record_count, malformed.first_positions
            );
        }

        // End of input is only success when it ends a whole dump.
        if !root_opened {
            crate::telemetry::record_error(crate::telemetry::Stage::Parse);
            error!("❌ {:?} has no <{}> root element: not a Discogs {} dump", file_path, root_element, self.data_type);
            bail!("{file_path:?} is not a Discogs {} dump: no <{root_element}> root element found", self.data_type);
        }
        if !root_closed {
            crate::telemetry::record_error(crate::telemetry::Stage::Parse);
            error!("❌ {:?} ended before </{}> after {} records: the dump is truncated", file_path, root_element, record_count);
            bail!("{file_path:?} ended before its <{root_element}> root element closed, after {record_count} records: the dump is truncated");
        }
        if record_count == 0 {
            crate::telemetry::record_error(crate::telemetry::Stage::Parse);
            error!("❌ {:?} contains no <{}> records", file_path, target_element);
            bail!("{file_path:?} contains no <{target_element}> records ({malformed_records} malformed record(s) skipped)");
        }

        debug!("✅ Finished parsing {} records from {:?} ({} malformed record(s) skipped)", record_count, file_path, malformed_records);
        Ok(malformed.summary(record_count))
    }
}

/// Check a top-level element against the root element this data type's dump uses.
///
/// Fails fast on the wrong root (an HTML error page, another type's dump) instead of
/// reading the rest of a multi-GB file, and on a second top-level element after the
/// root has closed.
fn check_root(found: &str, root_element: &str, root_closed: bool, file_path: &Path) -> Result<()> {
    if root_closed {
        crate::telemetry::record_error(crate::telemetry::Stage::Parse);
        error!("❌ {:?} has a second top-level element <{}> after </{}>", file_path, found, root_element);
        bail!("{file_path:?} has a second top-level element <{found}> after its <{root_element}> root element closed");
    }
    if found != root_element {
        crate::telemetry::record_error(crate::telemetry::Stage::Parse);
        error!("❌ {:?} has root element <{}>, expected <{}>", file_path, found, root_element);
        bail!("{file_path:?} is not the expected dump: root element is <{found}>, expected <{root_element}>");
    }
    Ok(())
}

/// Reconstruct an XML fragment from a parsed JSON Value using quick-xml::Writer.
fn reconstruct_xml(element_name: &str, value: &Value) -> Vec<u8> {
    use quick_xml::Writer;
    use std::io::Cursor;
    let mut writer = Writer::new(Cursor::new(Vec::new()));
    if let Err(e) = write_element(&mut writer, element_name, value) {
        tracing::warn!("Failed to reconstruct XML for violation report: {e:#}");
        return Vec::new();
    }
    writer.into_inner().into_inner()
}

fn write_element<W: std::io::Write>(writer: &mut quick_xml::Writer<W>, name: &str, value: &Value) -> std::io::Result<()> {
    use quick_xml::events::{BytesEnd, BytesStart, BytesText};

    match value {
        Value::Object(map) => {
            let mut start = BytesStart::new(name);
            for (key, val) in map {
                if let Some(attr_name) = key.strip_prefix('@')
                    && let Value::String(s) = val
                {
                    start.push_attribute((attr_name, s.as_str()));
                }
            }
            writer.write_event(Event::Start(start))?;

            if let Some(Value::String(text)) = map.get("#text") {
                writer.write_event(Event::Text(BytesText::new(text)))?;
            }

            let has_at_id = map.contains_key("@id");
            for (key, val) in map {
                if key.starts_with('@') || key == "#text" {
                    continue;
                }
                if key == "id" && has_at_id {
                    continue;
                }
                match val {
                    Value::Array(arr) => {
                        for item in arr {
                            write_element(writer, key, item)?;
                        }
                    }
                    _ => write_element(writer, key, val)?,
                }
            }
            writer.write_event(Event::End(BytesEnd::new(name)))?;
        }
        Value::String(s) => {
            writer.write_event(Event::Start(BytesStart::new(name)))?;
            writer.write_event(Event::Text(BytesText::new(s)))?;
            writer.write_event(Event::End(BytesEnd::new(name)))?;
        }
        Value::Number(n) => {
            let s = n.to_string();
            writer.write_event(Event::Start(BytesStart::new(name)))?;
            writer.write_event(Event::Text(BytesText::new(&s)))?;
            writer.write_event(Event::End(BytesEnd::new(name)))?;
        }
        Value::Null => {
            writer.write_event(Event::Empty(BytesStart::new(name)))?;
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/parser_tests.rs"]
mod tests;
