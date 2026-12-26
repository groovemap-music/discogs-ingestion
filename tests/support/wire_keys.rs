//! Reads the raw bytes of a published event and reports keys no consumer should see.
//!
//! `serde_json::Value` keeps the last of two equal keys, so once an event is parsed into a
//! `Value` a duplicate is gone. This walks the bytes instead.

use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use std::collections::HashSet;
use std::fmt;

/// Every problem in `payload`: a key repeated within one object (at any depth), or a top-level
/// key that still carries the XML attribute prefix `@`. Fails the test if `payload` is not JSON.
pub fn wire_key_problems(payload: &[u8]) -> Vec<String> {
    let mut problems = Vec::new();
    let mut deserializer = serde_json::Deserializer::from_slice(payload);
    Node { path: String::new(), problems: &mut problems }.deserialize(&mut deserializer).expect("a published event is JSON");
    deserializer.end().expect("a published event is one JSON value");
    problems
}

/// Panics, naming the event, if [`wire_key_problems`] finds anything.
pub fn assert_clean_wire_keys(payload: &[u8]) {
    let problems = wire_key_problems(payload);
    assert!(problems.is_empty(), "{problems:?} in published event {}", String::from_utf8_lossy(payload));
}

struct Node<'a> {
    path: String,
    problems: &'a mut Vec<String>,
}

impl<'de> DeserializeSeed<'de> for Node<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Node<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("any JSON value")
    }

    fn visit_bool<E: Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: Error>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: Error>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: Error>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: Error>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E: Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let Node { path, problems } = self;
        let mut index = 0;
        while seq.next_element_seed(Node { path: format!("{path}[{index}]"), problems: &mut *problems })?.is_some() {
            index += 1;
        }
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let Node { path, problems } = self;
        let top_level = path.is_empty();
        let mut seen = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            let child = if top_level { key.clone() } else { format!("{path}.{key}") };
            if !seen.insert(key.clone()) {
                problems.push(format!("duplicate key `{child}`"));
            }
            if top_level && key.starts_with('@') {
                problems.push(format!("@-prefixed key `{child}`"));
            }
            map.next_value_seed(Node { path: child, problems: &mut *problems })?;
        }
        Ok(())
    }
}
