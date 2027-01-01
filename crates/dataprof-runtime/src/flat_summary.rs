//! Single decoder for the flat summary (`to_dict()` / `summary_json()`).
//!
//! `ReportSide::from_summary_json`, `FindingsInput::try_from(&FlatSummary)`, and
//! Python's `ProfileReport.from_dict()` all decode through [`FlatSummary`].
//! Field names, types, legacy defaults, absence rules, and object-only struct
//! decoding live once here.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;

use dataprof_core::execution::RecoveryEvent;
use dataprof_core::{
    ColumnValueCounts, CsvSourceMetadata, DateGap, FileFormat, NativeType, NestedRecords,
    QualityDimension, QualityScoreWeights, SemanticHintBinding, SlashDateOrder, TypeHomogeneity,
};
use dataprof_metrics::{
    AccuracyMetrics, ColumnWithoutValueChecks, CompletenessMetrics, ConsistencyMetrics,
    PrecisionMetrics, QualityMetrics, ScoreBounds, TimelinessMetrics, UniquenessMetrics,
    ValidityMetrics,
};
use serde::de::{self, Deserialize, DeserializeOwned, DeserializeSeed, Deserializer, Visitor};

use crate::CompositeKeySummary;
use crate::profile_report::{
    AnalysisSettings, MetricSemantics, QualityAnalysisStatus, REPORT_SCHEMA_VERSION,
    ReportGenerator, SourceIdentity,
};

/// Container nesting depth kept when decoding a document.
///
/// No field the decoder reads nests this deep. A deeper container becomes
/// [`RawValue::too_deep`], which is refused only if a field reads it, so an
/// unknown field is ignored whatever it holds.
#[doc(hidden)]
pub const MAX_DEPTH: usize = 64;

/// A map key in a raw summary value, preserving non-string Python keys so they
/// can be refused with their Python `repr()`.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawKey {
    Text(String),
    Other(String),
}

impl RawKey {
    fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s),
            Self::Other(_) => None,
        }
    }
}

impl fmt::Display for RawKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(s) => f.write_str(&py_quoted(s)),
            Self::Other(repr) => f.write_str(repr),
        }
    }
}

/// Untyped tree produced either from JSON text or directly from a Python dict.
///
/// Unlike [`serde_json::Value`], this preserves non-finite floats, huge
/// integers, non-string keys, tuples, and other Python objects so that every
/// validation failure can name the exact field path and the offending value in
/// Python `repr` form.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub enum RawValue {
    Null,
    Bool(bool),
    Int(i128),
    UInt(u128),
    BigInt(String),
    Float(f64),
    Str(String),
    Array(Vec<RawValue>),
    Object(Vec<(RawKey, RawValue)>),
    Other(String),
}

impl RawValue {
    /// The stand-in for a container below [`MAX_DEPTH`].
    pub fn too_deep() -> Self {
        Self::Other(format!("<nested more than {MAX_DEPTH} levels deep>"))
    }

    /// Parse a JSON string into a [`RawValue`], cut at [`MAX_DEPTH`].
    pub fn from_json(text: &str) -> Result<Self, FlatSummaryError> {
        let mut de = serde_json::Deserializer::from_str(text);
        let value = deserialize_raw_depth(&mut de, 0)
            .map_err(|err| FlatSummaryError::InvalidJson(err.to_string()))?;
        de.end()
            .map_err(|err| FlatSummaryError::InvalidJson(err.to_string()))?;
        Ok(value)
    }

    /// Look up a string key in an object.
    pub(crate) fn get(&self, key: &str) -> Option<&RawValue> {
        let Self::Object(entries) = self else {
            return None;
        };
        entries
            .iter()
            .find_map(|(k, v)| (k.as_str() == Some(key)).then_some(v))
    }

    pub(crate) fn as_object(&self) -> Option<&[(RawKey, RawValue)]> {
        match self {
            Self::Object(entries) => Some(entries),
            _ => None,
        }
    }

    pub(crate) fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub(crate) fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Int(n) => u64::try_from(*n).ok(),
            Self::UInt(n) => u64::try_from(*n).ok(),
            _ => None,
        }
    }

    fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "NoneType",
            Self::Bool(_) => "bool",
            Self::Int(_) | Self::UInt(_) | Self::BigInt(_) => "int",
            Self::Float(_) => "float",
            Self::Str(_) => "str",
            Self::Array(_) => "list",
            Self::Object(_) => "dict",
            Self::Other(_) => "object",
        }
    }
}

impl fmt::Display for RawValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("None"),
            Self::Bool(true) => f.write_str("True"),
            Self::Bool(false) => f.write_str("False"),
            Self::Int(n) => write!(f, "{n}"),
            Self::UInt(n) => write!(f, "{n}"),
            Self::BigInt(digits) => f.write_str(digits),
            Self::Float(v) => {
                if v.is_nan() {
                    f.write_str("nan")
                } else if v.is_infinite() {
                    f.write_str(if v.is_sign_positive() { "inf" } else { "-inf" })
                } else {
                    write!(f, "{v}")
                }
            }
            Self::Str(s) => f.write_str(&py_quoted(s)),
            Self::Array(items) => {
                f.write_str("[")?;
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{item}")?;
                }
                f.write_str("]")
            }
            Self::Object(entries) => {
                f.write_str("{")?;
                for (i, (k, v)) in entries.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{k}: {v}")?;
                }
                f.write_str("}")
            }
            Self::Other(repr) => f.write_str(repr),
        }
    }
}

fn py_quoted(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::with_capacity(text.len() + 2);
    out.push(quote);
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if c.is_control() => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

impl<'de> Deserialize<'de> for RawValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_raw_depth(deserializer, 0)
    }
}

struct RawDepthSeed(usize);

impl<'de> DeserializeSeed<'de> for RawDepthSeed {
    type Value = RawValue;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<RawValue, D::Error> {
        deserialize_raw_depth(deserializer, self.0)
    }
}

/// JSON text may repeat a key. The last value wins, as it does for
/// `serde_json::Value` and Python's `json`, and every reader of the tree then
/// sees one value per key.
fn keep_last_of_repeated_keys(entries: &mut Vec<(RawKey, RawValue)>) {
    let mut seen = HashSet::with_capacity(entries.len());
    let last: Vec<bool> = entries
        .iter()
        .rev()
        .map(|(key, _)| seen.insert(key.as_str()))
        .collect();
    if seen.len() < entries.len() {
        let mut last = last.into_iter().rev();
        entries.retain(|_| last.next().unwrap_or(true));
    }
}

fn deserialize_raw_depth<'de, D: Deserializer<'de>>(
    deserializer: D,
    depth: usize,
) -> Result<RawValue, D::Error> {
    struct RawVisitor(usize);

    impl<'de> Visitor<'de> for RawVisitor {
        type Value = RawValue;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("any valid JSON value")
        }

        fn visit_unit<E: de::Error>(self) -> Result<RawValue, E> {
            Ok(RawValue::Null)
        }

        fn visit_none<E: de::Error>(self) -> Result<RawValue, E> {
            Ok(RawValue::Null)
        }

        fn visit_bool<E: de::Error>(self, v: bool) -> Result<RawValue, E> {
            Ok(RawValue::Bool(v))
        }

        fn visit_i64<E: de::Error>(self, v: i64) -> Result<RawValue, E> {
            Ok(RawValue::Int(i128::from(v)))
        }

        fn visit_u64<E: de::Error>(self, v: u64) -> Result<RawValue, E> {
            Ok(RawValue::Int(i128::from(v)))
        }

        fn visit_i128<E: de::Error>(self, v: i128) -> Result<RawValue, E> {
            Ok(RawValue::Int(v))
        }

        fn visit_u128<E: de::Error>(self, v: u128) -> Result<RawValue, E> {
            if let Ok(signed) = i128::try_from(v) {
                Ok(RawValue::Int(signed))
            } else {
                Ok(RawValue::UInt(v))
            }
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<RawValue, E> {
            Ok(RawValue::Float(v))
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<RawValue, E> {
            Ok(RawValue::Str(v.to_string()))
        }

        fn visit_string<E: de::Error>(self, v: String) -> Result<RawValue, E> {
            Ok(RawValue::Str(v))
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<RawValue, A::Error> {
            if self.0 >= MAX_DEPTH {
                while seq.next_element::<de::IgnoredAny>()?.is_some() {}
                return Ok(RawValue::too_deep());
            }
            let mut items = Vec::new();
            while let Some(item) = seq.next_element_seed(RawDepthSeed(self.0 + 1))? {
                items.push(item);
            }
            Ok(RawValue::Array(items))
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<RawValue, A::Error> {
            if self.0 >= MAX_DEPTH {
                while map
                    .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
                    .is_some()
                {}
                return Ok(RawValue::too_deep());
            }
            let mut entries = Vec::new();
            while let Some(key) = map.next_key::<String>()? {
                let value = map.next_value_seed(RawDepthSeed(self.0 + 1))?;
                entries.push((RawKey::Text(key), value));
            }
            keep_last_of_repeated_keys(&mut entries);
            Ok(RawValue::Object(entries))
        }
    }

    deserializer.deserialize_any(RawVisitor(depth))
}

// ---------------------------------------------------------------------------
// Object-only, path-tracking Serde Deserializer over &RawValue
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum PathSegment {
    Key(String),
    Index(usize),
}

#[derive(Debug, Default)]
struct PathStack {
    segments: RefCell<Vec<PathSegment>>,
}

impl PathStack {
    fn push_key(&self, key: String) {
        self.segments.borrow_mut().push(PathSegment::Key(key));
    }

    fn push_index(&self, index: usize) {
        self.segments.borrow_mut().push(PathSegment::Index(index));
    }

    fn pop(&self) {
        self.segments.borrow_mut().pop();
    }

    fn format(&self, base: &str) -> String {
        let mut out = base.to_string();
        for seg in self.segments.borrow().iter() {
            match seg {
                PathSegment::Key(k) => {
                    if !out.is_empty() {
                        out.push('.');
                    }
                    out.push_str(k);
                }
                PathSegment::Index(i) => {
                    out.push('[');
                    out.push_str(&i.to_string());
                    out.push(']');
                }
            }
        }
        out
    }

    fn resolve<'a>(&self, root: &'a RawValue) -> &'a RawValue {
        let mut cur = root;
        for seg in self.segments.borrow().iter() {
            match (cur, seg) {
                (RawValue::Object(entries), PathSegment::Key(k)) => {
                    if let Some((_, v)) = entries.iter().rev().find(|(ek, _)| {
                        ek.as_str() == Some(k.as_str()) || matches!(ek, RawKey::Other(r) if r == k)
                    }) {
                        cur = v;
                    } else {
                        break;
                    }
                }
                (RawValue::Array(items), PathSegment::Index(i)) => {
                    if let Some(v) = items.get(*i) {
                        cur = v;
                    } else {
                        break;
                    }
                }
                _ => break,
            }
        }
        cur
    }
}

#[derive(Debug, Clone)]
struct DeError(String);

impl fmt::Display for DeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DeError {}

impl de::Error for DeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

struct RawDeserializer<'a> {
    value: &'a RawValue,
    path: &'a PathStack,
}

impl<'a> RawDeserializer<'a> {
    /// A tuple visitor reads `len` items and leaves the rest, so a longer list
    /// is refused here rather than silently shortened.
    fn deserialize_list_of<V: Visitor<'a>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Array(items) if items.len() != len => Err(DeError(format!(
                "expected a list of {len} items, got {}",
                items.len()
            ))),
            _ => self.deserialize_seq(visitor),
        }
    }

    fn new(value: &'a RawValue, path: &'a PathStack) -> Self {
        Self { value, path }
    }

    fn visit_number_as_f64<V: Visitor<'a>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Float(v) if v.is_finite() => visitor.visit_f64(*v),
            RawValue::Float(v) => Err(DeError(format!("non-finite float {v}"))),
            RawValue::Int(n) => visitor.visit_f64(*n as f64),
            RawValue::UInt(n) => visitor.visit_f64(*n as f64),
            RawValue::BigInt(digits) => match digits.parse::<f64>() {
                Ok(v) if v.is_finite() => visitor.visit_f64(v),
                _ => Err(DeError(format!(
                    "integer {digits} is outside finite float range"
                ))),
            },
            other => Err(DeError(format!("expected a finite number, got {other}"))),
        }
    }
}

/// Deserialize any `DeserializeOwned` type from a [`RawValue`] using object-only
/// struct decoding (rejecting JSON arrays for structs and struct variants).
pub(crate) fn deserialize_object_only<T: DeserializeOwned>(raw: &RawValue) -> Result<T, String> {
    let path = PathStack::default();
    T::deserialize(RawDeserializer::new(raw, &path)).map_err(|err| err.0)
}

fn deserialize_with_path<T: DeserializeOwned>(
    raw: &RawValue,
    base_path: &str,
) -> Result<T, (String, String, String)> {
    let path = PathStack::default();
    T::deserialize(RawDeserializer::new(raw, &path)).map_err(|err| {
        let full_path = path.format(base_path);
        let offending = path.resolve(raw).to_string();
        (full_path, offending, err.0)
    })
}

macro_rules! raw_int_deserializer {
    ($method:ident, $visit:ident, $ty:ty) => {
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
            match self.value {
                RawValue::Int(n) => match <$ty>::try_from(*n) {
                    Ok(v) => visitor.$visit(v),
                    Err(_) => Err(DeError(format!(
                        "integer {n} out of range for {}",
                        stringify!($ty)
                    ))),
                },
                RawValue::UInt(n) => match <$ty>::try_from(*n) {
                    Ok(v) => visitor.$visit(v),
                    Err(_) => Err(DeError(format!(
                        "integer {n} out of range for {}",
                        stringify!($ty)
                    ))),
                },
                other => Err(DeError(format!(
                    "expected {}, got {other}",
                    stringify!($ty)
                ))),
            }
        }
    };
}

impl<'de> Deserializer<'de> for RawDeserializer<'de> {
    type Error = DeError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Null => visitor.visit_unit(),
            RawValue::Bool(b) => visitor.visit_bool(*b),
            RawValue::Int(n) => {
                if let Ok(u) = u64::try_from(*n) {
                    visitor.visit_u64(u)
                } else if let Ok(i) = i64::try_from(*n) {
                    visitor.visit_i64(i)
                } else {
                    visitor.visit_i128(*n)
                }
            }
            RawValue::UInt(n) => visitor.visit_u128(*n),
            RawValue::BigInt(digits) => Err(DeError(format!("integer {digits} out of range"))),
            RawValue::Float(v) if v.is_finite() => visitor.visit_f64(*v),
            RawValue::Float(v) => Err(DeError(format!("non-finite float {v}"))),
            RawValue::Str(s) => visitor.visit_borrowed_str(s),
            RawValue::Array(items) => visitor.visit_seq(RawSeqAccess {
                items,
                index: 0,
                path: self.path,
            }),
            RawValue::Object(entries) => visitor.visit_map(RawMapAccess {
                entries,
                index: 0,
                current_key: None,
                path: self.path,
            }),
            RawValue::Other(repr) => Err(DeError(format!("unsupported value {repr}"))),
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Bool(b) => visitor.visit_bool(*b),
            other => Err(DeError(format!("expected a boolean, got {other}"))),
        }
    }

    raw_int_deserializer!(deserialize_i8, visit_i8, i8);
    raw_int_deserializer!(deserialize_i16, visit_i16, i16);
    raw_int_deserializer!(deserialize_i32, visit_i32, i32);
    raw_int_deserializer!(deserialize_i64, visit_i64, i64);
    raw_int_deserializer!(deserialize_i128, visit_i128, i128);
    raw_int_deserializer!(deserialize_u8, visit_u8, u8);
    raw_int_deserializer!(deserialize_u16, visit_u16, u16);
    raw_int_deserializer!(deserialize_u32, visit_u32, u32);
    raw_int_deserializer!(deserialize_u64, visit_u64, u64);
    raw_int_deserializer!(deserialize_u128, visit_u128, u128);

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        self.visit_number_as_f64(visitor)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        self.visit_number_as_f64(visitor)
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Str(s) => visitor.visit_borrowed_str(s),
            other => Err(DeError(format!("expected a string, got {other}"))),
        }
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Str(s) => visitor.visit_borrowed_str(s),
            other => Err(DeError(format!("expected a string, got {other}"))),
        }
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, DeError> {
        Err(DeError(format!("expected bytes, got {}", self.value)))
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Null => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Null => visitor.visit_unit(),
            other => Err(DeError(format!("expected null, got {other}"))),
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Array(items) => visitor.visit_seq(RawSeqAccess {
                items,
                index: 0,
                path: self.path,
            }),
            other => Err(DeError(format!("expected a list, got {other}"))),
        }
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.deserialize_list_of(len, visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.deserialize_list_of(len, visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Object(entries) => visitor.visit_map(RawMapAccess {
                entries,
                index: 0,
                current_key: None,
                path: self.path,
            }),
            other => Err(DeError(format!("expected a mapping, got {other}"))),
        }
    }

    /// Structs are strictly object-only: a JSON list is always refused.
    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.deserialize_map(visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        match self.value {
            RawValue::Str(s) => visitor.visit_enum(de::value::BorrowedStrDeserializer::new(s)),
            RawValue::Object(entries) if entries.len() == 1 => {
                let (key, value) = &entries[0];
                visitor.visit_enum(RawEnumAccess {
                    key,
                    value,
                    path: self.path,
                })
            }
            other => Err(DeError(format!(
                "expected a string or single-entry mapping, got {other}"
            ))),
        }
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_unit()
    }
}

struct RawSeqAccess<'a> {
    items: &'a [RawValue],
    index: usize,
    path: &'a PathStack,
}

impl<'de> de::SeqAccess<'de> for RawSeqAccess<'de> {
    type Error = DeError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, DeError> {
        let Some(item) = self.items.get(self.index) else {
            return Ok(None);
        };
        let idx = self.index;
        self.index += 1;
        self.path.push_index(idx);
        let value = seed.deserialize(RawDeserializer::new(item, self.path))?;
        self.path.pop();
        Ok(Some(value))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.items.len() - self.index)
    }
}

struct RawMapAccess<'a> {
    entries: &'a [(RawKey, RawValue)],
    index: usize,
    current_key: Option<&'a RawKey>,
    path: &'a PathStack,
}

impl<'de> de::MapAccess<'de> for RawMapAccess<'de> {
    type Error = DeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, DeError> {
        let Some((key, _)) = self.entries.get(self.index) else {
            return Ok(None);
        };
        self.current_key = Some(key);
        let decoded = seed.deserialize(RawKeyDeserializer(key))?;
        Ok(Some(decoded))
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, DeError> {
        let (key, value) = &self.entries[self.index];
        self.index += 1;
        let segment = match key {
            RawKey::Text(s) => s.clone(),
            RawKey::Other(repr) => repr.clone(),
        };
        self.path.push_key(segment);
        let decoded = seed.deserialize(RawDeserializer::new(value, self.path))?;
        self.path.pop();
        Ok(decoded)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.entries.len() - self.index)
    }
}

struct RawEnumAccess<'a> {
    key: &'a RawKey,
    value: &'a RawValue,
    path: &'a PathStack,
}

impl<'de> de::EnumAccess<'de> for RawEnumAccess<'de> {
    type Error = DeError;
    type Variant = RawVariantAccess<'de>;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), DeError> {
        let variant = seed.deserialize(RawKeyDeserializer(self.key))?;
        Ok((
            variant,
            RawVariantAccess {
                key: self.key,
                value: self.value,
                path: self.path,
            },
        ))
    }
}

struct RawVariantAccess<'a> {
    key: &'a RawKey,
    value: &'a RawValue,
    path: &'a PathStack,
}

impl<'de> de::VariantAccess<'de> for RawVariantAccess<'de> {
    type Error = DeError;

    fn unit_variant(self) -> Result<(), DeError> {
        match self.value {
            RawValue::Null => Ok(()),
            other => Err(DeError(format!("expected unit variant, got {other}"))),
        }
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, DeError> {
        if let RawKey::Text(k) = self.key {
            self.path.push_key(k.clone());
        }
        let val = seed.deserialize(RawDeserializer::new(self.value, self.path))?;
        if matches!(self.key, RawKey::Text(_)) {
            self.path.pop();
        }
        Ok(val)
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, DeError> {
        RawDeserializer::new(self.value, self.path).deserialize_list_of(len, visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        if let RawKey::Text(k) = self.key {
            self.path.push_key(k.clone());
        }
        let val = RawDeserializer::new(self.value, self.path).deserialize_map(visitor)?;
        if matches!(self.key, RawKey::Text(_)) {
            self.path.pop();
        }
        Ok(val)
    }
}

/// Validates JSON-number integer strings (no leading zeros like `"01"` or `"-0"`).
fn is_json_signed_int_key(s: &str) -> bool {
    if s == "0" {
        return true;
    }
    let digits = s.strip_prefix('-').unwrap_or(s);
    let mut bytes = digits.bytes();
    matches!(bytes.next(), Some(b'1'..=b'9')) && bytes.all(|b| b.is_ascii_digit())
}

fn is_json_unsigned_int_key(s: &str) -> bool {
    if s == "0" {
        return true;
    }
    let mut bytes = s.bytes();
    matches!(bytes.next(), Some(b'1'..=b'9')) && bytes.all(|b| b.is_ascii_digit())
}

struct RawKeyDeserializer<'a>(&'a RawKey);

impl<'a> RawKeyDeserializer<'a> {
    fn text(&self) -> Result<&'a str, DeError> {
        match self.0 {
            RawKey::Text(s) => Ok(s),
            RawKey::Other(repr) => Err(DeError(format!("map key must be a string, got {repr}"))),
        }
    }
}

macro_rules! raw_key_signed {
    ($method:ident, $visit:ident, $ty:ty) => {
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
            let s = self.text()?;
            if !is_json_signed_int_key(s) {
                return Err(DeError(format!("invalid integer key {s:?}")));
            }
            let n: $ty = s
                .parse()
                .map_err(|_| DeError(format!("integer key {s:?} out of range")))?;
            visitor.$visit(n)
        }
    };
}

macro_rules! raw_key_unsigned {
    ($method:ident, $visit:ident, $ty:ty) => {
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
            let s = self.text()?;
            if !is_json_unsigned_int_key(s) {
                return Err(DeError(format!("invalid unsigned integer key {s:?}")));
            }
            let n: $ty = s
                .parse()
                .map_err(|_| DeError(format!("integer key {s:?} out of range")))?;
            visitor.$visit(n)
        }
    };
}

impl<'de> Deserializer<'de> for RawKeyDeserializer<'de> {
    type Error = DeError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_borrowed_str(self.text()?)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_borrowed_str(self.text()?)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_borrowed_str(self.text()?)
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_borrowed_str(self.text()?)
    }

    raw_key_signed!(deserialize_i8, visit_i8, i8);
    raw_key_signed!(deserialize_i16, visit_i16, i16);
    raw_key_signed!(deserialize_i32, visit_i32, i32);
    raw_key_signed!(deserialize_i64, visit_i64, i64);
    raw_key_signed!(deserialize_i128, visit_i128, i128);
    raw_key_unsigned!(deserialize_u8, visit_u8, u8);
    raw_key_unsigned!(deserialize_u16, visit_u16, u16);
    raw_key_unsigned!(deserialize_u32, visit_u32, u32);
    raw_key_unsigned!(deserialize_u64, visit_u64, u64);
    raw_key_unsigned!(deserialize_u128, visit_u128, u128);

    serde::forward_to_deserialize_any! {
        bool f32 f64 char bytes byte_buf option unit unit_struct newtype_struct
        seq tuple tuple_struct map struct enum ignored_any
    }
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

/// Why a flat summary could not be decoded.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlatSummaryError {
    InvalidJson(String),
    NotAMapping,
    MissingRequiredStructure,
    UnsupportedSchemaVersion {
        version: u64,
        max: u32,
    },
    QualityStatus(String),
    Field {
        path: String,
        expected: String,
        got: String,
    },
}

impl fmt::Display for FlatSummaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidJson(msg) => write!(f, "from_dict(): invalid JSON: {msg}"),
            Self::NotAMapping | Self::MissingRequiredStructure => write!(
                f,
                "from_dict() expects a mapping produced by ProfileReport.to_dict() \
                 (with 'source', 'columns', and 'execution' keys)."
            ),
            Self::UnsupportedSchemaVersion { version, max } => write!(
                f,
                "This report uses schema version {version}, but this dataprof \
                 reads up to version {max}. Upgrade dataprof to load it."
            ),
            Self::QualityStatus(msg) => f.write_str(msg),
            Self::Field {
                path,
                expected,
                got,
            } => write!(f, "from_dict(): '{path}' must be {expected}, got {got}."),
        }
    }
}

impl std::error::Error for FlatSummaryError {}

// ---------------------------------------------------------------------------
// ObjectReader: one small mechanism for "absent is legacy, explicit null is
// malformed" and path-carrying errors.
// ---------------------------------------------------------------------------

struct ObjectReader<'a> {
    entries: &'a [(RawKey, RawValue)],
    prefix: String,
}

impl<'a> ObjectReader<'a> {
    fn fingerprint(&self, key: &str) -> Result<Option<String>, FlatSummaryError> {
        match self.get(key) {
            None => Ok(None),
            Some(RawValue::Str(s))
                if s.len() == 32 && s.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f')) =>
            {
                Ok(Some(s.clone()))
            }
            Some(value) => Err(FlatSummaryError::Field {
                path: self.path(key),
                expected: "32 lowercase hexadecimal digits".to_string(),
                got: value.to_string(),
            }),
        }
    }

    fn from_raw(raw: &'a RawValue, path: &str, expected: &str) -> Result<Self, FlatSummaryError> {
        let Some(entries) = raw.as_object() else {
            return Err(FlatSummaryError::Field {
                path: path.to_string(),
                expected: expected.to_string(),
                got: raw.to_string(),
            });
        };
        Ok(Self {
            entries,
            prefix: path.to_string(),
        })
    }

    fn path(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            key.to_string()
        } else {
            format!("{}.{key}", self.prefix)
        }
    }

    fn get(&self, key: &str) -> Option<&'a RawValue> {
        self.entries
            .iter()
            .find_map(|(k, v)| (k.as_str() == Some(key)).then_some(v))
    }

    /// Absent -> `Ok(None)`. Explicit `null` -> `Ok(None)`. Malformed -> `Err`.
    fn opt_nullable<T: DeserializeOwned>(
        &self,
        key: &str,
        expected: &str,
    ) -> Result<Option<T>, FlatSummaryError> {
        let Some(value) = self.get(key) else {
            return Ok(None);
        };
        if value.is_null() {
            return Ok(None);
        }
        let field_path = self.path(key);
        deserialize_object_only::<T>(value)
            .map(Some)
            .map_err(|_| FlatSummaryError::Field {
                path: field_path,
                expected: expected.to_string(),
                got: value.to_string(),
            })
    }

    /// Absent -> `Ok(None)`. Explicit `null` -> `Err` (malformed).
    fn opt_present<T: DeserializeOwned>(
        &self,
        key: &str,
        expected: &str,
    ) -> Result<Option<T>, FlatSummaryError> {
        let Some(value) = self.get(key) else {
            return Ok(None);
        };
        let field_path = self.path(key);
        if value.is_null() {
            return Err(FlatSummaryError::Field {
                path: field_path,
                expected: expected.to_string(),
                got: value.to_string(),
            });
        }
        deserialize_object_only::<T>(value)
            .map(Some)
            .map_err(|_| FlatSummaryError::Field {
                path: field_path,
                expected: expected.to_string(),
                got: value.to_string(),
            })
    }

    /// Like [`opt_present`], but reports the deepest failing nested path inside
    /// a structured value (for example `analysis_settings.columns` or
    /// `quality.timeliness.clock`).
    fn opt_present_nested<T: DeserializeOwned>(
        &self,
        key: &str,
        expected: &str,
    ) -> Result<Option<T>, FlatSummaryError> {
        let Some(value) = self.get(key) else {
            return Ok(None);
        };
        let field_path = self.path(key);
        if value.is_null() {
            return Err(FlatSummaryError::Field {
                path: field_path,
                expected: expected.to_string(),
                got: value.to_string(),
            });
        }
        deserialize_with_path::<T>(value, &field_path)
            .map(Some)
            .map_err(|(full_path, offending, detail)| {
                let exp = if full_path == field_path {
                    format!("{expected} ({detail})")
                } else {
                    format!("valid ({detail})")
                };
                FlatSummaryError::Field {
                    path: full_path,
                    expected: exp,
                    got: offending,
                }
            })
    }

    /// Like [`opt_nullable`], reporting the deepest failing nested path.
    fn opt_nullable_nested<T: DeserializeOwned>(
        &self,
        key: &str,
        expected: &str,
    ) -> Result<Option<T>, FlatSummaryError> {
        let Some(value) = self.get(key) else {
            return Ok(None);
        };
        if value.is_null() {
            return Ok(None);
        }
        let field_path = self.path(key);
        deserialize_with_path::<T>(value, &field_path)
            .map(Some)
            .map_err(|(full_path, offending, detail)| {
                let exp = if full_path == field_path {
                    format!("{expected} ({detail})")
                } else {
                    format!("valid ({detail})")
                };
                FlatSummaryError::Field {
                    path: full_path,
                    expected: exp,
                    got: offending,
                }
            })
    }

    /// Absent -> `Ok(default)`. Explicit `null` or wrong type -> `Err`.
    fn opt_default<T: DeserializeOwned>(
        &self,
        key: &str,
        expected: &str,
        default: T,
    ) -> Result<T, FlatSummaryError> {
        match self.opt_present::<T>(key, expected)? {
            Some(v) => Ok(v),
            None => Ok(default),
        }
    }

    /// Required key; absent or wrong type -> `Err`.
    fn req<T: DeserializeOwned>(&self, key: &str, expected: &str) -> Result<T, FlatSummaryError> {
        let field_path = self.path(key);
        let Some(value) = self.get(key) else {
            return Err(FlatSummaryError::Field {
                path: field_path,
                expected: expected.to_string(),
                got: "missing".to_string(),
            });
        };
        deserialize_object_only::<T>(value).map_err(|_| FlatSummaryError::Field {
            path: field_path,
            expected: expected.to_string(),
            got: value.to_string(),
        })
    }
}

// ---------------------------------------------------------------------------
// Typed FlatSummary model
// ---------------------------------------------------------------------------

/// The one decoded representation of a flat summary (`to_dict()` / `summary_json()`).
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct FlatSummary {
    /// Absent on pre-0.10 documents (`None`).
    pub schema_version: Option<u32>,
    pub source: String,
    /// Verbatim source type string (`"file"`, `"dataframe"`, or a future kind).
    pub source_type: Option<String>,
    pub source_format: Option<FileFormat>,
    pub columns_declared: Option<bool>,
    pub execution: FlatExecution,
    pub columns: Vec<FlatColumn>,
    pub quality: Option<FlatQuality>,
    pub quality_status: QualityAnalysisStatus,
    pub semantic_hint_bindings: Vec<SemanticHintBinding>,
    pub metric_semantics: Option<MetricSemantics>,
    pub struct_parent_null_columns: BTreeSet<String>,
    pub analysis_settings: Option<AnalysisSettings>,
    pub composite_keys: Option<Vec<CompositeKeySummary>>,
    pub groups: Option<FlatGroups>,
    pub generator: Option<ReportGenerator>,
    pub source_identity: Option<SourceIdentity>,
    pub row_fingerprint: Option<String>,
    pub csv_metadata: Option<CsvSourceMetadata>,
}

#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FlatExecution {
    pub engine: Option<String>,
    pub recovery_events: Option<Vec<RecoveryEvent>>,
    pub rows_processed: Option<usize>,
    pub columns_detected: Option<usize>,
    pub scan_time_ms: Option<u128>,
    pub source_exhausted: Option<bool>,
    pub truncation_reason: Option<String>,
    pub bytes_consumed: Option<u64>,
    pub throughput_rows_sec: Option<f64>,
    pub memory_peak_mb: Option<f64>,
    pub error_count: Option<usize>,
    pub ragged_row_count: Option<usize>,
    pub unterminated_quote: Option<bool>,
    pub nested_records: Option<NestedRecords>,
    pub sampling_applied: Option<bool>,
    pub sampling_ratio: Option<f64>,
    pub sampled_row_ranges: Option<Vec<[u64; 2]>>,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct FlatGroupItem {
    pub key: Vec<Option<String>>,
    pub rows: usize,
    pub column_profiles: Vec<FlatColumn>,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub enum FlatGroups {
    Complete {
        columns: Vec<String>,
        limit: usize,
        items: Vec<FlatGroupItem>,
        slash_date_order: Option<SlashDateOrder>,
    },
    Exceeded {
        columns: Vec<String>,
        limit: usize,
        slash_date_order: Option<SlashDateOrder>,
    },
    Withheld {
        columns: Vec<String>,
        limit: usize,
        reason: String,
    },
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct FlatColumn {
    pub name: String,
    pub data_type: Option<String>,
    pub total_count: Option<usize>,
    pub null_count: Option<usize>,
    pub fingerprint: Option<String>,
    pub null_percentage: Option<f64>,
    pub unique_count: Option<usize>,
    pub unique_count_is_approximate: Option<bool>,
    pub uniqueness_ratio: Option<f64>,
    pub invalid_count: Option<usize>,
    pub type_homogeneity: Option<TypeHomogeneity>,
    pub locale_number_count: Option<usize>,
    pub zero_padded_count: Option<usize>,
    pub dot_grouped_count: Option<usize>,

    pub date_formats: Option<std::collections::BTreeMap<String, usize>>,

    pub has_native_dates: bool,
    pub numeric_date_count: Option<usize>,
    pub numeric_date_form: Option<dataprof_core::NumericDateForm>,
    pub pattern_values_checked: Option<usize>,
    pub native_type: Option<NativeType>,
    pub value_counts: Option<ColumnValueCounts>,
    pub value_bounds: Option<dataprof_core::ColumnValueBounds>,
    pub stats: Option<FlatColumnStats>,
    pub patterns: Option<Vec<FlatPattern>>,
}

#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FlatQuartiles {
    pub q1: Option<f64>,
    pub q2: Option<f64>,
    pub q3: Option<f64>,
    /// Outer `None` means `iqr` key was absent; `Some(None)` means explicit `null`.
    pub iqr: Option<Option<f64>>,
}

#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FlatColumnStats {
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub mean: Option<f64>,
    pub std_dev: Option<f64>,
    pub variance: Option<f64>,
    pub median: Option<f64>,
    pub mode: Option<f64>,
    pub skewness: Option<f64>,
    pub kurtosis: Option<f64>,
    pub coefficient_of_variation: Option<f64>,
    pub quartiles: Option<FlatQuartiles>,
    pub is_approximate: Option<bool>,
    pub outlier_count: Option<usize>,
    /// Preserves the input keys and order (canonical order is min, max, median, q1, q2, q3, mode).
    pub exact: Option<Vec<(String, Option<String>)>>,
    pub min_length: Option<usize>,
    pub max_length: Option<usize>,
    pub avg_length: Option<f64>,
    pub true_count: Option<usize>,
    pub false_count: Option<usize>,
    pub true_ratio: Option<f64>,
    pub min_datetime: Option<String>,
    pub max_datetime: Option<String>,
    pub duration_days: Option<f64>,
    pub year_distribution: Option<BTreeMap<i32, usize>>,
    pub month_distribution: Option<BTreeMap<u32, usize>>,
    pub day_of_week_distribution: Option<BTreeMap<String, usize>>,
    pub hour_distribution: Option<BTreeMap<u32, usize>>,
    pub slash_date_order: Option<SlashDateOrder>,
    pub largest_gap: Option<DateGap>,
}

impl FlatColumnStats {
    pub(crate) fn has_date_stats(&self) -> bool {
        self.min_datetime.is_some()
            || self.max_datetime.is_some()
            || self.duration_days.is_some()
            || self.year_distribution.is_some()
            || self.month_distribution.is_some()
            || self.day_of_week_distribution.is_some()
            || self.hour_distribution.is_some()
            || self.slash_date_order.is_some()
            || self.largest_gap.is_some()
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct FlatPattern {
    pub name: String,
    pub regex: String,
    pub match_count: usize,
    pub match_percentage: f64,
    /// Kept as a string so a category added by a later release stays readable.
    pub category: String,
    pub confidence: f64,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct FlatQuality {
    pub overall_score: Option<f64>,
    pub assessed_dimensions: Vec<QualityDimension>,
    /// Preserves input key order (or the 7 known dimensions mapped to `None` when absent).
    pub dimension_scores: Vec<(String, Option<f64>)>,
    pub low_sample_warning: bool,
    pub exact_dimensions: Option<Vec<String>>,
    pub sampled_dimensions: Option<Vec<String>>,
    pub diagnostic_sampled_dimensions: Option<Vec<String>>,
    pub score_bounds: Option<ScoreBounds>,
    pub columns_without_value_checks: Option<Vec<ColumnWithoutValueChecks>>,
    /// `None` when absent from the summary; accessors supply defaults while
    /// re-export and `ReportSide` preserve the absence.
    pub score_weights: Option<QualityScoreWeights>,
    pub completeness: Option<CompletenessMetrics>,
    pub consistency: Option<ConsistencyMetrics>,
    pub uniqueness: Option<UniquenessMetrics>,
    pub accuracy: Option<AccuracyMetrics>,
    pub timeliness: Option<TimelinessMetrics>,
    pub validity: Option<ValidityMetrics>,
    pub precision: Option<PrecisionMetrics>,
    /// The field names each metric block holds. The typed metrics read a
    /// counter an older release did not write as zero, and an export must not
    /// record that zero.
    recorded: BTreeMap<&'static str, BTreeSet<String>>,
}

/// The metric blocks of `quality`, one per dimension.
const METRIC_BLOCKS: [&str; 7] = [
    "completeness",
    "consistency",
    "uniqueness",
    "accuracy",
    "timeliness",
    "validity",
    "precision",
];

impl FlatQuality {
    /// Whether the summary recorded `field` in the metric block `block`.
    pub fn records(&self, block: &str, field: &str) -> bool {
        self.recorded
            .get(block)
            .is_some_and(|fields| fields.contains(field))
    }

    /// Decode a standalone `quality` JSON object (used by
    /// [`crate::ReportSide::summary_quality_unlisted_components`]).
    pub(crate) fn from_json(text: &str) -> Result<Self, FlatSummaryError> {
        let raw = RawValue::from_json(text)?;
        decode_quality(&raw)
    }

    /// Components carrying signal that neither recorded coverage list names.
    /// Empty for a summary written before 0.14 (which records no exact list).
    pub(crate) fn unlisted_components(&self) -> Vec<String> {
        match (&self.exact_dimensions, &self.sampled_dimensions) {
            (Some(exact), Some(sampled)) => {
                self.signal_metrics().unlisted_components(exact, sampled)
            }
            _ => Vec::new(),
        }
    }

    fn signal_metrics(&self) -> QualityMetrics {
        let mut metrics = QualityMetrics::default();
        metrics.completeness = self
            .completeness
            .as_ref()
            .map(|_| CompletenessMetrics::default());
        metrics.consistency = self
            .consistency
            .as_ref()
            .map(|_| ConsistencyMetrics::default());
        metrics.uniqueness = self.uniqueness.as_ref().map(|u| {
            let mut uniqueness = UniquenessMetrics::default();
            uniqueness.rows_checked = u.rows_checked;
            uniqueness.key_column = u.key_column.clone();
            uniqueness.key_values_checked = u.key_values_checked;
            uniqueness.key_uniqueness =
                (u.key_column.is_some() && u.key_values_checked != Some(0)).then_some(0.0);
            uniqueness
        });
        metrics.accuracy = self.accuracy.as_ref().map(|_| AccuracyMetrics::default());
        metrics.timeliness = self
            .timeliness
            .as_ref()
            .map(|_| TimelinessMetrics::default());
        metrics.validity = self.validity.as_ref().map(|_| ValidityMetrics::default());
        metrics.precision = self.precision.as_ref().map(|_| PrecisionMetrics::default());
        metrics
    }

    pub(crate) fn dimension_score(&self, dimension: QualityDimension) -> Option<f64> {
        let name = dimension.to_string();
        self.dimension_scores
            .iter()
            .find_map(|(k, v)| (*k == name).then_some(*v))
            .flatten()
    }
}

impl FlatSummary {
    /// Decode a flat summary from JSON text.
    pub fn from_json(text: &str) -> Result<Self, FlatSummaryError> {
        let raw = RawValue::from_json(text)?;
        Self::from_raw(&raw)
    }

    /// Decode a flat summary from an already-built [`RawValue`] (e.g. from a
    /// Python dict).
    pub fn from_raw(raw: &RawValue) -> Result<Self, FlatSummaryError> {
        let Some(entries) = raw.as_object() else {
            return Err(FlatSummaryError::NotAMapping);
        };
        let reader = ObjectReader {
            entries,
            prefix: String::new(),
        };

        // 1. Check schema_version BEFORE any structural decoding so an
        // incompatible future document fails with the upgrade message.
        let schema_version = decode_schema_version(&reader)?;

        // 2. Require top-level flat signature: source, columns, execution.
        if reader.get("source").is_none()
            || reader.get("columns").is_none()
            || reader.get("execution").is_none()
        {
            return Err(FlatSummaryError::MissingRequiredStructure);
        }

        let source: String = reader.req("source", "a string")?;
        let source_type: Option<String> = reader.opt_nullable("source_type", "a string")?;
        let source_format: Option<FileFormat> = reader.opt_nullable("source_format", "a string")?;
        let columns_declared: Option<bool> =
            reader.opt_nullable("columns_declared", "a boolean")?;

        let execution_raw = reader.get("execution").expect("checked above");
        let execution = decode_execution(execution_raw)?;

        let columns_raw = reader.get("columns").expect("checked above");
        let columns = decode_columns(columns_raw)?;

        let quality = match reader.get("quality") {
            None => None,
            Some(RawValue::Null) => None,
            Some(raw_q) => Some(decode_quality(raw_q)?),
        };
        let quality_status =
            decode_quality_status(reader.get("quality_status"), quality.is_some())?;

        let semantic_hint_bindings: Vec<SemanticHintBinding> =
            reader.opt_default("semantic_hint_bindings", "a list of mappings", Vec::new())?;
        let metric_semantics: Option<MetricSemantics> =
            reader.opt_present_nested("metric_semantics", "a mapping")?;
        let struct_parent_null_columns: BTreeSet<String> = reader.opt_default(
            "struct_parent_null_columns",
            "a list of strings",
            BTreeSet::new(),
        )?;
        let analysis_settings: Option<AnalysisSettings> =
            reader.opt_present_nested("analysis_settings", "a mapping")?;
        let composite_keys: Option<Vec<CompositeKeySummary>> =
            reader.opt_present_nested("composite_keys", "a list of mappings")?;
        let groups = match reader.get("groups") {
            None => None,
            Some(RawValue::Null) => {
                return Err(FlatSummaryError::Field {
                    path: "groups".to_string(),
                    expected: "a mapping".to_string(),
                    got: "None".to_string(),
                });
            }
            Some(raw_groups) => Some(decode_groups(raw_groups)?),
        };
        let generator: Option<ReportGenerator> =
            reader.opt_present_nested("generator", "a mapping")?;
        let source_identity: Option<SourceIdentity> =
            reader.opt_present_nested("source_identity", "a mapping")?;
        let csv_metadata: Option<CsvSourceMetadata> =
            reader.opt_nullable_nested("csv_metadata", "a mapping or null")?;

        Ok(Self {
            schema_version,
            source,
            source_type,
            source_format,
            columns_declared,
            execution,
            columns,
            quality,
            quality_status,
            semantic_hint_bindings,
            metric_semantics,
            struct_parent_null_columns,
            analysis_settings,
            composite_keys,
            groups,
            generator,
            source_identity,
            row_fingerprint: reader.fingerprint("row_fingerprint")?,
            csv_metadata,
        })
    }

    /// `0` for a pre-0.10 summary that omitted `schema_version`.
    pub fn schema_version_or_zero(&self) -> u32 {
        self.schema_version.unwrap_or(0)
    }

    /// Whether `ragged_row_count` was recorded by a versioned writer.
    pub fn ragged_row_count_recorded(&self) -> bool {
        self.schema_version_or_zero() != 0 && self.execution.ragged_row_count.is_some()
    }

    /// Whether the summarized source was read as `format`, `None` when unknown
    /// (e.g. a file summary written before 0.14 recorded `source_format`).
    pub(crate) fn source_reads_as(&self, format: FileFormat) -> Option<bool> {
        if let Some(source_format) = &self.source_format {
            return Some(*source_format == format);
        }
        match self.source_type.as_deref() {
            Some("dataframe" | "query") => Some(false),
            _ => None,
        }
    }

    /// Whether the summary names CSV as its format but carries no `csv_metadata`.
    /// An older summary that records no `source_format` stays `false`, matching
    /// what it read before.
    pub(crate) fn csv_source_unrecorded(&self) -> bool {
        matches!(self.source_format, Some(FileFormat::Csv)) && self.csv_metadata.is_none()
    }
}

fn decode_schema_version(reader: &ObjectReader<'_>) -> Result<Option<u32>, FlatSummaryError> {
    let Some(raw) = reader.get("schema_version") else {
        return Ok(None);
    };
    let Some(version) = raw.as_u64() else {
        return Err(FlatSummaryError::Field {
            path: "schema_version".to_string(),
            expected: "an integer".to_string(),
            got: raw.to_string(),
        });
    };
    if version > u64::from(REPORT_SCHEMA_VERSION) {
        return Err(FlatSummaryError::UnsupportedSchemaVersion {
            version,
            max: REPORT_SCHEMA_VERSION,
        });
    }
    Ok(Some(version as u32))
}

fn decode_execution(raw: &RawValue) -> Result<FlatExecution, FlatSummaryError> {
    let reader = ObjectReader::from_raw(raw, "execution", "a mapping")?;
    // `to_dict()` of a loaded summary writes the fields it did not record as
    // null, so for these null means not recorded, as absence does.
    // `sampling_applied` and `ragged_row_count` are omitted instead.
    Ok(FlatExecution {
        engine: reader.opt_nullable("engine", "a string or null")?,
        recovery_events: reader
            .opt_nullable_nested("recovery_events", "a list of mappings or null")?,
        rows_processed: reader.opt_nullable("rows_processed", "a non-negative integer or null")?,
        columns_detected: reader
            .opt_nullable("columns_detected", "a non-negative integer or null")?,
        scan_time_ms: reader.opt_nullable("scan_time_ms", "a non-negative integer or null")?,
        source_exhausted: reader.opt_nullable("source_exhausted", "a boolean or null")?,
        truncation_reason: reader.opt_nullable("truncation_reason", "a string or null")?,
        bytes_consumed: reader.opt_nullable("bytes_consumed", "a non-negative integer or null")?,
        throughput_rows_sec: reader
            .opt_nullable("throughput_rows_sec", "a finite number or null")?,
        memory_peak_mb: reader.opt_nullable("memory_peak_mb", "a finite number or null")?,
        error_count: reader.opt_nullable("error_count", "a non-negative integer or null")?,
        ragged_row_count: reader.opt_present("ragged_row_count", "a non-negative integer")?,
        unterminated_quote: reader.opt_nullable("unterminated_quote", "a boolean or null")?,
        nested_records: reader.opt_nullable_nested("nested_records", "a mapping or null")?,
        sampling_applied: reader.opt_present("sampling_applied", "a boolean")?,
        sampling_ratio: reader.opt_nullable("sampling_ratio", "a finite number or null")?,
        sampled_row_ranges: reader.opt_nullable(
            "sampled_row_ranges",
            "a list of [start, end] ranges or null",
        )?,
    })
}

fn decode_groups(raw: &RawValue) -> Result<FlatGroups, FlatSummaryError> {
    let reader = ObjectReader::from_raw(raw, "groups", "a mapping")?;
    let state: String = reader.req("state", "a string")?;
    let columns: Vec<String> = reader.req("columns", "a list of strings")?;
    let limit: usize = reader.req("limit", "a non-negative integer")?;
    match state.as_str() {
        "complete" => {
            let items_raw = reader.get("items").ok_or_else(|| FlatSummaryError::Field {
                path: "groups.items".to_string(),
                expected: "a list of mappings".to_string(),
                got: "missing".to_string(),
            })?;
            let RawValue::Array(raw_items) = items_raw else {
                return Err(FlatSummaryError::Field {
                    path: "groups.items".to_string(),
                    expected: "a list of mappings".to_string(),
                    got: items_raw.to_string(),
                });
            };
            let mut items = Vec::with_capacity(raw_items.len());
            for (index, item) in raw_items.iter().enumerate() {
                let path = format!("groups.items[{index}]");
                let item_reader = ObjectReader::from_raw(item, &path, "a mapping")?;
                let key: Vec<Option<String>> =
                    item_reader.req("key", "a list of strings or nulls")?;
                let rows: usize = item_reader.req("rows", "a non-negative integer")?;
                let cols_raw =
                    item_reader
                        .get("column_profiles")
                        .ok_or_else(|| FlatSummaryError::Field {
                            path: format!("{path}.column_profiles"),
                            expected: "a list of mappings".to_string(),
                            got: "missing".to_string(),
                        })?;
                let RawValue::Array(raw_cols) = cols_raw else {
                    return Err(FlatSummaryError::Field {
                        path: format!("{path}.column_profiles"),
                        expected: "a list of mappings".to_string(),
                        got: cols_raw.to_string(),
                    });
                };
                let mut column_profiles = Vec::with_capacity(raw_cols.len());
                for (col_idx, col_raw) in raw_cols.iter().enumerate() {
                    let col_path = format!("{path}.column_profiles[{col_idx}]");
                    if col_raw.as_object().is_none() {
                        return Err(FlatSummaryError::Field {
                            path: format!("{path}.column_profiles"),
                            expected: "a list of mappings".to_string(),
                            got: cols_raw.to_string(),
                        });
                    }
                    column_profiles.push(decode_column(col_raw, &col_path)?);
                }
                items.push(FlatGroupItem {
                    key,
                    rows,
                    column_profiles,
                });
            }
            let slash_date_order: Option<SlashDateOrder> =
                reader.opt_nullable("slash_date_order", "a slash date order or null")?;
            Ok(FlatGroups::Complete {
                columns,
                limit,
                items,
                slash_date_order,
            })
        }
        "exceeded" => {
            let slash_date_order: Option<SlashDateOrder> =
                reader.opt_nullable("slash_date_order", "a slash date order or null")?;
            Ok(FlatGroups::Exceeded {
                columns,
                limit,
                slash_date_order,
            })
        }
        "withheld" => {
            let reason: String = reader.req("reason", "a string")?;
            Ok(FlatGroups::Withheld {
                columns,
                limit,
                reason,
            })
        }
        _ => Err(FlatSummaryError::Field {
            path: "groups.state".to_string(),
            expected: "'complete', 'exceeded', or 'withheld'".to_string(),
            got: format!("'{state}'"),
        }),
    }
}

fn decode_columns(raw: &RawValue) -> Result<Vec<FlatColumn>, FlatSummaryError> {
    let RawValue::Array(items) = raw else {
        return Err(FlatSummaryError::Field {
            path: "columns".to_string(),
            expected: "a list of mappings".to_string(),
            got: raw.to_string(),
        });
    };
    let mut columns = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let path = format!("columns[{index}]");
        if item.as_object().is_none() {
            return Err(FlatSummaryError::Field {
                path: "columns".to_string(),
                expected: "a list of mappings".to_string(),
                got: raw.to_string(),
            });
        }
        columns.push(decode_column(item, &path)?);
    }
    Ok(columns)
}

fn decode_column(raw: &RawValue, path: &str) -> Result<FlatColumn, FlatSummaryError> {
    let reader = ObjectReader::from_raw(raw, path, "a mapping")?;
    let name: String = reader.req("name", "a string")?;
    let data_type: Option<String> = reader.opt_nullable("data_type", "a string")?;
    let total_count: Option<usize> =
        reader.opt_nullable("total_count", "a non-negative integer or null")?;
    let null_count: Option<usize> =
        reader.opt_nullable("null_count", "a non-negative integer or null")?;

    let fingerprint = reader.fingerprint("fingerprint")?;

    let null_percentage: Option<f64> =
        reader.opt_nullable("null_percentage", "a finite number or null")?;
    let unique_count: Option<usize> =
        reader.opt_nullable("unique_count", "a non-negative integer or null")?;
    let unique_count_is_approximate: Option<bool> =
        reader.opt_nullable("unique_count_is_approximate", "a boolean or null")?;
    let uniqueness_ratio: Option<f64> =
        reader.opt_nullable("uniqueness_ratio", "a finite number or null")?;
    let invalid_count: Option<usize> =
        reader.opt_nullable("invalid_count", "a non-negative integer or null")?;
    let type_homogeneity: Option<TypeHomogeneity> =
        reader.opt_nullable("type_homogeneity", "a four-count mapping or null")?;
    let locale_number_count: Option<usize> =
        reader.opt_nullable("locale_number_count", "a non-negative integer or null")?;
    let zero_padded_count: Option<usize> =
        reader.opt_nullable("zero_padded_count", "a non-negative integer or null")?;
    let dot_grouped_count: Option<usize> =
        reader.opt_nullable("dot_grouped_count", "a non-negative integer or null")?;
    let date_formats = reader.opt_nullable("date_formats", "a map of date formats to counts")?;
    let has_native_dates = reader
        .opt_nullable("has_native_dates", "a boolean")?
        .unwrap_or(false);
    let numeric_date_count =
        reader.opt_nullable("numeric_date_count", "a non-negative integer or null")?;
    let numeric_date_form =
        reader.opt_nullable("numeric_date_form", "a numeric date form or null")?;
    let pattern_values_checked: Option<usize> =
        reader.opt_nullable("pattern_values_checked", "a non-negative integer or null")?;
    let native_type: Option<NativeType> = reader.opt_nullable(
        "native_type",
        "a mapping with string 'system' and 'name', or null",
    )?;
    let value_bounds = reader.opt_nullable("value_bounds", "a value_bounds mapping or null")?;
    let value_counts: Option<ColumnValueCounts> = reader.opt_nullable(
        "value_counts",
        "a value_counts mapping with state 'complete', 'exceeded', or 'withheld', or null",
    )?;
    let stats = match reader.get("stats") {
        None | Some(RawValue::Null) => None,
        Some(raw_stats) => Some(decode_stats(raw_stats, &format!("{path}.stats"))?),
    };
    let patterns = match reader.get("patterns") {
        None | Some(RawValue::Null) => None,
        Some(raw_patterns) => Some(decode_patterns(raw_patterns, &format!("{path}.patterns"))?),
    };

    Ok(FlatColumn {
        name,
        data_type,
        total_count,
        null_count,
        fingerprint,
        null_percentage,
        unique_count,
        unique_count_is_approximate,
        uniqueness_ratio,
        invalid_count,
        type_homogeneity,
        locale_number_count,
        zero_padded_count,
        dot_grouped_count,
        date_formats,
        has_native_dates,
        numeric_date_count,
        numeric_date_form,
        pattern_values_checked,
        native_type,
        value_counts,
        value_bounds,
        stats,
        patterns,
    })
}

fn decode_stats(raw: &RawValue, path: &str) -> Result<FlatColumnStats, FlatSummaryError> {
    let reader = ObjectReader::from_raw(raw, path, "a mapping or null")?;

    let quartiles = match reader.get("quartiles") {
        None | Some(RawValue::Null) => None,
        Some(raw_q) => Some(decode_quartiles(raw_q, &format!("{path}.quartiles"))?),
    };
    let exact = match reader.get("exact") {
        None | Some(RawValue::Null) => None,
        Some(raw_e) => Some(decode_exact(raw_e, &format!("{path}.exact"))?),
    };

    Ok(FlatColumnStats {
        min: reader.opt_nullable("min", "a finite number or null")?,
        max: reader.opt_nullable("max", "a finite number or null")?,
        mean: reader.opt_nullable("mean", "a finite number or null")?,
        std_dev: reader.opt_nullable("std_dev", "a finite number or null")?,
        variance: reader.opt_nullable("variance", "a finite number or null")?,
        median: reader.opt_nullable("median", "a finite number or null")?,
        mode: reader.opt_nullable("mode", "a finite number or null")?,
        skewness: reader.opt_nullable("skewness", "a finite number or null")?,
        kurtosis: reader.opt_nullable("kurtosis", "a finite number or null")?,
        coefficient_of_variation: reader
            .opt_nullable("coefficient_of_variation", "a finite number or null")?,
        quartiles,
        is_approximate: reader.opt_nullable("is_approximate", "a boolean or null")?,
        outlier_count: reader.opt_nullable("outlier_count", "a non-negative integer or null")?,
        exact,
        min_length: reader.opt_nullable("min_length", "a non-negative integer or null")?,
        max_length: reader.opt_nullable("max_length", "a non-negative integer or null")?,
        avg_length: reader.opt_nullable("avg_length", "a finite number or null")?,
        true_count: reader.opt_nullable("true_count", "a non-negative integer or null")?,
        false_count: reader.opt_nullable("false_count", "a non-negative integer or null")?,
        true_ratio: reader.opt_nullable("true_ratio", "a finite number or null")?,
        min_datetime: reader.opt_present("min_datetime", "a string")?,
        max_datetime: reader.opt_present("max_datetime", "a string")?,
        duration_days: reader.opt_present("duration_days", "a finite number")?,
        year_distribution: reader
            .opt_present("year_distribution", "a mapping of year strings to counts")?,
        month_distribution: reader
            .opt_present("month_distribution", "a mapping of month strings to counts")?,
        day_of_week_distribution: reader.opt_present(
            "day_of_week_distribution",
            "a mapping of weekday names to counts",
        )?,
        hour_distribution: reader
            .opt_present("hour_distribution", "a mapping of hour strings to counts")?,
        slash_date_order: reader.opt_present(
            "slash_date_order",
            "one of day_first, month_first, assumed_day_first, mixed",
        )?,
        largest_gap: reader.opt_present(
            "largest_gap",
            "a mapping with integer 'days' and string 'from' and 'to'",
        )?,
    })
}

fn decode_quartiles(raw: &RawValue, path: &str) -> Result<FlatQuartiles, FlatSummaryError> {
    let reader = ObjectReader::from_raw(raw, path, "a mapping or null")?;
    let iqr = match reader.get("iqr") {
        None => None,
        Some(RawValue::Null) => Some(None),
        Some(_) => Some(reader.opt_nullable("iqr", "a finite number or null")?),
    };
    Ok(FlatQuartiles {
        q1: reader.opt_nullable("q1", "a finite number or null")?,
        q2: reader.opt_nullable("q2", "a finite number or null")?,
        q3: reader.opt_nullable("q3", "a finite number or null")?,
        iqr,
    })
}

/// Whether `text` spells a finite decimal, as `stats.exact` records one.
fn is_decimal(text: &str) -> bool {
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.')
        && unsigned.parse::<f64>().is_ok()
}

fn decode_exact(
    raw: &RawValue,
    path: &str,
) -> Result<Vec<(String, Option<String>)>, FlatSummaryError> {
    let Some(entries) = raw.as_object() else {
        return Err(FlatSummaryError::Field {
            path: path.to_string(),
            expected: "a mapping of decimal strings or null".to_string(),
            got: raw.to_string(),
        });
    };
    let mut out = Vec::with_capacity(entries.len());
    for (k, v) in entries {
        let Some(key) = k.as_str() else {
            return Err(FlatSummaryError::Field {
                path: path.to_string(),
                expected: "a mapping with string keys".to_string(),
                got: raw.to_string(),
            });
        };
        let value = match v {
            RawValue::Null => None,
            RawValue::Str(s) if is_decimal(s) => Some(s.clone()),
            other => {
                return Err(FlatSummaryError::Field {
                    path: format!("{path}.{key}"),
                    expected: "a decimal string or null".to_string(),
                    got: other.to_string(),
                });
            }
        };
        out.push((key.to_string(), value));
    }
    Ok(out)
}

fn decode_patterns(raw: &RawValue, path: &str) -> Result<Vec<FlatPattern>, FlatSummaryError> {
    let RawValue::Array(items) = raw else {
        return Err(FlatSummaryError::Field {
            path: path.to_string(),
            expected: "a list of mappings or null".to_string(),
            got: raw.to_string(),
        });
    };
    let mut patterns = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        if item.as_object().is_none() {
            return Err(FlatSummaryError::Field {
                path: path.to_string(),
                expected: "a list of mappings or null".to_string(),
                got: raw.to_string(),
            });
        }
        let item_path = format!("{path}[{index}]");
        let reader = ObjectReader::from_raw(item, &item_path, "a mapping")?;
        patterns.push(FlatPattern {
            name: reader.req("name", "a string")?,
            regex: reader.req("regex", "a string")?,
            match_count: reader.req("match_count", "a non-negative integer")?,
            match_percentage: reader.req("match_percentage", "a finite number")?,
            category: reader.req("category", "a string")?,
            confidence: reader.req("confidence", "a finite number")?,
        });
    }
    Ok(patterns)
}

fn decode_quality(raw: &RawValue) -> Result<FlatQuality, FlatSummaryError> {
    let reader = ObjectReader::from_raw(raw, "quality", "a mapping or null")?;
    let overall_score: Option<f64> =
        reader.opt_nullable("overall_score", "a finite number or null")?;
    let low_sample_warning: bool = reader.opt_default("low_sample_warning", "a boolean", false)?;
    let assessed_dimensions: Vec<QualityDimension> = reader.opt_default(
        "assessed_dimensions",
        "a list of known dimension names",
        Vec::new(),
    )?;

    let dimension_scores = match reader.get("dimension_scores") {
        None => QualityDimension::all()
            .into_iter()
            .map(|d| (d.to_string(), None))
            .collect(),
        Some(raw_scores) => {
            let Some(entries) = raw_scores.as_object() else {
                return Err(FlatSummaryError::Field {
                    path: "quality.dimension_scores".to_string(),
                    expected: "a mapping".to_string(),
                    got: raw_scores.to_string(),
                });
            };
            let mut out = Vec::with_capacity(entries.len());
            for (k, v) in entries {
                let Some(dim) = k.as_str() else {
                    return Err(FlatSummaryError::Field {
                        path: "quality.dimension_scores".to_string(),
                        expected: "a mapping".to_string(),
                        got: raw_scores.to_string(),
                    });
                };
                let score = if v.is_null() {
                    None
                } else {
                    match deserialize_object_only::<f64>(v) {
                        Ok(n) => Some(n),
                        Err(_) => {
                            return Err(FlatSummaryError::Field {
                                path: format!("quality.dimension_scores.{dim}"),
                                expected: "a finite number or null".to_string(),
                                got: v.to_string(),
                            });
                        }
                    }
                };
                out.push((dim.to_string(), score));
            }
            out
        }
    };

    let exact_dimensions: Option<Vec<String>> =
        reader.opt_nullable("exact_dimensions", "a list of strings or null")?;
    let sampled_dimensions: Option<Vec<String>> =
        reader.opt_nullable("sampled_dimensions", "a list of strings or null")?;
    let diagnostic_sampled_dimensions: Option<Vec<String>> =
        reader.opt_nullable("diagnostic_sampled_dimensions", "a list of strings or null")?;

    let score_bounds: Option<ScoreBounds> = match reader.get("score_bounds") {
        None | Some(RawValue::Null) => None,
        Some(raw_bounds) => {
            if raw_bounds.as_object().is_none() {
                return Err(FlatSummaryError::Field {
                    path: "quality.score_bounds".to_string(),
                    expected: "a mapping or null".to_string(),
                    got: raw_bounds.to_string(),
                });
            }
            let bounds: ScoreBounds =
                deserialize_object_only(raw_bounds).map_err(|detail| FlatSummaryError::Field {
                    path: "quality.score_bounds".to_string(),
                    expected: format!("a valid score_bounds mapping ({detail})"),
                    got: raw_bounds.to_string(),
                })?;
            if !bounds.is_valid() {
                return Err(FlatSummaryError::Field {
                    path: "quality.score_bounds".to_string(),
                    expected: "intervals in 0..=100 with lower <= upper at a confidence level \
                               between 0 and 1"
                        .to_string(),
                    got: raw_bounds.to_string(),
                });
            }
            Some(bounds)
        }
    };

    let columns_without_value_checks: Option<Vec<ColumnWithoutValueChecks>> = reader.opt_present(
        "columns_without_value_checks",
        "a list of {column, reason} mappings",
    )?;
    let score_weights: Option<QualityScoreWeights> =
        reader.opt_present_nested("score_weights", "a mapping of numbers")?;

    let completeness: Option<CompletenessMetrics> =
        reader.opt_nullable_nested("completeness", "a mapping or null")?;
    let consistency: Option<ConsistencyMetrics> =
        reader.opt_nullable_nested("consistency", "a mapping or null")?;
    let uniqueness: Option<UniquenessMetrics> =
        reader.opt_nullable_nested("uniqueness", "a mapping or null")?;
    let accuracy: Option<AccuracyMetrics> =
        reader.opt_nullable_nested("accuracy", "a mapping or null")?;
    let timeliness: Option<TimelinessMetrics> =
        reader.opt_nullable_nested("timeliness", "a mapping or null")?;
    let validity: Option<ValidityMetrics> =
        reader.opt_nullable_nested("validity", "a mapping or null")?;
    let precision: Option<PrecisionMetrics> =
        reader.opt_nullable_nested("precision", "a mapping or null")?;

    for (block, contributions) in [
        (
            "completeness",
            completeness
                .as_ref()
                .and_then(|b| b.contributions.as_deref()),
        ),
        (
            "consistency",
            consistency
                .as_ref()
                .and_then(|b| b.contributions.as_deref()),
        ),
        (
            "uniqueness",
            uniqueness.as_ref().and_then(|b| b.contributions.as_deref()),
        ),
        (
            "accuracy",
            accuracy.as_ref().and_then(|b| b.contributions.as_deref()),
        ),
        (
            "timeliness",
            timeliness.as_ref().and_then(|b| b.contributions.as_deref()),
        ),
        (
            "validity",
            validity.as_ref().and_then(|b| b.contributions.as_deref()),
        ),
        (
            "precision",
            precision.as_ref().and_then(|b| b.contributions.as_deref()),
        ),
    ] {
        let unnamed = contributions
            .unwrap_or_default()
            .iter()
            .position(|entry| entry.component.is_empty());
        if let Some(index) = unnamed {
            return Err(FlatSummaryError::Field {
                path: format!("quality.{block}.contributions[{index}].component"),
                expected: "a non-empty string".to_string(),
                got: "''".to_string(),
            });
        }
    }

    let recorded = METRIC_BLOCKS
        .into_iter()
        .filter_map(|block| {
            let fields = reader.get(block)?.as_object()?;
            let names = fields.iter().filter_map(|(key, _)| key.as_str());
            Some((block, names.map(str::to_string).collect()))
        })
        .collect();

    Ok(FlatQuality {
        overall_score,
        assessed_dimensions,
        dimension_scores,
        low_sample_warning,
        exact_dimensions,
        sampled_dimensions,
        diagnostic_sampled_dimensions,
        score_bounds,
        columns_without_value_checks,
        score_weights,
        completeness,
        consistency,
        uniqueness,
        accuracy,
        timeliness,
        validity,
        precision,
        recorded,
    })
}

fn decode_quality_status(
    raw: Option<&RawValue>,
    assessed: bool,
) -> Result<QualityAnalysisStatus, FlatSummaryError> {
    let Some(raw) = raw else {
        return Ok(if assessed {
            QualityAnalysisStatus::Computed
        } else {
            QualityAnalysisStatus::Unrecorded
        });
    };
    if raw.as_object().is_none() {
        return Err(FlatSummaryError::QualityStatus(format!(
            "quality_status must be an object, got {}",
            raw.type_name()
        )));
    }
    let state_val = raw.get("state");
    let state_str = match state_val {
        Some(RawValue::Str(s)) => s.as_str(),
        Some(other) => {
            return Err(FlatSummaryError::QualityStatus(format!(
                "unknown quality_status state {other}; expected one of \
                 computed, failed, no_data, not_requested, unrecorded, withheld_by_projection"
            )));
        }
        None => {
            return Err(FlatSummaryError::QualityStatus(
                "unknown quality_status state None; expected one of \
                 computed, failed, no_data, not_requested, unrecorded, withheld_by_projection"
                    .to_string(),
            ));
        }
    };
    let error_val = raw.get("error").filter(|v| !v.is_null());
    let status = match state_str {
        "computed" => QualityAnalysisStatus::Computed,
        "not_requested" => QualityAnalysisStatus::NotRequested,
        "no_data" => QualityAnalysisStatus::NoData,
        "withheld_by_projection" => QualityAnalysisStatus::WithheldByProjection,
        "unrecorded" => QualityAnalysisStatus::Unrecorded,
        "failed" => match error_val {
            Some(RawValue::Str(msg)) => QualityAnalysisStatus::Failed { error: msg.clone() },
            _ => {
                return Err(FlatSummaryError::QualityStatus(
                    "quality_status `failed` must carry a string `error`".to_string(),
                ));
            }
        },
        other => {
            return Err(FlatSummaryError::QualityStatus(format!(
                "unknown quality_status state {}; expected one of \
                 computed, failed, no_data, not_requested, unrecorded, withheld_by_projection",
                py_quoted(other)
            )));
        }
    };
    if !matches!(status, QualityAnalysisStatus::Failed { .. }) && error_val.is_some() {
        return Err(FlatSummaryError::QualityStatus(format!(
            "quality_status {} must not carry an `error`",
            py_quoted(state_str)
        )));
    }
    let claims_computed = matches!(status, QualityAnalysisStatus::Computed);
    if claims_computed != assessed {
        return Err(FlatSummaryError::QualityStatus(format!(
            "quality_status {} contradicts the report: quality is {}",
            py_quoted(state_str),
            if assessed { "present" } else { "absent" }
        )));
    }
    Ok(status)
}
