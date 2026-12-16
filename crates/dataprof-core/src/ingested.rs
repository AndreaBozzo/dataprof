//! Internal representation of ingested cells before text null-vocabulary
//! matching runs.
//!
//! Each ingestion boundary converts source values into [`IngestedCell`] or
//! packs compact 1-byte [`CellTag`] values alongside raw string buffers without
//! per-cell heap allocation. Downstream accumulators consume this shared shape
//! so source-declared nulls (SQL `NULL`, JSON `null`, Python `None`, Arrow
//! null), structural absence (missing JSON keys, late keys, padded short CSV
//! fields), typed floating-point `NaN`, and unsupported binary placeholders
//! stay distinct from explicitly present empty or whitespace strings.

use crate::is_null_like_token;

/// Scalar or structural kind of a present ingested cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum CellKind {
    /// Text or untyped source (CSV field, SQL TEXT, JSON string, Python str).
    #[default]
    Text = 0,
    /// Typed signed or unsigned integer.
    Integer = 1,
    /// Typed 32-bit floating-point number.
    Float32 = 2,
    /// Typed 64-bit floating-point number (or JSON float).
    Float64 = 3,
    /// Typed exact decimal (SQL NUMERIC/DECIMAL, Arrow Decimal).
    Decimal = 4,
    /// Typed boolean.
    Boolean = 5,
    /// Typed temporal value (DATE, TIME, TIMESTAMP, TIMESTAMPTZ).
    Temporal = 6,
    /// Other typed non-text scalar (e.g. UUID, binary).
    OtherScalar = 7,
    /// Container value (JSON object/array, SQL array, Python dict/list, Arrow nested).
    Container = 8,
}

/// Why an ingested cell has no value before any text null vocabulary runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MissingReason {
    /// Source-declared null: SQL `NULL`, JSON `null`, Python `None`, Arrow null.
    Null = 9,
    /// Structural absence: missing JSON/dict key, late key, padded short CSV field.
    Absent = 10,
    /// Typed floating-point `NaN`.
    Nan = 11,
    /// Unsupported binary value placeholder (built-in DB BLOB/BYTEA, #645).
    UnsupportedBinary = 12,
    /// Source null carrying a container marker for row identity and key checks.
    NullContainer = 13,
}

/// Compact 1-byte per-cell tag encoding either a present [`CellKind`] or a
/// [`MissingReason`].
///
/// Stored contiguously (`Vec<CellTag>`) alongside `Vec<String>` buffers where
/// columns or chunk rows are materialized, avoiding per-cell heap allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum CellTag {
    #[default]
    Text = 0,
    Integer = 1,
    Float32 = 2,
    Float64 = 3,
    Decimal = 4,
    Boolean = 5,
    Temporal = 6,
    OtherScalar = 7,
    Container = 8,
    Null = 9,
    Absent = 10,
    Nan = 11,
    UnsupportedBinary = 12,
    /// Source null carrying a container marker for row identity and key checks.
    NullContainer = 13,
}

impl CellTag {
    #[inline]
    pub const fn from_kind(kind: CellKind) -> Self {
        match kind {
            CellKind::Text => Self::Text,
            CellKind::Integer => Self::Integer,
            CellKind::Float32 => Self::Float32,
            CellKind::Float64 => Self::Float64,
            CellKind::Decimal => Self::Decimal,
            CellKind::Boolean => Self::Boolean,
            CellKind::Temporal => Self::Temporal,
            CellKind::OtherScalar => Self::OtherScalar,
            CellKind::Container => Self::Container,
        }
    }

    #[inline]
    pub const fn from_missing(reason: MissingReason) -> Self {
        match reason {
            MissingReason::Null => Self::Null,
            MissingReason::NullContainer => Self::NullContainer,
            MissingReason::Absent => Self::Absent,
            MissingReason::Nan => Self::Nan,
            MissingReason::UnsupportedBinary => Self::UnsupportedBinary,
        }
    }

    #[inline]
    pub const fn is_present(self) -> bool {
        (self as u8) <= (Self::Container as u8)
    }

    #[inline]
    pub const fn is_missing(self) -> bool {
        !self.is_present()
    }

    #[inline]
    pub const fn is_container(self) -> bool {
        matches!(self, Self::Container | Self::NullContainer)
    }

    #[inline]
    pub const fn kind(self) -> Option<CellKind> {
        match self {
            Self::Text => Some(CellKind::Text),
            Self::Integer => Some(CellKind::Integer),
            Self::Float32 => Some(CellKind::Float32),
            Self::Float64 => Some(CellKind::Float64),
            Self::Decimal => Some(CellKind::Decimal),
            Self::Boolean => Some(CellKind::Boolean),
            Self::Temporal => Some(CellKind::Temporal),
            Self::OtherScalar => Some(CellKind::OtherScalar),
            Self::Container => Some(CellKind::Container),
            Self::Null
            | Self::Absent
            | Self::Nan
            | Self::UnsupportedBinary
            | Self::NullContainer => None,
        }
    }

    #[inline]
    pub const fn missing_reason(self) -> Option<MissingReason> {
        match self {
            Self::Null => Some(MissingReason::Null),
            Self::NullContainer => Some(MissingReason::NullContainer),
            Self::Absent => Some(MissingReason::Absent),
            Self::Nan => Some(MissingReason::Nan),
            Self::UnsupportedBinary => Some(MissingReason::UnsupportedBinary),
            _ => None,
        }
    }

    #[inline]
    pub const fn cell<'a>(self, value: &'a str) -> IngestedCell<'a> {
        match self.missing_reason() {
            Some(reason) => IngestedCell::Missing(reason),
            None => IngestedCell::Present {
                value,
                kind: match self.kind() {
                    Some(kind) => kind,
                    None => CellKind::Text,
                },
            },
        }
    }
}

/// One ingested cell, carrying source-level presence before any text null
/// vocabulary runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestedCell<'a> {
    /// A value the source declared present (including an explicit empty string `""`).
    Present { value: &'a str, kind: CellKind },
    /// A cell the source declared null, absent, NaN, or unsupported binary.
    Missing(MissingReason),
}

impl<'a> IngestedCell<'a> {
    #[inline]
    pub const fn present_text(value: &'a str) -> Self {
        Self::Present {
            value,
            kind: CellKind::Text,
        }
    }

    #[inline]
    pub const fn present(value: &'a str, kind: CellKind) -> Self {
        Self::Present { value, kind }
    }

    #[inline]
    pub const fn container(value: &'a str) -> Self {
        Self::Present {
            value,
            kind: CellKind::Container,
        }
    }

    #[inline]
    pub const fn null() -> Self {
        Self::Missing(MissingReason::Null)
    }

    #[inline]
    pub const fn absent() -> Self {
        Self::Missing(MissingReason::Absent)
    }

    #[inline]
    pub const fn nan() -> Self {
        Self::Missing(MissingReason::Nan)
    }

    #[inline]
    pub const fn unsupported_binary() -> Self {
        Self::Missing(MissingReason::UnsupportedBinary)
    }

    #[inline]
    pub const fn is_present(self) -> bool {
        matches!(self, Self::Present { .. })
    }

    #[inline]
    pub const fn is_missing(self) -> bool {
        matches!(self, Self::Missing(_))
    }

    #[inline]
    pub const fn is_container(self) -> bool {
        matches!(
            self,
            Self::Present {
                kind: CellKind::Container,
                ..
            } | Self::Missing(MissingReason::NullContainer)
        )
    }

    #[inline]
    pub const fn as_present(self) -> Option<&'a str> {
        match self {
            Self::Present { value, .. } => Some(value),
            Self::Missing(_) => None,
        }
    }

    #[inline]
    pub const fn as_present_with_kind(self) -> Option<(&'a str, CellKind)> {
        match self {
            Self::Present { value, kind } => Some((value, kind)),
            Self::Missing(_) => None,
        }
    }

    #[inline]
    pub const fn missing_reason(self) -> Option<MissingReason> {
        match self {
            Self::Present { .. } => None,
            Self::Missing(reason) => Some(reason),
        }
    }

    #[inline]
    pub const fn tag(self) -> CellTag {
        match self {
            Self::Present { kind, .. } => CellTag::from_kind(kind),
            Self::Missing(reason) => CellTag::from_missing(reason),
        }
    }

    /// Whether this cell counts as null under the default `common_markers`
    /// vocabulary: any source-missing cell, or a present value matching
    /// [`is_null_like_token`].
    #[inline]
    pub fn is_default_null(self) -> bool {
        match self {
            Self::Missing(_) => true,
            Self::Present { value, .. } => is_null_like_token(value),
        }
    }

    /// The cell's text when it survives the default `common_markers` null
    /// check, or `None` when it is missing or a default null marker.
    #[inline]
    pub fn as_default_present(self) -> Option<&'a str> {
        match self {
            Self::Missing(_) => None,
            Self::Present { value, .. } if is_null_like_token(value) => None,
            Self::Present { value, .. } => Some(value),
        }
    }
}

/// Borrowed view over a materialized column's raw strings and optional per-cell
/// presence/kind tags.
///
/// When `tags` is `None`, every cell is treated as present [`CellKind::Text`]
/// (the adapter for raw `&[String]` callers).
///
/// Tags can go stale when a caller edits the raw strings after decoding,
/// through a public mutable view. Tags of another length than the values no
/// longer line up with them (a value was inserted or removed), so every cell
/// then reads as present text. A missing cell's raw string is `""`, or the
/// float's text for a NaN, so a missing tag over other text (a value replaced
/// in place) reads as present text too.
#[derive(Debug, Clone, Copy)]
pub struct IngestedColumn<'a> {
    values: &'a [String],
    tags: Option<&'a [CellTag]>,
}

impl<'a> IngestedColumn<'a> {
    #[inline]
    pub const fn from_strings(values: &'a [String]) -> Self {
        Self { values, tags: None }
    }

    #[inline]
    pub const fn new(values: &'a [String], tags: &'a [CellTag]) -> Self {
        Self {
            values,
            tags: Some(tags),
        }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.values.len()
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    #[inline]
    pub const fn raw_values(&self) -> &'a [String] {
        self.values
    }

    /// The tag for `row`'s `value`, or present text when there is none or it
    /// no longer matches the value (see the type's docs).
    #[inline]
    fn effective_tag(&self, row: usize, value: &str) -> CellTag {
        let aligned = self.tags.filter(|tags| tags.len() == self.values.len());
        match aligned.and_then(|tags| tags.get(row).copied()) {
            Some(CellTag::Nan) if value != "NaN" => CellTag::Text,
            Some(tag) if tag.is_missing() && tag != CellTag::Nan && !value.is_empty() => {
                CellTag::Text
            }
            Some(tag) => tag,
            None => CellTag::Text,
        }
    }

    #[inline]
    pub fn tag(&self, row: usize) -> Option<CellTag> {
        let value = self.values.get(row)?;
        Some(self.effective_tag(row, value))
    }

    #[inline]
    pub fn get(&self, row: usize) -> Option<IngestedCell<'a>> {
        let value = self.values.get(row)?;
        Some(self.effective_tag(row, value).cell(value))
    }

    #[inline]
    pub fn iter(&self) -> impl ExactSizeIterator<Item = IngestedCell<'a>> + '_ {
        (0..self.values.len()).map(move |row| {
            let value = &self.values[row];
            self.effective_tag(row, value).cell(value)
        })
    }

    #[inline]
    pub fn missing_count(&self) -> usize {
        self.iter().filter(|cell| cell.is_missing()).count()
    }

    #[inline]
    pub fn present_count(&self) -> usize {
        self.len().saturating_sub(self.missing_count())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cell_tag_is_one_byte_and_round_trips_presence() {
        assert_eq!(std::mem::size_of::<CellTag>(), 1);
        assert!(CellTag::Text.is_present());
        assert!(CellTag::Container.is_present());
        assert!(CellTag::Null.is_missing());
        assert!(CellTag::Absent.is_missing());
        assert!(CellTag::Nan.is_missing());
        assert!(CellTag::UnsupportedBinary.is_missing());

        let present_empty = CellTag::Text.cell("");
        assert!(present_empty.is_present());
        assert!(present_empty.is_default_null());

        let declared_null = CellTag::Null.cell("");
        assert!(declared_null.is_missing());
        assert!(declared_null.is_default_null());
        assert_eq!(declared_null.missing_reason(), Some(MissingReason::Null));
    }

    #[test]
    fn a_missing_tag_over_replaced_text_reads_as_present() {
        let values = vec![
            String::new(),
            "ok".to_string(),
            "NaN".to_string(),
            "1.5".to_string(),
            String::new(),
        ];
        let tags = [
            CellTag::Null,
            CellTag::Null,
            CellTag::Nan,
            CellTag::Nan,
            CellTag::Text,
        ];
        let column = IngestedColumn::new(&values, &tags);
        let read: Vec<_> = column.iter().map(IngestedCell::tag).collect();
        assert_eq!(
            read,
            [
                CellTag::Null,
                CellTag::Text,
                CellTag::Nan,
                CellTag::Text,
                CellTag::Text
            ]
        );
        assert_eq!(column.get(1).and_then(IngestedCell::as_present), Some("ok"));
        assert_eq!(column.tag(3), Some(CellTag::Text));
        assert_eq!(column.missing_count(), 2);

        // Removing "a" from ["a", NULL, ""] leaves the explicit "" under the
        // NULL tag; the tags are one longer, so none of them line up.
        let shifted = vec![String::new(), String::new()];
        let tags = [CellTag::Text, CellTag::Null, CellTag::Text];
        let column = IngestedColumn::new(&shifted, &tags);
        assert_eq!(column.tag(1), Some(CellTag::Text));
        assert_eq!(column.missing_count(), 0);
    }
}
