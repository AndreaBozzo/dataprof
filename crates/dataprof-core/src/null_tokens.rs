//! Default null markers and per-source overrides via [`NullValues`].
//!
//! By default a cell is null when it is empty or whitespace, `null` or `nan` in any case,
//! or one of [`NULL_MARKERS`] exactly: `NA`, `N/A`, `n/a`, `#N/A`, `\N` and
//! `None`. Typed nulls (an Arrow null, a SQL `NULL`, Python `None`, a float
//! NaN) are null before any text is involved.
//!
//! Through 0.12 only empty, `null` and `nan` were nulls, so the markers the
//! tools that write files use for a missing value were counted as values, and
//! completeness read 100% on columns that were mostly missing (#813): `NA` is
//! R's, `#N/A` Excel's, `\N` MySQL `SELECT INTO OUTFILE` and PostgreSQL
//! `COPY` text format's, `None` Python's `str(None)`, `N/A` and `n/a` those of
//! hand-maintained sheets.
//!
//! The markers match exactly, unlike `null` and `nan`. Each is a missing-value
//! marker only in the spelling its writer uses: `Na` is sodium and `none` an
//! answer, and a case-insensitive `na` would take both. The set leaves out
//! tokens that are data in one file and a marker in the next, such as `-`,
//! `?` and `n.d.`.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::LazyLock;

use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde::ser::{SerializeMap, Serializer};

/// Missing-value markers counted as null in exactly this spelling.
pub const NULL_MARKERS: &[&str] = &["NA", "N/A", "n/a", "#N/A", "\\N", "None"];

/// How typed nulls and floating-point NaN are handled by a null vocabulary.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TypedNullRule {
    /// Source-declared nulls, structural missing slots and floating-point NaN
    /// are always missing.
    SourceNullMissingOrNan,
}

/// How surrounding whitespace is trimmed before matching text null tokens.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TrimRule {
    /// Trim with Rust's `str::trim` for matching only.
    RustWhitespace,
}

/// How numeric null sentinels are parsed and matched.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum NumericNullRule {
    /// Locale-independent decimal grammar matched by exact normalized decimal
    /// value across text and typed numbers.
    DecimalValueV1,
}

/// Effective null-matching rules for one scope (the default `"*"` scope or a
/// per-column override).
///
/// Fields are validated on decode and stored in canonical UTF-8 byte order.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct NullTokenRule {
    typed: TypedNullRule,
    trim: TrimRule,
    exact: Vec<String>,
    ascii_insensitive: Vec<String>,
    numeric_rule: NumericNullRule,
    numbers: Vec<String>,
}

impl NullTokenRule {
    /// The frozen definition behind [`NullTokenSet::CommonMarkers`].
    pub fn common_markers() -> Self {
        let mut exact: Vec<String> = std::iter::once("")
            .chain(NULL_MARKERS.iter().copied())
            .map(str::to_owned)
            .collect();
        exact.sort();
        Self {
            typed: TypedNullRule::SourceNullMissingOrNan,
            trim: TrimRule::RustWhitespace,
            exact,
            ascii_insensitive: vec!["nan".to_string(), "null".to_string()],
            numeric_rule: NumericNullRule::DecimalValueV1,
            numbers: Vec::new(),
        }
    }

    /// How typed nulls and floating-point NaN are handled.
    pub fn typed(&self) -> TypedNullRule {
        self.typed
    }

    /// How surrounding whitespace is trimmed before matching.
    pub fn trim(&self) -> TrimRule {
        self.trim
    }

    /// Exact-match text tokens, in canonical UTF-8 byte order.
    pub fn exact(&self) -> &[String] {
        &self.exact
    }

    /// ASCII case-insensitive lowercase tokens, in canonical UTF-8 byte order.
    pub fn ascii_insensitive(&self) -> &[String] {
        &self.ascii_insensitive
    }

    /// The numeric sentinel matching rule.
    pub fn numeric_rule(&self) -> NumericNullRule {
        self.numeric_rule
    }

    /// Canonical decimal numeric sentinels, in canonical UTF-8 byte order.
    pub fn numbers(&self) -> &[String] {
        &self.numbers
    }

    fn validate_and_build(
        typed: TypedNullRule,
        trim: TrimRule,
        mut exact: Vec<String>,
        mut ascii_insensitive: Vec<String>,
        numeric_rule: NumericNullRule,
        mut numbers: Vec<String>,
    ) -> Result<Self, String> {
        let mut ai_seen = HashSet::with_capacity(ascii_insensitive.len());
        for token in &ascii_insensitive {
            if token.trim() != token {
                return Err(format!(
                    "unnormalized token {token:?} in `ascii_insensitive`: surrounding whitespace \
                     must be stripped"
                ));
            }
            if token.bytes().any(|b| b.is_ascii_uppercase()) {
                return Err(format!(
                    "token {token:?} in `ascii_insensitive` must be ASCII lowercase"
                ));
            }
            if !token.bytes().any(|b| b.is_ascii_lowercase()) {
                return Err(format!(
                    "token {token:?} in `ascii_insensitive` has no ASCII letters to fold; put it \
                     in `exact`"
                ));
            }
            if is_decimal_literal(token) {
                return Err(format!(
                    "numeric token {token:?} is not allowed in `ascii_insensitive`; record its \
                     canonical form in `numbers`"
                ));
            }
            if !ai_seen.insert(token.as_str()) {
                return Err(format!("duplicate token {token:?} in `ascii_insensitive`"));
            }
        }

        let mut exact_seen = HashSet::with_capacity(exact.len());
        for token in &exact {
            if token.trim() != token {
                return Err(format!(
                    "unnormalized token {token:?} in `exact`: surrounding whitespace must be \
                     stripped"
                ));
            }
            if is_decimal_literal(token) {
                return Err(format!(
                    "numeric token {token:?} is not allowed in `exact`; record its canonical form \
                     in `numbers`"
                ));
            }
            if !exact_seen.insert(token.as_str()) {
                return Err(format!("duplicate token {token:?} in `exact`"));
            }
            let folded = token.to_ascii_lowercase();
            if ai_seen.contains(folded.as_str()) {
                return Err(format!(
                    "token {token:?} in `exact` is subsumed by `ascii_insensitive` entry \
                     {folded:?}"
                ));
            }
        }

        let mut numbers_seen = HashSet::with_capacity(numbers.len());
        for token in &numbers {
            let Some(canonical) = canonical_decimal(token) else {
                return Err(format!(
                    "invalid numeric token {token:?} in `numbers`: expected a canonical decimal \
                     value"
                ));
            };
            if canonical != *token {
                return Err(format!(
                    "unnormalized numeric token {token:?} in `numbers`: canonical form is \
                     {canonical:?}"
                ));
            }
            if !numbers_seen.insert(token.as_str()) {
                return Err(format!("duplicate token {token:?} in `numbers`"));
            }
        }

        exact.sort();
        ascii_insensitive.sort();
        numbers.sort();

        Ok(Self {
            typed,
            trim,
            exact,
            ascii_insensitive,
            numeric_rule,
            numbers,
        })
    }
}

impl schemars::JsonSchema for NullTokenRule {
    fn schema_name() -> Cow<'static, str> {
        "NullTokenRule".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let typed = generator.subschema_for::<TypedNullRule>();
        let trim = generator.subschema_for::<TrimRule>();
        let numeric_rule = generator.subschema_for::<NumericNullRule>();
        schemars::json_schema!({
            "description": "Effective null-matching rules for one scope (default or per-column override).",
            "type": "object",
            "required": [
                "typed",
                "trim",
                "exact",
                "ascii_insensitive",
                "numeric_rule",
                "numbers"
            ],
            "properties": {
                "typed": typed,
                "trim": trim,
                "exact": {
                    "type": "array",
                    "items": { "type": "string" },
                    "uniqueItems": true
                },
                "ascii_insensitive": {
                    "type": "array",
                    "items": { "type": "string" },
                    "uniqueItems": true
                },
                "numeric_rule": numeric_rule,
                "numbers": {
                    "type": "array",
                    "items": { "type": "string" },
                    "uniqueItems": true
                }
            }
        })
    }
}

/// Version-1 explicit null vocabulary definition recorded in
/// `metric_semantics.null_tokens`.
///
/// The top-level members describe the default rule for every column; `columns`,
/// when non-empty, maps individual column names to their differing effective
/// rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NullTokenDefinition {
    version: u32,
    default: NullTokenRule,
    columns: BTreeMap<String, NullTokenRule>,
}

impl NullTokenDefinition {
    /// Format version of this recorded definition (currently `1`).
    pub fn version(&self) -> u32 {
        self.version
    }

    /// Default matching rule applied to columns without an entry in
    /// [`Self::columns`].
    pub fn default_rule(&self) -> &NullTokenRule {
        &self.default
    }

    /// Per-column overrides whose effective rule differs from
    /// [`Self::default_rule`], in UTF-8 byte key order.
    pub fn columns(&self) -> &BTreeMap<String, NullTokenRule> {
        &self.columns
    }

    /// Effective matching rule for `column`.
    pub fn rule_for_column(&self, column: &str) -> &NullTokenRule {
        self.columns.get(column).unwrap_or(&self.default)
    }
}

impl serde::Serialize for NullTokenDefinition {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let len = if self.columns.is_empty() { 7 } else { 8 };
        let mut map = serializer.serialize_map(Some(len))?;
        map.serialize_entry("version", &self.version)?;
        map.serialize_entry("typed", &self.default.typed)?;
        map.serialize_entry("trim", &self.default.trim)?;
        map.serialize_entry("exact", &self.default.exact)?;
        map.serialize_entry("ascii_insensitive", &self.default.ascii_insensitive)?;
        map.serialize_entry("numeric_rule", &self.default.numeric_rule)?;
        map.serialize_entry("numbers", &self.default.numbers)?;
        if !self.columns.is_empty() {
            map.serialize_entry("columns", &self.columns)?;
        }
        map.end()
    }
}

impl schemars::JsonSchema for NullTokenDefinition {
    fn schema_name() -> Cow<'static, str> {
        "NullTokenDefinition".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let typed = generator.subschema_for::<TypedNullRule>();
        let trim = generator.subschema_for::<TrimRule>();
        let numeric_rule = generator.subschema_for::<NumericNullRule>();
        let column_rule = generator.subschema_for::<NullTokenRule>();
        schemars::json_schema!({
            "description": "Version-1 null vocabulary definition with optional per-column overrides.",
            "type": "object",
            "required": [
                "version",
                "typed",
                "trim",
                "exact",
                "ascii_insensitive",
                "numeric_rule",
                "numbers"
            ],
            "properties": {
                "version": {
                    "const": 1,
                    "type": "integer"
                },
                "typed": typed,
                "trim": trim,
                "exact": {
                    "type": "array",
                    "items": { "type": "string" },
                    "uniqueItems": true
                },
                "ascii_insensitive": {
                    "type": "array",
                    "items": { "type": "string" },
                    "uniqueItems": true
                },
                "numeric_rule": numeric_rule,
                "numbers": {
                    "type": "array",
                    "items": { "type": "string" },
                    "uniqueItems": true
                },
                "columns": {
                    "type": "object",
                    "minProperties": 1,
                    "additionalProperties": column_rule
                }
            }
        })
    }
}

/// Three-way comparison of two recorded null vocabularies.
// Deliberately exhaustive: a three-valued comparison (equal, unequal, unknown) has no fourth outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullTokensComparison {
    /// Both sides recorded the vocabulary and their effective rules agree.
    Equal,
    /// Both sides recorded the vocabulary and their effective rules differ.
    Unequal,
    /// At least one side did not record a vocabulary.
    Unknown,
}

static COMMON_MARKERS_RULE: LazyLock<NullTokenRule> = LazyLock::new(NullTokenRule::common_markers);
static EMPTY_OVERRIDES: LazyLock<BTreeMap<String, NullTokenRule>> = LazyLock::new(BTreeMap::new);

/// The null vocabulary a report was measured with, as recorded in its metric
/// semantics.
///
/// Either the literal `"common_markers"` for the frozen default definition, or
/// a validated version-1 object carrying the default rule and optional
/// per-column overrides. Releases that knew only empty, `null` and `nan`
/// recorded none, and a report from one reads back with the vocabulary unknown
/// rather than as one it never declared.
#[derive(Debug, Clone, Eq)]
#[non_exhaustive]
pub enum NullTokenSet {
    /// Empty, `null` and `nan` in any case, and [`NULL_MARKERS`] exactly, as
    /// matched by [`is_null_like_token`].
    CommonMarkers,
    /// A validated version-1 explicit vocabulary definition, optionally
    /// carrying per-column overrides.
    Custom(Box<NullTokenDefinition>),
}

impl NullTokenSet {
    /// Default effective rule for columns without a per-column override.
    pub fn default_rule(&self) -> &NullTokenRule {
        match self {
            Self::CommonMarkers => &COMMON_MARKERS_RULE,
            Self::Custom(definition) => definition.default_rule(),
        }
    }

    /// Per-column overrides differing from [`Self::default_rule`].
    pub fn column_overrides(&self) -> &BTreeMap<String, NullTokenRule> {
        match self {
            Self::CommonMarkers => &EMPTY_OVERRIDES,
            Self::Custom(definition) => definition.columns(),
        }
    }

    /// Effective rule for `column`.
    pub fn rule_for_column(&self, column: &str) -> &NullTokenRule {
        match self {
            Self::CommonMarkers => &COMMON_MARKERS_RULE,
            Self::Custom(definition) => definition.rule_for_column(column),
        }
    }

    /// Three-way comparison of two reports' effective null vocabularies for
    /// `column`.
    pub fn compare_for_column(
        a: Option<&Self>,
        b: Option<&Self>,
        column: &str,
    ) -> NullTokensComparison {
        match (a, b) {
            (Some(left), Some(right)) => {
                if left.rule_for_column(column) == right.rule_for_column(column) {
                    NullTokensComparison::Equal
                } else {
                    NullTokensComparison::Unequal
                }
            }
            _ => NullTokensComparison::Unknown,
        }
    }

    /// Three-way comparison of two reports' effective null vocabularies across
    /// every column in `columns`. When `columns` is empty, compares the full
    /// definitions directly.
    pub fn compare_for_columns<'a>(
        a: Option<&Self>,
        b: Option<&Self>,
        columns: impl IntoIterator<Item = &'a str>,
    ) -> NullTokensComparison {
        let (Some(left), Some(right)) = (a, b) else {
            return NullTokensComparison::Unknown;
        };
        let mut any = false;
        for column in columns {
            any = true;
            if left.rule_for_column(column) != right.rule_for_column(column) {
                return NullTokensComparison::Unequal;
            }
        }
        if !any && left != right {
            return NullTokensComparison::Unequal;
        }
        NullTokensComparison::Equal
    }
}

impl PartialEq for NullTokenSet {
    fn eq(&self, other: &Self) -> bool {
        self.default_rule() == other.default_rule()
            && self.column_overrides() == other.column_overrides()
    }
}

impl serde::Serialize for NullTokenSet {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::CommonMarkers => serializer.serialize_str("common_markers"),
            Self::Custom(definition) => definition.serialize(serializer),
        }
    }
}

impl<'de> serde::Deserialize<'de> for NullTokenSet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(NullTokenSetVisitor)
    }
}

impl schemars::JsonSchema for NullTokenSet {
    fn schema_name() -> Cow<'static, str> {
        "NullTokenSet".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let definition = generator.subschema_for::<NullTokenDefinition>();
        schemars::json_schema!({
            "description": "The null vocabulary a report was measured with, as recorded in its metric\nsemantics.\n\nEither the literal `\"common_markers\"` for the frozen default definition, or\na validated version-1 object carrying the default rule and optional\nper-column overrides.",
            "oneOf": [
                {
                    "const": "common_markers",
                    "description": "Empty, `null` and `nan` in any case, and [`NULL_MARKERS`] exactly, as\nmatched by [`is_null_like_token`].",
                    "type": "string"
                },
                definition
            ]
        })
    }
}

struct NullTokenSetVisitor;

impl<'de> Visitor<'de> for NullTokenSetVisitor {
    type Value = NullTokenSet;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("`\"common_markers\"` or a version-1 null vocabulary object")
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
        if value == "common_markers" {
            Ok(NullTokenSet::CommonMarkers)
        } else {
            Err(E::custom(format!(
                "unknown null_tokens value {value:?}, expected `\"common_markers\"` or a version-1 \
                 object"
            )))
        }
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut version: Option<u64> = None;
        let mut typed: Option<TypedNullRule> = None;
        let mut trim: Option<TrimRule> = None;
        let mut exact: Option<Vec<String>> = None;
        let mut ascii_insensitive: Option<Vec<String>> = None;
        let mut numeric_rule: Option<NumericNullRule> = None;
        let mut numbers: Option<Vec<String>> = None;
        let mut columns: Option<RawColumns> = None;

        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "version" => {
                    if version.is_some() {
                        return Err(de::Error::duplicate_field("version"));
                    }
                    version = Some(map.next_value()?);
                }
                "typed" => {
                    if typed.is_some() {
                        return Err(de::Error::duplicate_field("typed"));
                    }
                    typed = Some(rule_from_string(map.next_value()?)?);
                }
                "trim" => {
                    if trim.is_some() {
                        return Err(de::Error::duplicate_field("trim"));
                    }
                    trim = Some(rule_from_string(map.next_value()?)?);
                }
                "exact" => {
                    if exact.is_some() {
                        return Err(de::Error::duplicate_field("exact"));
                    }
                    exact = Some(map.next_value()?);
                }
                "ascii_insensitive" => {
                    if ascii_insensitive.is_some() {
                        return Err(de::Error::duplicate_field("ascii_insensitive"));
                    }
                    ascii_insensitive = Some(map.next_value()?);
                }
                "numeric_rule" => {
                    if numeric_rule.is_some() {
                        return Err(de::Error::duplicate_field("numeric_rule"));
                    }
                    numeric_rule = Some(rule_from_string(map.next_value()?)?);
                }
                "numbers" => {
                    if numbers.is_some() {
                        return Err(de::Error::duplicate_field("numbers"));
                    }
                    numbers = Some(map.next_value()?);
                }
                "columns" => {
                    if columns.is_some() {
                        return Err(de::Error::duplicate_field("columns"));
                    }
                    columns = Some(map.next_value()?);
                }
                other => {
                    return Err(de::Error::custom(format!(
                        "unknown field {other:?} in null_tokens definition"
                    )));
                }
            }
        }

        let version = version.ok_or_else(|| de::Error::missing_field("version"))?;
        if version != 1 {
            return Err(de::Error::custom(format!(
                "unsupported null_tokens version {version}, expected 1"
            )));
        }
        let typed = typed.ok_or_else(|| de::Error::missing_field("typed"))?;
        let trim = trim.ok_or_else(|| de::Error::missing_field("trim"))?;
        let exact = exact.ok_or_else(|| de::Error::missing_field("exact"))?;
        let ascii_insensitive =
            ascii_insensitive.ok_or_else(|| de::Error::missing_field("ascii_insensitive"))?;
        let numeric_rule = numeric_rule.ok_or_else(|| de::Error::missing_field("numeric_rule"))?;
        let numbers = numbers.ok_or_else(|| de::Error::missing_field("numbers"))?;

        let default = NullTokenRule::validate_and_build(
            typed,
            trim,
            exact,
            ascii_insensitive,
            numeric_rule,
            numbers,
        )
        .map_err(de::Error::custom)?;

        let columns = match columns {
            None => BTreeMap::new(),
            Some(RawColumns(entries)) => {
                if entries.is_empty() {
                    return Err(de::Error::custom(
                        "`columns` in null_tokens definition must be omitted when empty",
                    ));
                }
                for (name, rule) in &entries {
                    if rule == &default {
                        return Err(de::Error::custom(format!(
                            "column override {name:?} in null_tokens equals the default \
                             vocabulary and must be omitted"
                        )));
                    }
                }
                entries
            }
        };

        Ok(NullTokenSet::Custom(Box::new(NullTokenDefinition {
            version: 1,
            default,
            columns,
        })))
    }
}

/// Resolve a rule identifier (`typed`, `trim`, `numeric_rule`) from a JSON
/// string only. The derived enum decoder would also take the externally
/// tagged map form, `{"rust_whitespace": null}`, which the schema forbids and
/// a resave would silently turn into a string.
fn rule_from_string<T: de::DeserializeOwned, E: de::Error>(value: String) -> Result<T, E> {
    use serde::de::IntoDeserializer;
    T::deserialize(IntoDeserializer::<de::value::Error>::into_deserializer(
        value,
    ))
    .map_err(E::custom)
}

struct RawColumns(BTreeMap<String, NullTokenRule>);

impl<'de> serde::Deserialize<'de> for RawColumns {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ColumnsVisitor;

        impl<'de> Visitor<'de> for ColumnsVisitor {
            type Value = RawColumns;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a non-empty object mapping column names to null token rules")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut entries = BTreeMap::new();
                while let Some(name) = map.next_key::<String>()? {
                    let rule: RawNullTokenRule = map.next_value()?;
                    if entries.insert(name.clone(), rule.0).is_some() {
                        return Err(de::Error::custom(format!(
                            "duplicate column override {name:?} in null_tokens.columns"
                        )));
                    }
                }
                Ok(RawColumns(entries))
            }
        }

        deserializer.deserialize_map(ColumnsVisitor)
    }
}

struct RawNullTokenRule(NullTokenRule);

impl<'de> serde::Deserialize<'de> for RawNullTokenRule {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RuleVisitor;

        impl<'de> Visitor<'de> for RuleVisitor {
            type Value = RawNullTokenRule;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a column null token rule object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut typed: Option<TypedNullRule> = None;
                let mut trim: Option<TrimRule> = None;
                let mut exact: Option<Vec<String>> = None;
                let mut ascii_insensitive: Option<Vec<String>> = None;
                let mut numeric_rule: Option<NumericNullRule> = None;
                let mut numbers: Option<Vec<String>> = None;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "typed" => {
                            if typed.is_some() {
                                return Err(de::Error::duplicate_field("typed"));
                            }
                            typed = Some(rule_from_string(map.next_value()?)?);
                        }
                        "trim" => {
                            if trim.is_some() {
                                return Err(de::Error::duplicate_field("trim"));
                            }
                            trim = Some(rule_from_string(map.next_value()?)?);
                        }
                        "exact" => {
                            if exact.is_some() {
                                return Err(de::Error::duplicate_field("exact"));
                            }
                            exact = Some(map.next_value()?);
                        }
                        "ascii_insensitive" => {
                            if ascii_insensitive.is_some() {
                                return Err(de::Error::duplicate_field("ascii_insensitive"));
                            }
                            ascii_insensitive = Some(map.next_value()?);
                        }
                        "numeric_rule" => {
                            if numeric_rule.is_some() {
                                return Err(de::Error::duplicate_field("numeric_rule"));
                            }
                            numeric_rule = Some(rule_from_string(map.next_value()?)?);
                        }
                        "numbers" => {
                            if numbers.is_some() {
                                return Err(de::Error::duplicate_field("numbers"));
                            }
                            numbers = Some(map.next_value()?);
                        }
                        other => {
                            return Err(de::Error::custom(format!(
                                "unknown field {other:?} in null_tokens column override"
                            )));
                        }
                    }
                }

                let typed = typed.ok_or_else(|| de::Error::missing_field("typed"))?;
                let trim = trim.ok_or_else(|| de::Error::missing_field("trim"))?;
                let exact = exact.ok_or_else(|| de::Error::missing_field("exact"))?;
                let ascii_insensitive = ascii_insensitive
                    .ok_or_else(|| de::Error::missing_field("ascii_insensitive"))?;
                let numeric_rule =
                    numeric_rule.ok_or_else(|| de::Error::missing_field("numeric_rule"))?;
                let numbers = numbers.ok_or_else(|| de::Error::missing_field("numbers"))?;

                NullTokenRule::validate_and_build(
                    typed,
                    trim,
                    exact,
                    ascii_insensitive,
                    numeric_rule,
                    numbers,
                )
                .map(RawNullTokenRule)
                .map_err(de::Error::custom)
            }
        }

        deserializer.deserialize_map(RuleVisitor)
    }
}

/// Whether `s` matches the anchored locale-independent decimal grammar
/// `[+-]?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`.
fn is_decimal_literal(s: &str) -> bool {
    parse_decimal_parts(s).is_some()
}

struct DecimalParts<'a> {
    negative: bool,
    int_part: &'a str,
    frac_part: &'a str,
    exp_negative: bool,
    exp_digits: &'a str,
}

fn parse_decimal_parts(s: &str) -> Option<DecimalParts<'_>> {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let mut i = 0;
    let negative = match bytes[i] {
        b'-' => {
            i += 1;
            true
        }
        b'+' => {
            i += 1;
            false
        }
        _ => false,
    };
    if i >= bytes.len() {
        return None;
    }
    let int_start = i;
    match bytes[i] {
        b'0' => {
            i += 1;
            if i < bytes.len() && bytes[i].is_ascii_digit() {
                // Padded codes like `001` or `00` stay on the text path.
                return None;
            }
        }
        b'1'..=b'9' => {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        }
        _ => return None,
    }
    let int_part = &s[int_start..i];

    let frac_part = if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        let frac_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == frac_start {
            return None;
        }
        &s[frac_start..i]
    } else {
        ""
    };

    let (exp_negative, exp_digits) = if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
        i += 1;
        let exp_negative = if i < bytes.len() {
            match bytes[i] {
                b'-' => {
                    i += 1;
                    true
                }
                b'+' => {
                    i += 1;
                    false
                }
                _ => false,
            }
        } else {
            return None;
        };
        let exp_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_start {
            return None;
        }
        (exp_negative, &s[exp_start..i])
    } else {
        (false, "")
    };

    if i != bytes.len() {
        return None;
    }

    Some(DecimalParts {
        negative,
        int_part,
        frac_part,
        exp_negative,
        exp_digits,
    })
}

/// Normalize a decimal literal into its canonical `decimal_value_v1` key:
/// optional `-`, significant digits with no leading or trailing zeros, and an
/// optional lowercase `e<exp>` when the base-10 exponent is non-zero (`"0"` for
/// any zero, `"-2e2"` for `-200`, `"15e-1"` for `1.5`, `"-999"` for `-999`).
fn canonical_decimal(s: &str) -> Option<String> {
    let key = decimal_key(s)?;
    let sign = if key.negative { "-" } else { "" };
    let mut out = format!("{sign}{}{}", key.first, key.second);
    if key.exp != 0 {
        use std::fmt::Write;
        write!(out, "e{}", key.exp).unwrap();
    }
    Some(out)
}

// The two significant slices straddle the original decimal point. Keeping
// them borrowed avoids a scratch allocation even for very long identifiers.
struct DecimalKey<'a> {
    negative: bool,
    first: &'a str,
    second: &'a str,
    exp: i128,
}

fn decimal_key(s: &str) -> Option<DecimalKey<'_>> {
    let parts = parse_decimal_parts(s)?;
    let mut first = parts.int_part.trim_start_matches('0');
    let mut second = parts.frac_part;
    if first.is_empty() {
        second = second.trim_start_matches('0');
        if second.is_empty() {
            return Some(DecimalKey {
                negative: false,
                first: "0",
                second: "",
                exp: 0,
            });
        }
    }
    let before = first.len() + second.len();
    second = second.trim_end_matches('0');
    if second.is_empty() {
        first = first.trim_end_matches('0');
    }
    let trailing = before - first.len() - second.len();
    let mut exp = 0i128;
    for digit in parts.exp_digits.bytes() {
        exp = exp.checked_mul(10)?.checked_add(i128::from(digit - b'0'))?;
    }
    if parts.exp_negative {
        exp = -exp;
    }
    let exp = exp.checked_add(trailing as i128 - parts.frac_part.len() as i128)?;
    // The v1 reader requires a representable magnitude on round trip.
    exp.checked_abs()?;
    Some(DecimalKey {
        negative: parts.negative,
        first,
        second,
        exp,
    })
}

/// Whether a text value is null under [`NullTokenSet::CommonMarkers`].
///
/// This is the single definition behind every `null_count`, so the CSV, JSON,
/// Parquet, Arrow, database and in-memory paths cannot drift apart on what
/// they count as missing. Surrounding whitespace is ignored.
pub fn is_null_like_token(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("null")
        || trimmed.eq_ignore_ascii_case("nan")
        || NULL_MARKERS.contains(&trimmed)
}

mod values;
pub use values::{ColumnNullMatcher, NullValues, is_nan_spelling};

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::ingested::{CellKind, IngestedCell};

    fn base_object() -> Value {
        json!({
            "version": 1,
            "typed": "source_null_missing_or_nan",
            "trim": "rust_whitespace",
            "exact": ["", "#N/A", "N/A", "NA", "None", "\\N", "n/a"],
            "ascii_insensitive": ["nan", "null"],
            "numeric_rule": "decimal_value_v1",
            "numbers": []
        })
    }

    #[test]
    fn every_marker_is_null_with_surrounding_whitespace() {
        for marker in NULL_MARKERS {
            assert!(is_null_like_token(marker), "{marker:?}");
            assert!(is_null_like_token(&format!(" {marker}\t")), "{marker:?}");
        }
    }

    #[test]
    fn null_and_nan_match_in_any_case() {
        for token in ["", "  ", "null", "NULL", "Null", "nan", "NaN", "NAN"] {
            assert!(is_null_like_token(token), "{token:?}");
        }
    }

    #[test]
    fn markers_match_only_in_their_writers_spelling() {
        // Sodium, an answer, and the lower-case spellings the markers' writers
        // never produce stay values.
        for value in [
            "Na", "na", "none", "NONE", "#n/a", "\\n", "N/a", "NA1", "N/A/",
        ] {
            assert!(!is_null_like_token(value), "{value:?}");
        }
    }

    #[test]
    fn ambiguous_placeholders_stay_values() {
        for value in ["-", "?", "n.d.", "nil", "(null)", "0"] {
            assert!(!is_null_like_token(value), "{value:?}");
        }
    }

    #[test]
    fn canonical_decimal_handles_exact_keys_and_rejects_non_decimals() {
        for (input, expected) in [
            ("0", Some("0")),
            ("-0", Some("0")),
            ("+0", Some("0")),
            ("0.0", Some("0")),
            ("0e5", Some("0")),
            ("-0.00e-3", Some("0")),
            ("-200", Some("-2e2")),
            ("-200.0", Some("-2e2")),
            ("-2e2", Some("-2e2")),
            ("-2E2", Some("-2e2")),
            ("-2e+2", Some("-2e2")),
            ("-2e02", Some("-2e2")),
            ("-999", Some("-999")),
            ("-999e0", Some("-999")),
            ("+999", Some("999")),
            ("1.5", Some("15e-1")),
            ("15e-1", Some("15e-1")),
            ("0.05", Some("5e-2")),
            ("5e-2", Some("5e-2")),
            ("9007199254740993", Some("9007199254740993")),
            ("9007199254740992", Some("9007199254740992")),
            ("001", None),
            ("-001", None),
            (".5", None),
            ("5.", None),
            ("1,000", None),
            ("0x10", None),
            ("NaN", None),
            ("inf", None),
            ("", None),
            (" 1", None),
            ("1 ", None),
        ] {
            assert_eq!(
                canonical_decimal(input).as_deref(),
                expected,
                "input: {input:?}"
            );
        }
    }

    #[test]
    fn common_markers_string_and_equivalent_object_compare_equal() {
        let string_form: NullTokenSet = serde_json::from_value(json!("common_markers")).unwrap();
        let object_form: NullTokenSet = serde_json::from_value(base_object()).unwrap();
        assert_eq!(string_form, object_form);
        assert_eq!(
            NullTokenSet::compare_for_column(Some(&string_form), Some(&object_form), "any_col"),
            NullTokensComparison::Equal
        );
        assert_eq!(
            serde_json::to_value(&string_form).unwrap(),
            json!("common_markers")
        );
        assert_eq!(serde_json::to_value(&object_form).unwrap(), base_object());
    }

    #[test]
    fn arrays_and_columns_canonicalize_to_utf8_byte_order() {
        let input = json!({
            "version": 1,
            "typed": "source_null_missing_or_nan",
            "trim": "rust_whitespace",
            "exact": ["ND", "", "001"],
            "ascii_insensitive": ["null", "nan"],
            "numeric_rule": "decimal_value_v1",
            "numbers": ["0", "-2e2", "-999"],
            "columns": {
                "z_col": {
                    "typed": "source_null_missing_or_nan",
                    "trim": "rust_whitespace",
                    "exact": [],
                    "ascii_insensitive": [],
                    "numeric_rule": "decimal_value_v1",
                    "numbers": []
                },
                "a_col": {
                    "typed": "source_null_missing_or_nan",
                    "trim": "rust_whitespace",
                    "exact": ["-"],
                    "ascii_insensitive": [],
                    "numeric_rule": "decimal_value_v1",
                    "numbers": []
                }
            }
        });
        let parsed: NullTokenSet = serde_json::from_value(input).unwrap();
        assert_eq!(parsed.default_rule().exact(), &["", "001", "ND"]);
        assert_eq!(parsed.default_rule().ascii_insensitive(), &["nan", "null"]);
        assert_eq!(parsed.default_rule().numbers(), &["-2e2", "-999", "0"]);
        let column_keys: Vec<&str> = parsed
            .column_overrides()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(column_keys, ["a_col", "z_col"]);

        // Re-serializing preserves UTF-8 byte order for arrays and columns.
        let encoded = serde_json::to_string(&parsed).unwrap();
        let a_pos = encoded.find("\"a_col\"").unwrap();
        let z_pos = encoded.find("\"z_col\"").unwrap();
        assert!(a_pos < z_pos, "columns must serialize in UTF-8 byte order");
    }

    #[test]
    fn malformed_null_tokens_definitions_are_rejected() {
        let mut bad_cases: Vec<(&str, Value)> = vec![
            ("json null", Value::Null),
            ("unknown string", json!("empty_null_nan")),
            ("integer", json!(1)),
            ("array", json!(["NA"])),
            ("bool", json!(true)),
        ];

        for bad_version in [
            json!(0),
            json!(2),
            json!("1"),
            json!(1.0),
            json!(true),
            Value::Null,
        ] {
            let mut obj = base_object();
            obj["version"] = bad_version;
            bad_cases.push(("bad version", obj));
        }

        for missing in [
            "version",
            "typed",
            "trim",
            "exact",
            "ascii_insensitive",
            "numeric_rule",
            "numbers",
        ] {
            let mut obj = base_object();
            obj.as_object_mut().unwrap().remove(missing);
            bad_cases.push(("missing top-level member", obj));
        }

        for (field, value) in [
            ("typed", json!("none")),
            ("trim", json!("none")),
            ("numeric_rule", json!("float_v1")),
            ("exact", json!("NA")),
            ("exact", json!([1])),
            ("exact", json!([" NA"])),
            ("exact", json!(["NA "])),
            ("exact", json!([" "])),
            ("exact", json!(["ND", "ND"])),
            ("exact", json!(["-200"])),
            ("exact", json!(["-2e2"])),
            ("exact", json!(["0"])),
            ("exact", json!(["NULL"])),
            ("exact", json!(["null"])),
            ("ascii_insensitive", json!(["NULL"])),
            ("ascii_insensitive", json!(["NaN"])),
            ("ascii_insensitive", json!([""])),
            ("ascii_insensitive", json!(["-"])),
            ("ascii_insensitive", json!(["1e2"])),
            ("ascii_insensitive", json!([" null"])),
            ("ascii_insensitive", json!(["null", "null"])),
            ("numbers", json!([-200])),
            ("numbers", json!(["-200"])),
            ("numbers", json!(["-200.0"])),
            ("numbers", json!(["-2E2"])),
            ("numbers", json!(["-2e+2"])),
            ("numbers", json!(["-2e02"])),
            ("numbers", json!(["-0"])),
            ("numbers", json!(["+0"])),
            ("numbers", json!(["0.0"])),
            ("numbers", json!(["0e0"])),
            ("numbers", json!(["-999e0"])),
            ("numbers", json!(["+999"])),
            ("numbers", json!(["1.5"])),
            ("numbers", json!(["001"])),
            ("numbers", json!(["nan"])),
            ("numbers", json!(["inf"])),
            ("numbers", json!([""])),
            ("numbers", json!([" -2e2 "])),
            ("numbers", json!(["-2e2", "-2e2"])),
            ("columns", json!({})),
            ("columns", Value::Null),
            ("columns", json!([])),
        ] {
            let mut obj = base_object();
            obj[field] = value;
            bad_cases.push((field, obj));
        }

        // Unknown top-level field
        let mut extra = base_object();
        extra["extra"] = json!(true);
        bad_cases.push(("unknown top-level field", extra));

        // Column entry equal to default
        let mut equal_override = base_object();
        equal_override["columns"] = json!({
            "col": {
                "typed": "source_null_missing_or_nan",
                "trim": "rust_whitespace",
                "exact": ["", "#N/A", "N/A", "NA", "None", "\\N", "n/a"],
                "ascii_insensitive": ["nan", "null"],
                "numeric_rule": "decimal_value_v1",
                "numbers": []
            }
        });
        bad_cases.push(("column override equal to default", equal_override));

        // Column entry with disallowed `version` or unknown member
        let mut col_with_version = base_object();
        col_with_version["columns"] = json!({
            "col": {
                "version": 1,
                "typed": "source_null_missing_or_nan",
                "trim": "rust_whitespace",
                "exact": [],
                "ascii_insensitive": [],
                "numeric_rule": "decimal_value_v1",
                "numbers": []
            }
        });
        bad_cases.push(("column override with version", col_with_version));

        for (label, value) in bad_cases {
            assert!(
                serde_json::from_value::<NullTokenSet>(value.clone()).is_err(),
                "expected {label} to be rejected: {value}"
            );
        }
    }

    #[test]
    fn null_values_add_replace_and_per_column_canonicalize_and_round_trip() {
        // Default and redundant additions collapse to CommonMarkers.
        assert_eq!(
            NullValues::default().to_null_token_set(),
            NullTokenSet::CommonMarkers
        );
        assert_eq!(
            NullValues::add(std::iter::empty::<&str>()).to_null_token_set(),
            NullTokenSet::CommonMarkers
        );
        assert_eq!(
            NullValues::add([" NA ", "NULL", "NaN", "   ", "n/a"]).to_null_token_set(),
            NullTokenSet::CommonMarkers
        );

        // Adding custom markers + numeric sentinel produces a valid version-1 object.
        let added = NullValues::add(["ND", "-", "-200", " -200.0 ", "-2e2", "ND"]);
        let token_set = added.to_null_token_set();
        assert_ne!(token_set, NullTokenSet::CommonMarkers);
        let serialized = serde_json::to_string(&token_set).unwrap();
        let parsed: NullTokenSet = serde_json::from_str(&serialized).unwrap();
        assert_eq!(parsed, token_set);
        assert_eq!(parsed.default_rule().numbers(), &["-2e2"]);
        assert!(parsed.default_rule().exact().contains(&"ND".to_string()));
        assert!(parsed.default_rule().exact().contains(&"-".to_string()));
        assert_eq!(parsed.default_rule().ascii_insensitive(), &["nan", "null"]);

        // Replacement is case-sensitive.
        let rep = NullValues::replace(["null"]);
        let col = rep.for_column("a");
        assert!(col.is_text_null("null"));
        assert!(col.is_text_null(" null "));
        assert!(!col.is_text_null("NULL"));
        assert!(!col.is_text_null("NA"));
        assert!(!col.is_text_null(""));

        // Replace with [""] or ["  "] matches all trimmed blanks.
        let rep_blank = NullValues::replace(["  "]);
        let blank_col = rep_blank.for_column("a");
        assert!(blank_col.is_text_null(""));
        assert!(blank_col.is_text_null("\t \n"));
        assert!(!blank_col.is_text_null("NA"));

        // Typed only matches only Missing cells.
        let typed = NullValues::typed_only();
        let typed_col = typed.for_column("a");

        assert!(typed_col.as_present(IngestedCell::null()).is_none());
        assert!(typed_col.as_present(IngestedCell::absent()).is_none());
        assert!(typed_col.as_present(IngestedCell::nan()).is_none());
        assert!(
            typed_col
                .as_present(IngestedCell::present_text(""))
                .is_some()
        );
        assert!(
            typed_col
                .as_present(IngestedCell::present_text("NA"))
                .is_some()
        );

        // Per-column form: "*" + named column; equal column override is pruned in NullTokenSet
        // but still validated against available columns.
        let per_col = NullValues::from_columns([
            ("*", NullValues::add(["ND"])),
            ("sensor", NullValues::add(["ND", "-200"])),
            ("same_as_star", NullValues::add(["ND"])),
        ]);
        let set = per_col.to_null_token_set();
        assert_eq!(set.column_overrides().len(), 1);
        assert!(set.column_overrides().contains_key("sensor"));
        let encoded = serde_json::to_string(&set).unwrap();
        let decoded: NullTokenSet = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, set);

        // Unknown column name is rejected.
        assert!(
            per_col
                .validate_columns(&["sensor".to_string(), "other".to_string()])
                .is_err()
        );
        assert!(
            per_col
                .validate_columns(&[
                    "sensor".to_string(),
                    "same_as_star".to_string(),
                    "other".to_string()
                ])
                .is_ok()
        );
    }

    #[test]
    fn numeric_sentinel_matcher_is_exact_across_text_and_typed_numbers() {
        let nv = NullValues::add(["-200", "-0.0", "9007199254740993", "0.1", "001"]);
        let col = nv.for_column("v");

        // Decimal equivalence for -200
        for spelling in ["-200", "-200.0", " -200.00 ", "-2e2", "-2E+02"] {
            assert!(col.is_text_null(spelling), "{spelling:?}");
        }
        assert!(col.matches_decimal128(-200, 0));
        assert!(col.matches_f64(-200.0));
        assert!(col.matches_f32(-200.0));
        assert!(col.matches_decimal128(-20000, 2));
        assert!(!col.matches_decimal128(-201, 0));

        // Signed zero collapses to 0
        for zero in ["0", "-0", "+0", "0.0", "-0.00", "0e5"] {
            assert!(col.is_text_null(zero), "{zero:?}");
        }
        assert!(col.matches_decimal128(0, 0));
        assert!(col.matches_f64(0.0));
        assert!(col.matches_f64(-0.0));
        assert!(col.matches_f32(0.0));
        assert!(col.matches_f32(-0.0));
        assert!(col.matches_decimal128(0, 4));

        // Neighbors that collapse to the same f64 remain distinct.
        assert!(col.is_text_null("9007199254740993"));
        assert!(!col.is_text_null("9007199254740992"));
        assert!(col.matches_decimal128(9007199254740993, 0));
        assert!(!col.matches_decimal128(9007199254740992, 0));
        assert!(!col.matches_f64(9007199254740992.0));

        // 0.1 matches f64(0.1) and f32(0.1) at their source widths
        assert!(col.matches_f64(0.1));
        assert!(col.matches_f32(0.1));
        assert!(col.matches_decimal128(1, 1));

        // Padded code "001" stays text-only, never matches integer 1
        assert!(col.is_text_null("001"));
        assert!(!col.is_text_null("1"));
        assert!(!col.matches_decimal128(1, 0));

        // Text tokens never erase typed non-text scalars (e.g. boolean/temporal/container)
        let bool_nv = NullValues::add(["true", "2025-01-01", "[]"]);
        let bool_col = bool_nv.for_column("v");
        assert!(
            bool_col
                .as_present(IngestedCell::present_text("true"))
                .is_none()
        );
        assert!(
            bool_col
                .as_present(IngestedCell::present("true", CellKind::Boolean))
                .is_some()
        );
        assert!(
            bool_col
                .as_present(IngestedCell::present("2025-01-01", CellKind::Temporal))
                .is_some()
        );
        assert!(bool_col.as_present(IngestedCell::container("[]")).is_some());
    }
}
