use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use super::{
    COMMON_MARKERS_RULE, NullTokenDefinition, NullTokenRule, NullTokenSet, canonical_decimal,
    decimal_key, is_decimal_literal, is_null_like_token,
};
use crate::errors::DataProfilerError;
use crate::ingested::{CellKind, IngestedCell};

/// Null vocabulary for a profiling run. Clones share the compiled sets.
///
/// Tokens match exactly after trimming. Decimal literals also match equal
/// decimal spellings and typed numbers, even in a column of identifiers.
/// Padded codes like "001" are text. Source nulls, structural absence and
/// typed NaN always count as missing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NullValues {
    default: ColumnNullMatcher,
    columns: Arc<BTreeMap<String, ColumnNullMatcher>>,
    validation_error: Option<String>,
}

impl NullValues {
    /// Extend the common markers, retaining case-insensitive null and nan.
    pub fn add(tokens: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        Self::new(true, tokens)
    }

    /// Replace all text markers. Include "" to match blanks and whitespace.
    /// Use `replace([])` for typed nulls only. For owned strings, pass
    /// `tokens.iter().map(String::as_str)`.
    pub fn replace<'a>(tokens: impl IntoIterator<Item = &'a str>) -> Self {
        Self::new(false, tokens)
    }

    /// Keep every present string, including empty strings.
    pub fn typed_only() -> Self {
        Self::replace([])
    }

    fn new(add: bool, tokens: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        let mut rule = NullTokenRule::common_markers();
        if !add {
            rule.exact.clear();
            rule.ascii_insensitive.clear();
        }
        for token in tokens {
            let text = token.as_ref().trim();
            if add && is_null_like_token(text) {
                continue;
            }
            if let Some(key) = canonical_decimal(text) {
                rule.numbers.push(key);
            } else if is_decimal_literal(text) {
                return Self {
                    validation_error: Some(format!(
                        "numeric null token {text:?} has an unsupported exponent"
                    )),
                    ..Self::default()
                };
            } else {
                rule.exact.push(text.to_owned());
            }
        }
        for list in [&mut rule.exact, &mut rule.numbers] {
            list.sort_unstable();
            list.dedup();
        }
        Self {
            default: ColumnNullMatcher::new(rule),
            ..Self::default()
        }
    }

    /// Named entries are complete rules. "*" sets the fallback for other
    /// columns, which otherwise use the common markers. A column literally
    /// named "*" takes its rule from [`Self::with_column`].
    pub fn from_columns(entries: impl IntoIterator<Item = (impl Into<String>, Self)>) -> Self {
        let mut result = Self::default();
        let mut seen = HashSet::new();
        for (name, values) in entries {
            let name = name.into();
            if !seen.insert(name.clone()) {
                result.validation_error = Some(format!("duplicate column {name:?} in null_values"));
                break;
            }
            if name == "*" {
                if result.validation_error.is_none() {
                    if values.validation_error.is_some() {
                        result.validation_error = values.validation_error;
                    } else if !values.columns.is_empty() {
                        result.validation_error =
                            Some("null_values requires a single rule for \"*\"".to_owned());
                    } else {
                        result.default = values.default;
                    }
                }
            } else {
                result = result.with_column(name, values);
            }
        }
        result
    }

    /// Override one column's vocabulary. The name is literal, "*" included;
    /// the rule `self` was built with covers every other column.
    pub fn with_column(mut self, name: impl Into<String>, values: Self) -> Self {
        let name = name.into();
        if self.validation_error.is_none() {
            if values.validation_error.is_some() {
                self.validation_error = values.validation_error;
            } else if name.is_empty() || !values.columns.is_empty() {
                self.validation_error = Some(format!(
                    "null_values requires nonempty names and a single rule for {name:?}"
                ));
            } else {
                Arc::make_mut(&mut self.columns).insert(name, values.default);
            }
        }
        self
    }

    /// Validate the vocabulary before reading any input.
    pub fn validate(&self) -> Result<(), DataProfilerError> {
        if let Some(error) = &self.validation_error {
            return Err(DataProfilerError::invalid_config(
                error,
                "Pass valid null tokens and non-empty column names.",
            ));
        }
        Ok(())
    }

    /// Validate the vocabulary and every named per-column override against the
    /// discovered source schema.
    pub fn validate_columns(&self, available: &[String]) -> Result<(), DataProfilerError> {
        self.validate()?;
        if self.columns.is_empty() {
            return Ok(());
        }
        let available: HashSet<&str> = available.iter().map(String::as_str).collect();
        for name in self.columns.keys() {
            if !available.contains(name.as_str()) {
                return Err(DataProfilerError::invalid_config(
                    &format!("null_values names column {name:?} absent from the source"),
                    "Choose column names from the source schema.",
                ));
            }
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn for_column(&self, name: &str) -> &ColumnNullMatcher {
        self.columns.get(name).unwrap_or(&self.default)
    }

    /// Whether a decoder must preserve explicit empty strings.
    #[doc(hidden)]
    pub fn keeps_blanks(&self) -> bool {
        !self.default.is_text_null("") || self.columns.values().any(|rule| !rule.is_text_null(""))
    }

    /// Effective definition, omitting redundant overrides.
    pub fn to_null_token_set(&self) -> NullTokenSet {
        let columns: BTreeMap<_, _> = self
            .columns
            .iter()
            .filter(|(_, r)| **r != self.default)
            .map(|(name, r)| (name.clone(), r.rule().clone()))
            .collect();
        if self.default.0.is_none() && columns.is_empty() {
            NullTokenSet::CommonMarkers
        } else {
            NullTokenSet::Custom(Box::new(NullTokenDefinition {
                version: 1,
                default: self.default.rule().clone(),
                columns,
            }))
        }
    }
}

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct ColumnNullMatcher(Option<Arc<CompiledRule>>);

impl PartialEq for ColumnNullMatcher {
    fn eq(&self, other: &Self) -> bool {
        self.rule() == other.rule()
    }
}
impl Eq for ColumnNullMatcher {}

#[derive(Debug)]
struct CompiledRule {
    rule: NullTokenRule,
    exact: HashSet<String>,
    numbers: Option<Numbers>,
}

impl ColumnNullMatcher {
    fn new(rule: NullTokenRule) -> Self {
        if rule == *COMMON_MARKERS_RULE {
            return Self::default();
        }
        let exact = rule.exact.iter().cloned().collect();
        let numbers = (!rule.numbers.is_empty()).then(|| Numbers::new(&rule.numbers));
        Self(Some(Arc::new(CompiledRule {
            rule,
            exact,
            numbers,
        })))
    }

    fn rule(&self) -> &NullTokenRule {
        self.0.as_ref().map_or(&COMMON_MARKERS_RULE, |r| &r.rule)
    }

    fn numbers(&self) -> Option<&Numbers> {
        self.0.as_ref()?.numbers.as_ref()
    }

    pub fn has_numbers(&self) -> bool {
        self.numbers().is_some()
    }

    pub fn is_text_null(&self, text: &str) -> bool {
        let Some(rule) = &self.0 else {
            return is_null_like_token(text);
        };
        let text = text.trim();
        rule.exact.contains(text)
            || rule
                .rule
                .ascii_insensitive
                .iter()
                .any(|t| t.eq_ignore_ascii_case(text))
            || self.matches_numeric_text(text)
    }

    /// The cell's text when it survives this vocabulary. The default
    /// vocabulary is the default decision
    /// ([`IngestedCell::as_default_present`]), so default runs keep their
    /// numbers. A configured vocabulary applies text tokens to text only and
    /// numeric tokens to numbers; a NaN spelling of a typed number is missing,
    /// as typed NaN always is.
    #[inline]
    pub fn as_present<'a>(&self, cell: IngestedCell<'a>) -> Option<&'a str> {
        if self.0.is_none() {
            return cell.as_default_present();
        }
        let IngestedCell::Present { value, kind } = cell else {
            return None;
        };
        let missing = match kind {
            CellKind::Text => self.is_text_null(value),
            CellKind::Integer | CellKind::Float32 | CellKind::Float64 | CellKind::Decimal => {
                is_nan_spelling(value.trim()) || self.matches_numeric_text(value)
            }
            CellKind::Boolean
            | CellKind::Temporal
            | CellKind::Container
            | CellKind::OtherScalar => false,
        };
        (!missing).then_some(value)
    }

    pub fn matches_numeric_text(&self, value: &str) -> bool {
        self.numbers()
            .is_some_and(|numbers| numbers.matches(value.trim()))
    }

    pub fn matches_f32(&self, v: f32) -> bool {
        self.numbers()
            .is_some_and(|n| n.f32_bits.contains(&if v == 0. { 0 } else { v.to_bits() }))
    }
    pub fn matches_f64(&self, v: f64) -> bool {
        self.numbers()
            .is_some_and(|n| n.f64_bits.contains(&if v == 0. { 0 } else { v.to_bits() }))
    }
    #[cfg(feature = "arrow")]
    pub fn matches_decimal256(&self, mut v: arrow::datatypes::i256, scale: i8) -> bool {
        use arrow::datatypes::i256;

        let Some(numbers) = self.numbers() else {
            return false;
        };
        if let Some(small) = v.to_i128() {
            return self.matches_decimal128(small, scale);
        }
        let mut exp = -i128::from(scale);
        while let Some((quotient, i256::ZERO)) = v.checked_div_rem(i256::from_i128(10)) {
            v = quotient;
            exp += 1;
        }
        numbers.wide.contains(&(v, exp))
    }

    pub fn matches_decimal128(&self, mut v: i128, scale: i8) -> bool {
        let Some(numbers) = self.numbers() else {
            return false;
        };
        let mut exp = if v == 0 { 0 } else { -i128::from(scale) };
        while v != 0 && v % 10 == 0 {
            v /= 10;
            exp += 1;
        }
        numbers.fixed.contains(&(v, exp))
    }
}

/// Whether `value` is a NaN spelling a float parser accepts: `nan` in any
/// case, with an optional sign.
#[doc(hidden)]
pub fn is_nan_spelling(value: &str) -> bool {
    value
        .strip_prefix(['+', '-'])
        .unwrap_or(value)
        .eq_ignore_ascii_case("nan")
}

#[derive(Debug, Default)]
struct Numbers {
    digits: HashMap<(bool, i128), Vec<String>>,
    fixed: HashSet<(i128, i128)>,
    #[cfg(feature = "arrow")]
    wide: HashSet<(arrow::datatypes::i256, i128)>,
    f32_bits: HashSet<u32>,
    f64_bits: HashSet<u64>,
}

impl Numbers {
    fn new(keys: &[String]) -> Self {
        let mut out = Self::default();
        for text in keys {
            let key = decimal_key(text).expect("canonical token");
            // Canonical coefficients have no decimal point.
            out.digits
                .entry((key.negative, key.exp))
                .or_default()
                .push(key.first.to_owned());
            let coefficient = text.split_once('e').map_or(text.as_str(), |(v, _)| v);
            if let Ok(value) = coefficient.parse::<i128>() {
                out.fixed.insert((value, key.exp));
            }
            #[cfg(feature = "arrow")]
            if let Ok(value) = coefficient.parse::<arrow::datatypes::i256>() {
                out.wide.insert((value, key.exp));
            }
            // Only admit a float if its shortest spelling gives the original
            // key back. Rounding a neighboring integer must never remove it.
            if let Ok(v) = text.parse::<f32>()
                && v.is_finite()
                && canonical_decimal(&v.to_string()).as_ref() == Some(text)
            {
                out.f32_bits.insert(v.to_bits());
            }
            if let Ok(v) = text.parse::<f64>()
                && v.is_finite()
                && canonical_decimal(&v.to_string()).as_ref() == Some(text)
            {
                out.f64_bits.insert(v.to_bits());
            }
        }
        for bucket in out.digits.values_mut() {
            bucket.sort_unstable();
        }
        out
    }

    fn matches(&self, text: &str) -> bool {
        let Some(key) = decimal_key(text) else {
            return false;
        };
        self.digits
            .get(&(key.negative, key.exp))
            .is_some_and(|entries| {
                entries
                    .binary_search_by(|digits| {
                        digits
                            .bytes()
                            .cmp(key.first.bytes().chain(key.second.bytes()))
                    })
                    .is_ok()
            })
    }
}
