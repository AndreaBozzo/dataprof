use crate::classification::PatternCategory;

/// Minimum detection confidence for the `sensitive_pattern` finding and
/// raw-value withholding (#1067).
pub const SENSITIVE_PATTERN_MIN_CONFIDENCE: f64 = 0.5;

/// Identifier patterns that name a person. The rest of the identifier
/// category (UUIDs, product codes, VAT numbers) identifies things.
pub const PERSONAL_IDENTIFIER_PATTERNS: [&str; 2] = ["Codice Fiscale (IT)", "SSN (US)"];

/// Whether a pattern category name and pattern name represent personal or
/// financial data (contact, financial, US SSN, or Italian codice fiscale).
///
/// Shared by `findings` (`sensitive_pattern`) and raw-value withholding
/// (`value_counts`) so both use one predicate.
pub fn is_sensitive_pattern_name(category: &str, name: &str) -> bool {
    [PatternCategory::Contact, PatternCategory::Financial]
        .iter()
        .any(|sensitive| sensitive.to_string() == category)
        || PERSONAL_IDENTIFIER_PATTERNS.contains(&name)
}

/// Whether a detected pattern represents personal or financial data.
pub fn is_sensitive_pattern(category: &PatternCategory, name: &str) -> bool {
    matches!(
        category,
        PatternCategory::Contact | PatternCategory::Financial
    ) || PERSONAL_IDENTIFIER_PATTERNS.contains(&name)
}

/// A detected value pattern within a column (e.g. email, phone, UUID).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct Pattern {
    /// Pattern name (e.g. "Email", "Phone (US)", "UUID")
    pub name: String,
    /// Regex used for detection
    pub regex: String,
    /// Number of analyzed non-null values passing the regex and semantic validator.
    pub match_count: usize,
    /// Percentage of analyzed non-null values passing validation (0.0--100.0).
    pub match_percentage: f64,
    /// Semantic category (e.g. contact, network, financial)
    pub category: PatternCategory,
    /// Detection confidence score (0.0--1.0), derived from pattern specificity and match rate
    pub confidence: f64,
}

impl Pattern {
    /// Create a detected pattern record.
    pub fn new(
        name: impl Into<String>,
        regex: impl Into<String>,
        match_count: usize,
        match_percentage: f64,
        category: PatternCategory,
        confidence: f64,
    ) -> Self {
        Self {
            name: name.into(),
            regex: regex.into(),
            match_count,
            match_percentage,
            category,
            confidence,
        }
    }
}

/// What a pattern's `match_count` counts, as recorded in a report's metric
/// semantics.
///
/// Only the current definition has a value. Through 0.12 the count was every
/// value the regular expression matched, whether or not the pattern's validator
/// accepted it, and those releases recorded no definition.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum PatternMatchCount {
    /// Values that pass the regular expression and, where the pattern has
    /// one, its semantic validator.
    Validated,
}
