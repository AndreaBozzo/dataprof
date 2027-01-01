//! Reads a quality policy written as data (#1404).
//!
//! A policy file is a JSON object of rules, the one
//! `python -m dataprof.check --policy` reads and
//! `docs/schema/quality-policy.v1.schema.json` describes. [`PolicyDocument`]
//! turns it into a [`QualityPolicy`], so a Rust service and a CI job can gate
//! the same data on the same file. Python's `check()` keywords go through the
//! same reader: each key, its range and its error text exist once, here.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use dataprof_core::{DataType, QualityDimension};
use serde::de::{MapAccess, Visitor};
use serde_json::value::RawValue;

use crate::findings::FindingCode;
use crate::profile_report::ProfileReport;
use crate::quality_gate::{
    AllowedValues, FEWER_DIGITS, GateResult, GroupPolicy, NormalizedDecimal, PolicyError,
    PolicyScope, QualityPolicy, TimelinessClockRule, bound_reads_as_itself, cmp_decimal_to_f64,
};
use crate::report_delta::ReportSide;

/// A policy file, read into a [`QualityPolicy`] and its run options.
///
/// Besides the rules, a policy file can hold two options that are not
/// requirements: `allow_missing_baseline`, which
/// [`evaluate`](Self::evaluate) applies, and `promote`, where
/// `python -m dataprof.check` saves the report of a passing run. The library
/// writes no file: [`promote`](Self::promote) hands the path to the caller.
///
/// ```
/// use dataprof_runtime::PolicyDocument;
///
/// let document = PolicyDocument::from_json(
///     r#"{"min_rows": 1, "max_null_percentage": {"id": 0, "*": 20}}"#,
/// )?;
/// assert!(!document.needs_baseline());
///
/// let error = PolicyDocument::from_json(r#"{"min_quality_score": 120}"#).unwrap_err();
/// assert_eq!(error.key(), Some("min_quality_score"));
/// # Ok::<(), dataprof_runtime::PolicyDocumentError>(())
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct PolicyDocument {
    policy: QualityPolicy,
    allow_missing_baseline: bool,
    promote: Option<PathBuf>,
}

impl PolicyDocument {
    /// Read a policy from the UTF-8 JSON text of a policy file.
    ///
    /// Refuses what the policy schema refuses, and what a schema cannot
    /// express: a key written twice, a value bound the gate would compare as
    /// another number, a minimum above its maximum, and a policy that states
    /// no requirement.
    pub fn from_json(json: impl AsRef<[u8]>) -> Result<Self, PolicyDocumentError> {
        Self::read(json.as_ref(), None)
    }

    /// Read a policy file. Errors name the file.
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, PolicyDocumentError> {
        let path = path.as_ref();
        let file = path.display().to_string();
        let bytes = std::fs::read(path)
            .map_err(|error| ErrorKind::Read(error.to_string()).in_file(Some(&file)))?;
        Self::read(&bytes, Some(&file))
    }

    fn read(bytes: &[u8], file: Option<&str>) -> Result<Self, PolicyDocumentError> {
        let document =
            Self::build(&policy_fields(bytes, file)?).map_err(|kind| kind.in_file(file))?;
        document
            .policy
            .validate()
            .map_err(|error| ErrorKind::Policy(error).in_file(file))?;
        Ok(document)
    }

    /// Build from keys already split from their values, as the Python binding
    /// passes the keywords of `check()`. A policy without a requirement is
    /// left to [`QualityPolicy::validate`].
    #[doc(hidden)]
    pub fn from_fields(fields: &[(String, PolicyValue)]) -> Result<Self, PolicyDocumentError> {
        refuse_unknown_keys(fields)
            .and_then(|()| Self::build(fields))
            .map_err(|kind| kind.in_file(None))
    }

    /// The rules, to evaluate or to select what a profile has to measure.
    pub fn policy(&self) -> &QualityPolicy {
        &self.policy
    }

    /// The rules alone, to extend with the [`QualityPolicy`] setters.
    pub fn into_policy(self) -> QualityPolicy {
        self.policy
    }

    /// Whether the file lets a run without a baseline through: its rules about
    /// change are then recorded as not applicable.
    pub fn allow_missing_baseline(&self) -> bool {
        self.allow_missing_baseline
    }

    /// Where `python -m dataprof.check` saves the report of a passing run.
    /// Nothing in this crate writes to it.
    pub fn promote(&self) -> Option<&Path> {
        self.promote.as_deref()
    }

    /// Whether [`evaluate`](Self::evaluate) refuses to run without a baseline:
    /// the file states a rule about change and does not allow a missing one.
    pub fn needs_baseline(&self) -> bool {
        self.policy.has_change_rules() && !self.allow_missing_baseline
    }

    /// Evaluate the rules against a report, as `python -m dataprof.check` does:
    /// against `baseline` when there is one, and without it as a first run when
    /// the file allows that.
    pub fn evaluate(
        &self,
        report: &ProfileReport,
        baseline: Option<&ReportSide>,
    ) -> Result<GateResult, PolicyError> {
        match baseline {
            Some(baseline) => self.policy.evaluate_against(report, baseline),
            None if self.allow_missing_baseline => self.policy.evaluate_first_run(report),
            None => self.policy.evaluate(report),
        }
    }
}

/// Why a policy document cannot be used.
#[derive(Debug, Clone, PartialEq)]
pub struct PolicyDocumentError {
    kind: ErrorKind,
    file: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
enum ErrorKind {
    Read(String),
    NotUtf8(String),
    NotJson(String),
    TooDeep,
    DuplicateKey(String),
    NotAnObject,
    UnknownKeys(Vec<String>),
    Field { key: &'static str, message: String },
    Policy(PolicyError),
}

impl ErrorKind {
    fn in_file(self, file: Option<&str>) -> PolicyDocumentError {
        PolicyDocumentError {
            kind: self,
            file: file.map(str::to_string),
        }
    }
}

impl PolicyDocumentError {
    /// The key whose value was refused, or `None` when the fault is in the
    /// document as a whole. A minimum above its maximum involves two keys and
    /// is reported as `value_bounds`.
    pub fn key(&self) -> Option<&str> {
        match &self.kind {
            ErrorKind::Field { key, .. } => Some(key),
            _ => None,
        }
    }
}

impl fmt::Display for PolicyDocumentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match &self.file {
            Some(file) => format!("policy file {file}"),
            None => "policy document".to_string(),
        };
        // A message about a rule names its key, so only a file adds to it.
        let prefix = match &self.file {
            Some(_) => format!("{name}: "),
            None => String::new(),
        };
        match &self.kind {
            ErrorKind::Read(error) => write!(f, "cannot read {name}: {error}"),
            ErrorKind::NotUtf8(error) => write!(f, "{name} is not UTF-8: {error}"),
            ErrorKind::NotJson(error) => write!(f, "{name} is not valid JSON: {error}"),
            ErrorKind::TooDeep => write!(
                f,
                "{name} is nested too deeply: more than {MAX_DEPTH} levels"
            ),
            ErrorKind::DuplicateKey(key) => {
                write!(f, "{name}: duplicate policy key: {}", quoted(key))
            }
            ErrorKind::NotAnObject => write!(
                f,
                "{name} must contain a JSON object of check() keywords and checkpoint options"
            ),
            ErrorKind::UnknownKeys(keys) => {
                let shown: Vec<String> = keys
                    .iter()
                    .map(|key| match policy_key_hint(key) {
                        Some(hint) => format!("{key} (use {hint})"),
                        None => key.clone(),
                    })
                    .collect();
                write!(f, "{name} has unknown policy keys: {}", shown.join(", "))
            }
            ErrorKind::Field { message, .. } => write!(f, "{prefix}{message}"),
            ErrorKind::Policy(error) => write!(f, "{prefix}{error}"),
        }
    }
}

impl std::error::Error for PolicyDocumentError {}

/// Levels of nesting read before a document is refused. A policy needs three.
#[doc(hidden)]
pub const MAX_DEPTH: usize = 64;

/// A value in a policy, before its key decides what it means.
///
/// Not a [`serde_json::Value`]: that keeps a number as an `f64`, which would
/// round `9007199254740993.0` before the bound rules could refuse it, and it
/// keeps the last of two equal keys.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub enum PolicyValue {
    Null,
    Bool(bool),
    Number(PolicyNumber),
    Text(String),
    List(Vec<PolicyValue>),
    Map(Vec<(PolicyKey, PolicyValue)>),
    /// A Python object no rule takes, as its `repr()`.
    Other(String),
}

/// A key in a map of a policy: a column or a dimension.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct PolicyKey {
    name: String,
    /// The `repr()` of a Python key that is not text.
    other: Option<String>,
}

impl PolicyKey {
    pub fn text(name: String) -> Self {
        Self { name, other: None }
    }

    /// A Python key that is not text. It names the column its `str()` spells.
    pub fn other(name: String, shown: String) -> Self {
        Self {
            name,
            other: Some(shown),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

impl fmt::Display for PolicyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.other {
            Some(shown) => f.write_str(shown),
            None => f.write_str(&quoted(&self.name)),
        }
    }
}

/// A number in a policy, with what the rules ask of it.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct PolicyNumber {
    /// The nearest `f64`, infinite when the number is past its range.
    value: f64,
    /// The number, when it was written as an integer and fits a count.
    count: Option<u64>,
    /// Whether the shortest decimal form of `value` is the number itself.
    exact: bool,
    /// The number as an error message shows it.
    shown: String,
    /// The number as it was written, when it came from text.
    written: Option<String>,
}

impl PolicyNumber {
    /// An integer from its decimal digits.
    pub fn integer(digits: &str) -> Option<Self> {
        let mut number = Self::decimal(digits)?;
        if let Ok(value) = digits.parse::<i128>() {
            number.count = u64::try_from(value).ok();
            number.shown = value.to_string();
        }
        Some(number)
    }

    /// A decimal number from its text, such as `0.10` or `1e3`.
    pub fn decimal(text: &str) -> Option<Self> {
        let digits = NormalizedDecimal::parse(text)?;
        let value: f64 = text.trim().parse().ok()?;
        let exact =
            value.is_finite() && cmp_decimal_to_f64(text, value) == Some(std::cmp::Ordering::Equal);
        Some(Self {
            value,
            count: None,
            exact,
            shown: if exact {
                shown_float(value)
            } else {
                digits.shown()
            },
            written: Some(text.to_string()),
        })
    }

    /// A binary float, which stands for its shortest decimal form.
    pub fn float(value: f64) -> Self {
        Self::converted(value, true, shown_float(value))
    }

    /// A number of another type, read as the `f64` it converts to.
    pub fn converted(value: f64, exact: bool, shown: String) -> Self {
        Self {
            value,
            count: None,
            exact,
            shown,
            written: None,
        }
    }

    /// The same number, shown as the caller wrote it.
    pub fn shown_as(mut self, shown: String) -> Self {
        self.shown = shown;
        self
    }

    /// The text the number was read from.
    pub fn written(&self) -> Option<&str> {
        self.written.as_deref()
    }
}

/// Values are shown as Python writes them, whichever caller supplied them, so
/// one policy gives one message from every entry point.
impl fmt::Display for PolicyValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("None"),
            Self::Bool(true) => f.write_str("True"),
            Self::Bool(false) => f.write_str("False"),
            Self::Number(number) => f.write_str(&number.shown),
            Self::Text(text) => f.write_str(&quoted(text)),
            Self::List(items) => write!(f, "[{}]", listed(items)),
            Self::Map(entries) => {
                let entries = entries.iter().map(|(key, value)| format!("{key}: {value}"));
                write!(f, "{{{}}}", listed(entries))
            }
            Self::Other(shown) => f.write_str(shown),
        }
    }
}

/// Text in quotes, with control characters escaped.
fn quoted(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut shown = String::with_capacity(text.len() + 2);
    shown.push(quote);
    for c in text.chars() {
        match c {
            '\\' => shown.push_str("\\\\"),
            '\n' => shown.push_str("\\n"),
            '\r' => shown.push_str("\\r"),
            '\t' => shown.push_str("\\t"),
            c if c == quote => {
                shown.push('\\');
                shown.push(c);
            }
            c if c.is_control() => shown.push_str(&format!("\\x{:02x}", c as u32)),
            c => shown.push(c),
        }
    }
    shown.push(quote);
    shown
}

/// A float in its shortest form, in scientific notation from `1e16` up and
/// below `1e-4`.
fn shown_float(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "inf" } else { "-inf" }.to_string();
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("`{:e}` writes an exponent");
    let exponent: i32 = exponent.parse().expect("the exponent is an integer");
    if (-4..16).contains(&exponent) {
        return format!("{value:?}");
    }
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.abs())
}

/// The names in a vocabulary or the items of a list, separated by commas.
fn listed<T: fmt::Display>(items: impl IntoIterator<Item = T>) -> String {
    items
        .into_iter()
        .map(|item| item.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// The keys of a policy file and their values, with every rule about the
/// document itself applied and none about a key's value.
#[doc(hidden)]
pub fn policy_fields(
    bytes: &[u8],
    file: Option<&str>,
) -> Result<Vec<(String, PolicyValue)>, PolicyDocumentError> {
    read_fields(bytes).map_err(|kind| kind.in_file(file))
}

fn read_fields(bytes: &[u8]) -> Result<Vec<(String, PolicyValue)>, ErrorKind> {
    let text = std::str::from_utf8(bytes).map_err(|e| ErrorKind::NotUtf8(e.to_string()))?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let raw: &RawValue = serde_json::from_str(text).map_err(not_json)?;
    let PolicyValue::Map(entries) = parse(raw, 1)? else {
        return Err(ErrorKind::NotAnObject);
    };
    let fields: Vec<_> = entries
        .into_iter()
        .map(|(key, value)| (key.name, value))
        .collect();
    refuse_unknown_keys(&fields)?;
    Ok(fields)
}

fn not_json(error: serde_json::Error) -> ErrorKind {
    ErrorKind::NotJson(error.to_string())
}

/// An object's entries in document order, repeated keys included.
struct Entries<'a>(Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> serde::Deserialize<'de> for Entries<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntriesVisitor;
        impl<'de> Visitor<'de> for EntriesVisitor {
            type Value = Vec<(String, &'de RawValue)>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    entries.push(entry);
                }
                Ok(entries)
            }
        }
        deserializer.deserialize_map(EntriesVisitor).map(Entries)
    }
}

fn parse(raw: &RawValue, depth: usize) -> Result<PolicyValue, ErrorKind> {
    let text = raw.get();
    if text.starts_with(['{', '[']) && depth > MAX_DEPTH {
        return Err(ErrorKind::TooDeep);
    }
    Ok(match text.as_bytes().first() {
        Some(b'{') => {
            let Entries(entries) = serde_json::from_str(text).map_err(not_json)?;
            let mut seen = BTreeSet::new();
            let mut values = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                if !seen.insert(key.clone()) {
                    return Err(ErrorKind::DuplicateKey(key));
                }
                values.push((PolicyKey::text(key), parse(value, depth + 1)?));
            }
            PolicyValue::Map(values)
        }
        Some(b'[') => {
            let items: Vec<&RawValue> = serde_json::from_str(text).map_err(not_json)?;
            PolicyValue::List(
                items
                    .into_iter()
                    .map(|item| parse(item, depth + 1))
                    .collect::<Result<_, _>>()?,
            )
        }
        Some(b'"') => PolicyValue::Text(serde_json::from_str(text).map_err(not_json)?),
        Some(b't') => PolicyValue::Bool(true),
        Some(b'f') => PolicyValue::Bool(false),
        Some(b'n') => PolicyValue::Null,
        _ => {
            if !exponent_in_range(text) {
                return Err(ErrorKind::NotJson(format!("number out of range: {text}")));
            }
            let number = if text.contains(['.', 'e', 'E']) {
                PolicyNumber::decimal(text)
            } else {
                PolicyNumber::integer(text)
            };
            PolicyValue::Number(
                number.ok_or_else(|| ErrorKind::NotJson(format!("unreadable number {text}")))?,
            )
        }
    })
}

/// The largest exponent a number is read with, far past any `f64`. Python's
/// `Decimal` has a limit of its own, so a file is refused before it gets there.
const MAX_EXPONENT: u32 = 999_999;

fn exponent_in_range(number: &str) -> bool {
    number.split_once(['e', 'E']).is_none_or(|(_, exponent)| {
        exponent
            .parse::<i32>()
            .is_ok_and(|exponent| exponent.unsigned_abs() <= MAX_EXPONENT)
    })
}

/// Every key a policy document can hold, in the order they are checked.
#[doc(hidden)]
pub const POLICY_KEYS: [&str; 40] = [
    "scope",
    "timeliness_clock",
    "min_rows",
    "min_quality_score",
    "min_dimension_scores",
    "max_null_percentage",
    "max_null_count",
    "max_invalid_percentage",
    "max_invalid_count",
    "max_duplicate_rows",
    "unique_columns",
    "max_date_age",
    "max_date_gap",
    "min_value",
    "max_value",
    "column_types",
    "allowed_values",
    "max_quality_score_drop",
    "max_dimension_score_drops",
    "max_null_percentage_increase",
    "max_null_count_increase",
    "max_distinct_drop",
    "max_mean_change",
    "max_row_count_drop",
    "max_row_count_growth",
    "require_columns",
    "exact_columns",
    "forbid_value_changes",
    "forbid_new_values",
    "forbid_date_regression",
    "forbid_date_format_changes",
    "max_date_lag_increase",
    "max_unchanged_days",
    "forbid_removed_columns",
    "forbid_added_columns",
    "forbid_findings",
    "groups",
    "allow_missing_baseline",
    "require_metrics",
    "promote",
];

/// Flags of `python -m dataprof.check` named differently from their policy key
/// by more than a final `s`, and the key each one stands for.
const FLAG_SPELLINGS: [(&str, &str); 9] = [
    (
        "unique_key",
        r#"unique_columns, with [["a", "b"]] for a key of several columns"#,
    ),
    ("min_quality", "min_quality_score"),
    ("min_dimension", "min_dimension_scores"),
    ("max_null", "max_null_percentage"),
    ("max_quality_drop", "max_quality_score_drop"),
    ("max_dimension_drop", "max_dimension_score_drops"),
    ("max_row_drop", "max_row_count_drop"),
    ("max_row_growth", "max_row_count_growth"),
    ("max_null_increase", "max_null_percentage_increase"),
];

/// The policy key an unknown one most likely meant: the same name with dashes
/// or another number, or the spelling of a flag. `None` for anything else.
fn policy_key_hint(unknown: &str) -> Option<&'static str> {
    let name = unknown.trim_start_matches('-').replace('-', "_");
    let singular = |name: &str| name.strip_suffix('s').unwrap_or(name).to_string();
    let wanted = singular(&name);
    POLICY_KEYS
        .iter()
        .map(|key| (*key, *key))
        .chain(FLAG_SPELLINGS)
        .find(|(spelling, _)| singular(spelling) == wanted)
        .map(|(_, hint)| hint)
}

/// The per-group rules accepted directly inside `groups` and inside an entry of
/// `groups.overrides` (#1154, #1698).
pub const GROUP_RULE_KEYS: [&str; 21] = [
    "min_rows",
    "max_null_percentage",
    "max_null_count",
    "max_invalid_percentage",
    "max_invalid_count",
    "unique_columns",
    "max_date_age",
    "max_date_gap",
    "min_value",
    "max_value",
    "column_types",
    "allowed_values",
    "max_null_percentage_increase",
    "max_null_count_increase",
    "max_distinct_drop",
    "max_mean_change",
    "max_row_count_drop",
    "max_row_count_growth",
    "forbid_value_changes",
    "forbid_new_values",
    "forbid_date_regression",
];

/// The keys of the `groups` object: the rules of [`POLICY_KEYS`] that read one
/// group's rows, and the four about the list of groups (#1154, #1698).
pub const GROUP_KEYS: [&str; 25] = [
    "min_rows",
    "max_null_percentage",
    "max_null_count",
    "max_invalid_percentage",
    "max_invalid_count",
    "unique_columns",
    "max_date_age",
    "max_date_gap",
    "min_value",
    "max_value",
    "column_types",
    "allowed_values",
    "max_null_percentage_increase",
    "max_null_count_increase",
    "max_distinct_drop",
    "max_mean_change",
    "max_row_count_drop",
    "max_row_count_growth",
    "forbid_value_changes",
    "forbid_new_values",
    "forbid_date_regression",
    "require",
    "forbid_removed",
    "exclude",
    "overrides",
];

const GROUP_LIST_KEYS: [&str; 4] = ["require", "forbid_removed", "exclude", "overrides"];

fn read_group_key(
    key: Key,
    item: &PolicyValue,
) -> Result<(Option<AllowedValues>, Option<String>), ErrorKind> {
    let parsed = match item {
        // The group of rows with a null key.
        PolicyValue::Null => None,
        item => Some(allowed_value_set(
            key,
            None,
            &PolicyValue::List(vec![item.clone()]),
        )?),
    };
    let written = match item {
        PolicyValue::Text(text) => Some(text.clone()),
        PolicyValue::Number(number) => number
            .written()
            .map(|written| written.to_string())
            .or_else(|| dataprof_metrics::stats::canonical_value::canonicalize_float(number.value)),
        _ => None,
    };
    Ok((parsed, written))
}

/// The `groups` object: rules for each group, read as the same rules of the
/// document are.
fn group_policy(key: Key, value: &PolicyValue) -> Result<GroupPolicy, ErrorKind> {
    let entries = entries(key, value, "group rules to their limits")?;
    let mut rules = Vec::new();
    for (name, value) in entries {
        let name = name.name();
        if !GROUP_KEYS.contains(&name) {
            return refuse(
                key,
                if POLICY_KEYS.contains(&name) {
                    format!(
                        "{key} does not take {name}, which is about the whole table; state it \
                         outside {key}"
                    )
                } else {
                    format!("{key} has no rule {name}. Valid: {}", GROUP_KEYS.join(", "))
                },
            );
        }
        if !GROUP_LIST_KEYS.contains(&name) {
            rules.push((name.to_string(), value.clone()));
        }
    }
    // The fault is under `groups`, whose inner rules can share a name with the
    // document's.
    let document = PolicyDocument::build(&rules).map_err(|error| match error {
        ErrorKind::Field { message, .. } => ErrorKind::Field {
            key,
            message: format!("{key}: {message}"),
        },
        other => other,
    })?;
    let mut policy = GroupPolicy::new(document.policy);
    if let Some(rule) = policy.table_rule() {
        return refuse(
            key,
            format!(
                "{key} does not take {rule}, which is about the whole table; state it outside {key}"
            ),
        );
    }
    let stated = |rule: &str| {
        entries
            .iter()
            .find(|(name, _)| name.name() == rule)
            .map(|(_, value)| value)
    };
    // Named in full in the message, and reported under the document's key.
    let under_groups = |error| match error {
        ErrorKind::Field { message, .. } => ErrorKind::Field { key, message },
        other => other,
    };
    if let Some(value) = stated("require") {
        const REQUIRE: Key = "groups.require";
        for item in list(REQUIRE, value, "group keys").map_err(under_groups)? {
            let (required, written) = read_group_key(REQUIRE, item).map_err(under_groups)?;
            policy = policy.require_key(required, written);
        }
    }
    if let Some(value) = stated("forbid_removed")
        && flag("groups.forbid_removed", value).map_err(under_groups)?
    {
        policy = policy.forbid_removed();
    }
    if let Some(value) = stated("exclude")
        && !matches!(value, PolicyValue::Null)
    {
        const EXCLUDE: Key = "groups.exclude";
        let items = list(EXCLUDE, value, "group keys").map_err(under_groups)?;
        if items.is_empty() {
            return refuse(
                key,
                format!("{EXCLUDE} must list at least one group key, got []"),
            );
        }
        for item in items {
            let (excluded, written) = read_group_key(EXCLUDE, item).map_err(under_groups)?;
            policy = policy.exclude_key(excluded, written);
        }
    }
    if let Some(value) = stated("overrides") {
        const OVERRIDES: Key = "groups.overrides";
        for item in list(OVERRIDES, value, "group overrides").map_err(under_groups)? {
            let PolicyValue::Map(override_entries) = item else {
                return refuse(
                    key,
                    format!(
                        "{OVERRIDES} entries must be objects with `group` and at least one rule, \
                         got {item}"
                    ),
                );
            };
            let Some((_, group_value)) = override_entries
                .iter()
                .find(|(name, _)| name.name() == "group")
            else {
                return refuse(key, format!("{OVERRIDES} entry must name a `group` key"));
            };
            let (target_key, target_written) =
                read_group_key(OVERRIDES, group_value).map_err(under_groups)?;
            let mut override_rules = Vec::new();
            for (name, value) in override_entries {
                let name = name.name();
                if name == "group" {
                    continue;
                }
                if !GROUP_RULE_KEYS.contains(&name) {
                    return refuse(
                        key,
                        if GROUP_LIST_KEYS.contains(&name) {
                            format!(
                                "{OVERRIDES} does not take {name}, which is about the list of \
                                 groups; state it in {key}"
                            )
                        } else if POLICY_KEYS.contains(&name) {
                            format!(
                                "{OVERRIDES} does not take {name}, which is about the whole \
                                 table; state it outside {key}"
                            )
                        } else {
                            format!(
                                "{OVERRIDES} has no rule {name}. Valid: {}",
                                GROUP_RULE_KEYS.join(", ")
                            )
                        },
                    );
                }
                override_rules.push((name.to_string(), value.clone()));
            }
            let override_doc =
                PolicyDocument::build(&override_rules).map_err(|error| match error {
                    ErrorKind::Field { message, .. } => ErrorKind::Field {
                        key,
                        message: format!("{OVERRIDES}: {message}"),
                    },
                    other => other,
                })?;
            if let Some(rule) = GroupPolicy::table_rule_of(&override_doc.policy) {
                return refuse(
                    key,
                    format!(
                        "{OVERRIDES} does not take {rule}, which is about the whole table; state \
                         it outside {key}"
                    ),
                );
            }
            if override_doc.policy.is_empty() {
                return refuse(
                    key,
                    format!("{OVERRIDES} entry must state at least one rule"),
                );
            }
            policy = policy.override_key(target_key, target_written, override_doc.policy);
        }
    }
    policy.validate().map_err(|error| ErrorKind::Field {
        key,
        message: error.to_string(),
    })?;
    Ok(policy)
}

fn refuse_unknown_keys(fields: &[(String, PolicyValue)]) -> Result<(), ErrorKind> {
    let unknown: BTreeSet<&String> = fields
        .iter()
        .map(|(key, _)| key)
        .filter(|key| !POLICY_KEYS.contains(&key.as_str()))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(ErrorKind::UnknownKeys(
        unknown.into_iter().cloned().collect(),
    ))
}

impl PolicyDocument {
    /// Keys are read in [`POLICY_KEYS`] order, so a policy with several faults
    /// reports the same one whatever order it was written in.
    fn build(fields: &[(String, PolicyValue)]) -> Result<Self, ErrorKind> {
        let mut document = Self::default();
        let mut p = QualityPolicy::new();
        let mut minimums = BTreeMap::new();

        for key in POLICY_KEYS {
            let Some((_, value)) = fields.iter().find(|(name, _)| name == key) else {
                continue;
            };
            // A null stands for an absent key, except where the key has a
            // default that is not "no rule".
            let given = !matches!(value, PolicyValue::Null);
            match key {
                "scope" => {
                    p = p.scope(choice(
                        key,
                        value,
                        [PolicyScope::FullSource, PolicyScope::Observed],
                    )?);
                }
                "timeliness_clock" => {
                    p = p.timeliness_clock(choice(
                        key,
                        value,
                        [TimelinessClockRule::Fixed, TimelinessClockRule::Rolling],
                    )?);
                }
                "min_rows" if given => p = p.min_rows(count(key, None, value)?),
                "min_quality_score" if given => {
                    p = p.min_quality_score(percentage(key, None, value)?);
                }
                "min_dimension_scores" => {
                    for (dimension, min) in dimension_limits(key, "min_dimension_score", value)? {
                        p = p.min_dimension_score(dimension, min);
                    }
                }
                "max_null_percentage" => {
                    for (column, max) in column_limits(key, value, percentage)? {
                        p = match column {
                            Some(column) => p.max_null_percentage(column, max),
                            None => p.max_null_percentage_any(max),
                        };
                    }
                }
                "max_null_count" => {
                    for (column, max) in column_limits(key, value, count)? {
                        p = match column {
                            Some(column) => p.max_null_count(column, max),
                            None => p.max_null_count_any(max),
                        };
                    }
                }
                "max_invalid_percentage" => {
                    for (column, max) in column_map(key, value, "percentages", percentage)? {
                        p = p.max_invalid_percentage(column, max);
                    }
                }
                "max_invalid_count" => {
                    for (column, max) in column_map(key, value, "counts", count)? {
                        p = p.max_invalid_count(column, max);
                    }
                }
                "max_duplicate_rows" if given => {
                    p = p.max_duplicate_rows(count(key, None, value)?);
                }
                "unique_columns" => {
                    let (columns, groups) = unique_requirements(key, value)?;
                    p = p.unique_columns(columns).unique_keys(groups);
                }
                "max_date_age" => {
                    for (column, max) in date_columns(key, value)? {
                        p = p.max_date_age(column, max);
                    }
                }
                "max_date_gap" => {
                    for (column, max) in date_columns(key, value)? {
                        p = p.max_date_gap(column, max);
                    }
                }
                "min_value" => {
                    minimums = value_bounds(key, value)?;
                    for (column, min) in &minimums {
                        p = p.min_value(column, *min);
                    }
                }
                "max_value" => {
                    let maximums = value_bounds(key, value)?;
                    satisfiable(&minimums, &maximums)?;
                    for (column, max) in maximums {
                        p = p.max_value(column, max);
                    }
                }
                "column_types" => {
                    for (column, expected) in column_map(key, value, "type names", column_type)? {
                        p = p.column_type(column, expected);
                    }
                }
                "allowed_values" => {
                    for (column, allowed) in
                        column_map(key, value, "lists of allowed values", allowed_value_set)?
                    {
                        p = p.allowed_values_canonical(column, allowed);
                    }
                }
                "max_quality_score_drop" if given => {
                    p = p.max_quality_score_drop(percentage(key, None, value)?);
                }
                "max_dimension_score_drops" => {
                    for (dimension, max) in
                        dimension_limits(key, "max_dimension_score_drop", value)?
                    {
                        p = p.max_dimension_score_drop(dimension, max);
                    }
                }
                "max_null_percentage_increase" => {
                    for (column, max) in column_limits(key, value, percentage)? {
                        p = match column {
                            Some(column) => p.max_null_percentage_increase(column, max),
                            None => p.max_null_percentage_increase_any(max),
                        };
                    }
                }
                "max_null_count_increase" => {
                    for (column, max) in column_limits(key, value, count)? {
                        p = match column {
                            Some(column) => p.max_null_count_increase(column, max),
                            None => p.max_null_count_increase_any(max),
                        };
                    }
                }
                "max_distinct_drop" => {
                    for (column, max) in column_limits(key, value, percentage)? {
                        p = match column {
                            Some(column) => p.max_distinct_drop(column, max),
                            None => p.max_distinct_drop_any(max),
                        };
                    }
                }
                "max_mean_change" => {
                    let limits =
                        named_columns(key, value, "percentages", "numeric columns", growth)?;
                    for (column, max) in limits {
                        p = p.max_mean_change(column, max);
                    }
                }
                "max_row_count_drop" if given => {
                    p = p.max_row_count_drop(percentage(key, None, value)?);
                }
                "max_row_count_growth" if given => {
                    p = p.max_row_count_growth(growth(key, None, value)?);
                }
                "require_columns" => p = p.require_columns(names(key, value, "column names")?),
                "exact_columns" if given => {
                    let columns = names(key, value, "column names")?;
                    if columns.is_empty() {
                        return refuse(
                            key,
                            format!("{key} must list at least one column name, got []"),
                        );
                    }
                    p = p.exact_columns(columns);
                }
                "forbid_value_changes" => {
                    p = p.forbid_value_changes(names(key, value, "column names")?);
                }
                "forbid_new_values" => {
                    p = p.forbid_new_values(names(key, value, "column names")?);
                }
                "forbid_date_format_changes" => {
                    p = p.forbid_date_format_changes(names(key, value, "column names")?);
                }
                "forbid_date_regression" => {
                    p = p.forbid_date_regression(names(key, value, "column names")?);
                }
                "max_date_lag_increase" => {
                    for (column, max) in date_columns(key, value)? {
                        p = p.max_date_lag_increase(column, max);
                    }
                }
                "max_unchanged_days" if given => {
                    p = p.max_unchanged_days(days(key, None, value)?);
                }
                "forbid_removed_columns" => {
                    if flag(key, value)? {
                        p = p.forbid_removed_columns();
                    }
                }
                "forbid_added_columns" => {
                    if flag(key, value)? {
                        p = p.forbid_added_columns();
                    }
                }
                "forbid_findings" => p = p.forbid_findings(finding_codes(key, value)?),
                "groups" if given => p = p.groups(group_policy(key, value)?),
                "allow_missing_baseline" => document.allow_missing_baseline = flag(key, value)?,
                "require_metrics" => {
                    for metric in list(key, value, "metric names")? {
                        p = match metric {
                            PolicyValue::Text(name) if name == "quality" => p.require_quality(),
                            PolicyValue::Text(name) => {
                                p.require_dimension(dimension(key, &PolicyKey::text(name.clone()))?)
                            }
                            other => {
                                let shown = other.to_string();
                                let name = PolicyKey::other(shown.clone(), shown);
                                p.require_dimension(dimension(key, &name)?)
                            }
                        };
                    }
                }
                "promote" if given => match value {
                    PolicyValue::Text(path) if !path.is_empty() => {
                        document.promote = Some(PathBuf::from(path));
                    }
                    _ => {
                        return refuse(
                            key,
                            format!("{key} must be a non-empty path string or null, got {value}"),
                        );
                    }
                },
                _ => debug_assert!(!given, "{key} has no reader"),
            }
        }
        document.policy = p;
        Ok(document)
    }
}

type Key = &'static str;

fn refuse<T>(key: Key, message: String) -> Result<T, ErrorKind> {
    Err(ErrorKind::Field { key, message })
}

/// `` for `subject` `` when a rule names a column or a dimension.
fn named(subject: Option<&str>) -> String {
    subject.map_or_else(String::new, |subject| format!(" for `{subject}`"))
}

fn finite_number(value: &PolicyValue) -> Option<f64> {
    match value {
        PolicyValue::Number(number) if number.value.is_finite() => Some(number.value),
        _ => None,
    }
}

fn whole_number(value: &PolicyValue) -> Option<u64> {
    match value {
        PolicyValue::Number(number) => number.count,
        _ => None,
    }
}

fn percentage(key: Key, subject: Option<&str>, value: &PolicyValue) -> Result<f64, ErrorKind> {
    percentage_of(key, key, subject, value)
}

/// A threshold on the 0..=100 scale. `code` is the check it belongs to, which
/// for the dimension rules is not the key.
fn percentage_of(
    key: Key,
    code: &str,
    subject: Option<&str>,
    value: &PolicyValue,
) -> Result<f64, ErrorKind> {
    match finite_number(value) {
        Some(number) if (0.0..=100.0).contains(&number) => Ok(number),
        _ => refuse(
            key,
            format!(
                "{code} threshold{} must be a percentage between 0 and 100, got {value}",
                named(subject)
            ),
        ),
    }
}

/// A growth or mean change threshold has no upper end: a count or a mean can
/// more than double.
fn growth(key: Key, subject: Option<&str>, value: &PolicyValue) -> Result<f64, ErrorKind> {
    match finite_number(value) {
        Some(number) if number >= 0.0 => Ok(number),
        _ => refuse(
            key,
            format!(
                "{key} threshold{} must be a percentage of at least 0, got {value}",
                named(subject)
            ),
        ),
    }
}

fn count(key: Key, subject: Option<&str>, value: &PolicyValue) -> Result<usize, ErrorKind> {
    match whole_number(value).and_then(|count| usize::try_from(count).ok()) {
        Some(count) => Ok(count),
        None => refuse(
            key,
            format!(
                "{key}{} must be a whole number between 0 and {}, got {value}",
                named(subject),
                usize::MAX
            ),
        ),
    }
}

fn days(key: Key, subject: Option<&str>, value: &PolicyValue) -> Result<u32, ErrorKind> {
    match whole_number(value).and_then(|days| u32::try_from(days).ok()) {
        Some(days) => Ok(days),
        None => refuse(
            key,
            format!(
                "{key}{} must be a whole number of days between 0 and {}, got {value}",
                named(subject),
                u32::MAX
            ),
        ),
    }
}

/// A bound the gate compares exactly, as the shortest decimal form of an
/// `f64`. One that form does not spell, such as `2^53 + 1`, is refused rather
/// than compared as another number.
fn value_bound(key: Key, subject: Option<&str>, value: &PolicyValue) -> Result<f64, ErrorKind> {
    let subject = named(subject);
    let number = match value {
        PolicyValue::Number(number) if number.value.is_finite() => number,
        _ => {
            return refuse(
                key,
                format!("{key} threshold{subject} must be a finite number, got {value}"),
            );
        }
    };
    let reads_as_itself = bound_reads_as_itself(number.value);
    if !number.exact || !reads_as_itself {
        // `2^60` is exact as a float and prints as another integer, so its
        // digits are what tells it from the form it is compared as.
        let written = if number.exact {
            (number.value as i128).to_string()
        } else {
            value.to_string()
        };
        return refuse(
            key,
            format!(
                "{key} threshold{subject} is {written}, which the gate compares as its shortest \
                 decimal form {}; {}",
                shown_float(number.value),
                if reads_as_itself {
                    "give a bound equal to that form"
                } else {
                    FEWER_DIGITS
                }
            ),
        );
    }
    Ok(number.value)
}

fn column_type(
    key: Key,
    subject: Option<&str>,
    value: &PolicyValue,
) -> Result<DataType, ErrorKind> {
    if let PolicyValue::Text(name) = value
        && let Some(data_type) = DataType::from_name(name)
    {
        return Ok(data_type);
    }
    refuse(
        key,
        format!(
            "{key}{}: unknown type {value}. Valid: {}",
            named(subject),
            listed(DataType::ALL.iter().map(DataType::name))
        ),
    )
}

fn allowed_value_set(
    key: Key,
    subject: Option<&str>,
    value: &PolicyValue,
) -> Result<AllowedValues, ErrorKind> {
    let PolicyValue::List(items) = value else {
        return refuse(
            key,
            format!(
                "{key}{} must be a list of allowed values, got {value}",
                named(subject)
            ),
        );
    };
    let mut allowed = AllowedValues::default();
    for item in items {
        let canonical = match item {
            PolicyValue::Text(text) => {
                allowed.insert_text(text);
                continue;
            }
            PolicyValue::Bool(flag) => {
                dataprof_metrics::stats::canonical_value::canonicalize_bool(*flag)
            }
            PolicyValue::Number(number) => {
                if !number.value.is_finite() {
                    return refuse(
                        key,
                        format!(
                            "{key}{} entries must be finite values, got {item}",
                            named(subject)
                        ),
                    );
                }
                if let Some(written) = number.written() {
                    allowed.insert_text(written);
                    continue;
                } else {
                    match dataprof_metrics::stats::canonical_value::canonicalize_float(number.value)
                    {
                        Some(encoded) => encoded,
                        None => {
                            return refuse(
                                key,
                                format!(
                                    "{key}{} entries must be finite values, got {item}",
                                    named(subject)
                                ),
                            );
                        }
                    }
                }
            }
            PolicyValue::Null => {
                return refuse(
                    key,
                    format!(
                        "{key}{} cannot contain null; use max_null_percentage or max_null_count to control nulls",
                        named(subject)
                    ),
                );
            }
            other => {
                return refuse(
                    key,
                    format!(
                        "{key}{} entries must be strings, finite numbers, or booleans, got {other}",
                        named(subject)
                    ),
                );
            }
        };
        allowed.insert_canonical(canonical);
    }
    Ok(allowed)
}

/// The entries of a mapping; a null has none.
fn entries<'v>(
    key: Key,
    value: &'v PolicyValue,
    expected: &str,
) -> Result<&'v [(PolicyKey, PolicyValue)], ErrorKind> {
    match value {
        PolicyValue::Null => Ok(&[]),
        PolicyValue::Map(entries) => Ok(entries),
        _ => refuse(key, format!("{key} must map {expected}, got {value}")),
    }
}

/// A rule that names its columns. The null rules read `"*"` as every column;
/// here it would only match a column of that name, so it is refused.
fn named_columns<T>(
    key: Key,
    value: &PolicyValue,
    expected: &str,
    columns: &str,
    read: impl Fn(Key, Option<&str>, &PolicyValue) -> Result<T, ErrorKind>,
) -> Result<Vec<(String, T)>, ErrorKind> {
    let entries = entries(key, value, &format!("column names to {expected}"))?;
    if entries.iter().any(|(name, _)| name.name == "*") {
        return refuse(key, format!("{key} names {columns}; it has no '*' form"));
    }
    entries
        .iter()
        .map(|(name, value)| {
            let limit = read(key, Some(&name.name), value)?;
            Ok((name.name.clone(), limit))
        })
        .collect()
}

/// [`named_columns`] for a rule that also refuses a column name that is not
/// text.
fn column_map<T>(
    key: Key,
    value: &PolicyValue,
    expected: &str,
    read: impl Fn(Key, Option<&str>, &PolicyValue) -> Result<T, ErrorKind>,
) -> Result<Vec<(String, T)>, ErrorKind> {
    if let PolicyValue::Map(entries) = value
        && let Some((name, _)) = entries.iter().find(|(name, _)| name.other.is_some())
    {
        return refuse(
            key,
            format!("{key} column names must be strings, got {name}"),
        );
    }
    named_columns(key, value, expected, "columns", read)
}

fn date_columns(key: Key, value: &PolicyValue) -> Result<Vec<(String, u32)>, ErrorKind> {
    named_columns(key, value, "days", "date columns", days)
}

/// Two Python keys can spell one column, `1` and `"1"`: the last one holds.
fn value_bounds(key: Key, value: &PolicyValue) -> Result<BTreeMap<String, f64>, ErrorKind> {
    named_columns(key, value, "finite numbers", "numeric columns", value_bound)
        .map(BTreeMap::from_iter)
}

/// Refuse a column whose minimum is above its maximum.
fn satisfiable(
    minimums: &BTreeMap<String, f64>,
    maximums: &BTreeMap<String, f64>,
) -> Result<(), ErrorKind> {
    for (column, min) in minimums {
        if let Some(max) = maximums.get(column)
            && min > max
        {
            return refuse(
                "value_bounds",
                format!(
                    "value bounds for `{column}` cannot be satisfied: min_value ({}) exceeds \
                     max_value ({})",
                    shown_float(*min),
                    shown_float(*max)
                ),
            );
        }
    }
    Ok(())
}

/// Limits per column, and under `None` the one for every other column: the
/// `"*"` entry, or a bare value in place of the map.
fn column_limits<T>(
    key: Key,
    value: &PolicyValue,
    read: impl Fn(Key, Option<&str>, &PolicyValue) -> Result<T, ErrorKind>,
) -> Result<Vec<(Option<String>, T)>, ErrorKind> {
    match value {
        PolicyValue::Null => Ok(Vec::new()),
        PolicyValue::Map(entries) => entries
            .iter()
            .map(|(name, value)| {
                let column = Some(name.name.clone()).filter(|name| name != "*");
                let limit = read(key, column.as_deref(), value)?;
                Ok((column, limit))
            })
            .collect(),
        bare => Ok(vec![(None, read(key, None, bare)?)]),
    }
}

fn dimension(key: Key, name: &PolicyKey) -> Result<QualityDimension, ErrorKind> {
    let dimensions = QualityDimension::all();
    if name.other.is_none()
        && let Some(dimension) = dimensions.iter().find(|d| d.to_string() == name.name)
    {
        return Ok(*dimension);
    }
    refuse(
        key,
        format!(
            "{key}: unknown quality dimension {name}. Valid: {}",
            listed(dimensions)
        ),
    )
}

fn dimension_limits(
    key: Key,
    code: &str,
    value: &PolicyValue,
) -> Result<Vec<(QualityDimension, f64)>, ErrorKind> {
    entries(key, value, "dimension names to percentages")?
        .iter()
        .map(|(name, limit)| {
            let dimension = dimension(key, name)?;
            let limit = percentage_of(key, code, Some(&dimension.to_string()), limit)?;
            Ok((dimension, limit))
        })
        .collect()
}

/// The items of a list; a null has none. A bare string is refused: it is one
/// name, and never a list of its characters.
fn list<'v>(key: Key, value: &'v PolicyValue, what: &str) -> Result<&'v [PolicyValue], ErrorKind> {
    match value {
        PolicyValue::Null => Ok(&[]),
        PolicyValue::List(items) => Ok(items),
        _ => refuse(key, format!("{key} must be a list of {what}, got {value}")),
    }
}

fn texts(items: &[PolicyValue]) -> Option<Vec<String>> {
    items
        .iter()
        .map(|item| match item {
            PolicyValue::Text(text) => Some(text.clone()),
            _ => None,
        })
        .collect()
}

fn names(key: Key, value: &PolicyValue, what: &str) -> Result<Vec<String>, ErrorKind> {
    match texts(list(key, value, what)?) {
        Some(names) => Ok(names),
        None => refuse(key, format!("{key} must be a list of {what}, got {value}")),
    }
}

/// The single columns and the column groups of `unique_columns`.
fn unique_requirements(
    key: Key,
    value: &PolicyValue,
) -> Result<(Vec<String>, Vec<Vec<String>>), ErrorKind> {
    const WHAT: &str = "column names or groups";
    let mut columns = Vec::new();
    let mut groups = Vec::new();
    for item in list(key, value, WHAT)? {
        match item {
            PolicyValue::Text(column) => columns.push(column.clone()),
            PolicyValue::List(items) => match texts(items) {
                Some(group)
                    if !group.is_empty()
                        && group.iter().collect::<BTreeSet<_>>().len() == group.len() =>
                {
                    groups.push(group);
                }
                _ => {
                    return refuse(
                        key,
                        format!(
                            "{key} groups must be nonempty sequences of distinct column names, \
                             got {item}"
                        ),
                    );
                }
            },
            _ => return refuse(key, format!("{key} must be a list of {WHAT}, got {value}")),
        }
    }
    Ok((columns, groups))
}

fn finding_codes(key: Key, value: &PolicyValue) -> Result<Vec<FindingCode>, ErrorKind> {
    // Sorted, so the code reported does not depend on the order given.
    let codes: BTreeSet<String> = names(key, value, "findings codes")?.into_iter().collect();
    codes
        .into_iter()
        .map(|name| {
            let known = FindingCode::ALL
                .into_iter()
                .find(|code| code.to_string() == name);
            match known {
                Some(code) => Ok(code),
                None => refuse(
                    key,
                    format!(
                        "{key}: unknown findings code {}. Valid: {}",
                        quoted(&name),
                        listed(FindingCode::ALL)
                    ),
                ),
            }
        })
        .collect()
}

fn flag(key: Key, value: &PolicyValue) -> Result<bool, ErrorKind> {
    match value {
        PolicyValue::Bool(flag) => Ok(*flag),
        _ => refuse(key, format!("{key} must be True or False, got {value}")),
    }
}

/// One of two words.
fn choice<T: Copy + fmt::Display>(
    key: Key,
    value: &PolicyValue,
    choices: [T; 2],
) -> Result<T, ErrorKind> {
    if let PolicyValue::Text(text) = value
        && let Some(choice) = choices.iter().find(|choice| choice.to_string() == *text)
    {
        return Ok(*choice);
    }
    let choices = listed(choices.map(|choice| quoted(&choice.to_string())));
    refuse(
        key,
        format!("{key} must be one of ({choices}), got {value}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(json: &str) -> String {
        PolicyDocument::from_json(json).unwrap_err().to_string()
    }

    /// `python/tests/test_policy_conversion.py` asserts the same spellings
    /// against Python's own `repr()`.
    #[test]
    fn numbers_are_shown_the_same_however_they_are_spelled() {
        for (json, shown) in [
            ("150", "150"),
            ("150.50", "150.5"),
            ("1.505e2", "150.5"),
            ("1e16", "1e+16"),
            ("-0.00001", "-1e-05"),
            ("1e400", "1e+400"),
            ("12.5e400", "1.25e+401"),
            ("-100.00000000000000000001", "-100.00000000000000000001"),
        ] {
            assert!(
                refused(&format!(r#"{{"min_quality_score": {json}}}"#))
                    .ends_with(&format!(", got {shown}")),
                "{json}: {}",
                refused(&format!(r#"{{"min_quality_score": {json}}}"#))
            );
        }
    }

    #[test]
    fn a_number_keeps_the_digits_a_bound_is_checked_on() {
        for refused_bound in [
            "9007199254740993",
            "9007199254740993.0",
            "0.12345678901234567891",
        ] {
            assert!(
                refused(&format!(r#"{{"max_value": {{"id": {refused_bound}}}}}"#))
                    .contains("shortest decimal form"),
                "{refused_bound}"
            );
        }
        for bound in ["9007199254740992", "0.10", "1e3", "-0", "-0.0"] {
            PolicyDocument::from_json(format!(r#"{{"max_value": {{"id": {bound}}}}}"#))
                .unwrap_or_else(|e| panic!("{bound}: {e}"));
        }
    }

    #[test]
    fn the_document_is_checked_before_its_rules() {
        let deep = format!("{}{}", "[".repeat(1_000_000), "]".repeat(1_000_000));
        for (json, expected) in [
            ("{", "policy document is not valid JSON: "),
            (
                r#"{"min_rows": NaN}"#,
                "policy document is not valid JSON: ",
            ),
            (
                r#"{"min_rows": 1} x"#,
                "policy document is not valid JSON: ",
            ),
            (deep.as_str(), "policy document is nested too deeply: "),
            ("[]", "policy document must contain a JSON object"),
            (
                r#"{"b": 1, "a": 2, "min_rows": -1}"#,
                "policy document has unknown policy keys: a, b",
            ),
            (
                r#"{"typo": 1, "unique_keys": [["a", "b"]], "max-null-count": {}}"#,
                "policy document has unknown policy keys: max-null-count (use max_null_count), \
                 typo, unique_keys (use unique_columns, with [[\"a\", \"b\"]] for a key of \
                 several columns)",
            ),
            (
                r#"{"min_rows": 1, "min_rows": 2}"#,
                "policy document: duplicate policy key: 'min_rows'",
            ),
            (
                r#"{"max_null_count": {"id": 0, "\u0069d": 9}}"#,
                "policy document: duplicate policy key: 'id'",
            ),
        ] {
            let error = PolicyDocument::from_json(json).unwrap_err();
            assert!(error.to_string().starts_with(expected), "{error}");
            assert_eq!(error.key(), None);
        }
        let utf16 = PolicyDocument::from_json([0xff, 0xfe, b'{', 0]).unwrap_err();
        assert!(utf16.to_string().contains(" is not UTF-8: "), "{utf16}");
    }

    #[test]
    fn a_whole_float_that_prints_as_another_integer_shows_its_digits() {
        assert_eq!(
            refused(r#"{"max_value": {"id": 1.152921504606847e18}}"#),
            "max_value threshold for `id` is 1152921504606846976, which the gate compares as \
             its shortest decimal form 1.152921504606847e+18; give a bound with fewer digits"
        );
    }

    /// Both spellings are the same float, so neither can be asked for again.
    #[test]
    fn a_bound_with_fewer_digits_is_taken() {
        let error = refused(r#"{"max_value": {"id": 1152921504606846976}}"#);
        assert!(
            error.ends_with("; give a bound with fewer digits"),
            "{error}"
        );
        PolicyDocument::from_json(r#"{"max_value": {"id": 1.1529215046e18}}"#).unwrap();
    }

    #[test]
    fn an_exponent_past_every_number_is_refused() {
        for number in [
            "0e1000000",
            "1e-1000000000000000000",
            "1E+99999999999999999999",
        ] {
            assert_eq!(
                refused(&format!(r#"{{"min_quality_score": {number}}}"#)),
                format!("policy document is not valid JSON: number out of range: {number}")
            );
        }
        PolicyDocument::from_json(r#"{"min_quality_score": 0e999999}"#).unwrap();
    }

    #[test]
    fn a_byte_order_mark_is_skipped() {
        PolicyDocument::from_json("\u{feff}{\"min_rows\": 1}").expect("the mark is no content");
    }

    #[test]
    fn the_run_options_are_handed_to_the_caller() {
        let document = PolicyDocument::from_json(
            r#"{"max_row_count_drop": 5, "allow_missing_baseline": true, "promote": "next.json"}"#,
        )
        .unwrap();
        assert!(document.allow_missing_baseline());
        assert!(!document.needs_baseline());
        assert_eq!(document.promote(), Some(Path::new("next.json")));

        let strict = PolicyDocument::from_json(r#"{"max_row_count_drop": 5}"#).unwrap();
        assert!(strict.needs_baseline());
        assert_eq!(strict.promote(), None);
    }

    #[test]
    fn a_file_that_states_nothing_is_refused() {
        for json in ["{}", r#"{"scope": "observed", "max_null_count": {}}"#] {
            assert_eq!(refused(json), PolicyError::NoRequirements.to_string());
        }
    }
}
