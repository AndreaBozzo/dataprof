use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::classification::{DataType, TypeHomogeneity};
use crate::pattern::Pattern;

/// A single plausible date reading shared by every numeric value (#815).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum NumericDateForm {
    CompactDate,
    EpochSeconds,
    EpochMilliseconds,
    EpochMicroseconds,
    EpochNanoseconds,
}

impl NumericDateForm {
    /// Untyped input can infer float from integers mixed with a few words.
    /// The same values in a declared text column stay string (#1551).
    pub fn applies_to(data_type: &DataType, forms: Option<TypeHomogeneity>) -> bool {
        matches!(data_type, DataType::String | DataType::Integer)
            || (*data_type == DataType::Float
                && forms.is_some_and(|f| f.numeric < f.classified_count()))
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::CompactDate => "compact_date",
            Self::EpochSeconds => "epoch_seconds",
            Self::EpochMilliseconds => "epoch_milliseconds",
            Self::EpochMicroseconds => "epoch_microseconds",
            Self::EpochNanoseconds => "epoch_nanoseconds",
        }
    }
}

/// Inclusive minimum and maximum, at least one of which must be present.
pub type ValueBounds = (Option<f64>, Option<f64>);

/// Counts among the numeric values examined for this column's extremes.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ColumnValueBounds {
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub below_min: usize,
    pub above_max: usize,
}

impl ColumnValueBounds {
    /// The counts of values outside `bounds`.
    pub fn new((min, max): ValueBounds, below_min: usize, above_max: usize) -> Self {
        Self {
            min,
            max,
            below_min,
            above_max,
        }
    }
}

/// Profiling statistics for a single column.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ColumnProfile {
    pub name: String,
    pub data_type: DataType,
    pub null_count: usize,
    pub total_count: usize,
    /// Order-independent fingerprint of all column values, including nulls.
    /// Absent when the values are unavailable or the read was incomplete.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::serde_helpers::deserialize_column_fingerprint"
    )]
    #[schemars(
        with = "String",
        regex(pattern = "^[0-9a-f]{32}$"),
        length(min = 32, max = 32)
    )]
    pub fingerprint: Option<String>,
    pub unique_count: Option<usize>,
    /// Whether `unique_count` is an approximate (HyperLogLog) estimate rather
    /// than an exact distinct count.
    ///
    /// `None` when `unique_count` is `None` (never computed); `Some(false)` for
    /// an exact count; `Some(true)` once the cardinality estimator has spilled
    /// to its HLL sketch (~1% relative error). Consumers running key or
    /// high-cardinality/uniqueness gates must treat `Some(true)` as "do not rely
    /// on this as an exact integer" -- an exact-looking count with no provenance
    /// is unsafe for those checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unique_count_is_approximate: Option<bool>,
    /// A distinct count the column is certain to reach when `unique_count` is
    /// an estimate: the distinct values the exact set held when it was
    /// dropped. `None` when no floor was recorded, which includes every exact
    /// count (the count is its own floor) and every report read back from a
    /// document.
    ///
    /// Not serialized: it exists so quality bounds computed during the run can
    /// bound a key column's uniqueness with certainty (#819). A saved report
    /// keeps the bounds themselves.
    #[serde(skip)]
    #[schemars(skip)]
    pub unique_count_lower_bound: Option<usize>,
    /// Non-null values that failed the column type's raw validity predicate:
    /// non-finite or malformed numbers on numeric columns, and values that do
    /// not parse directly as calendar dates on date columns. The date predicate
    /// intentionally does not trim surrounding whitespace; descriptive date
    /// statistics may normalize whitespace independently.
    ///
    /// For numeric columns, `mean`/`std_dev` cover
    /// `total_count - null_count - invalid_count` values. For date columns,
    /// this count audits the strict raw-value quality predicate. `None` means
    /// the check did not run (another column type, or statistics skipped) —
    /// never "no invalid values", which is `Some(0)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invalid_count: Option<usize>,
    /// How the column's non-null values distribute across lexical classes.
    ///
    /// `data_type` cannot answer "did this column have a dominant form?": a
    /// column of names and a column that is 60% numbers are both `String`, and
    /// `invalid_count` is absent on string columns by contract. This carries the
    /// evidence, so a consumer can tell a textual column from one that defeated
    /// type inference.
    ///
    /// Counted over every non-null value read, on every engine, when the
    /// report records `metric_semantics.value_facts` (#788). A report written
    /// before that counted the values the profiler retained, the engine's
    /// bounded reservoir sample on a large source; there `classified_count()`
    /// short of `total_count - null_count` says the shares were sampled.
    ///
    /// `None` means the classification did not run, never "one uniform class":
    /// a column that was classified and had nothing to classify (all-null, or
    /// zero rows) is `Some` with every count zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub type_homogeneity: Option<TypeHomogeneity>,
    /// Of the values `type_homogeneity` counted as `text`, how many are
    /// numbers written with a decimal comma or with digit-group separators:
    /// `10,50`, `1.234,56`, `1,234.56`, `1'234.56`, `1 234,56` (#433).
    ///
    /// dataprof does not parse these as numbers, so they are in no numeric
    /// statistic: a column of them is typed `string`, and a numeric column
    /// counts them in `invalid_count`. The count does not say which
    /// convention they follow; `1,234` is a thousand in one and a fraction in
    /// another.
    ///
    /// Counted over the same values as `type_homogeneity`, and present
    /// whenever it is. `None` means the count did not run, including a report
    /// written before dataprof recorded it; `Some(0)` means none were found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locale_number_count: Option<usize>,
    /// Of the values `type_homogeneity` counted as `numeric`, how many keep a
    /// leading zero: `007`, a postal code `08001` (#788).
    ///
    /// At least 1% of them makes the column digit codes, typed `string` with
    /// no mean (#814). Fewer are strays among quantities: the column stays
    /// numeric and reads each as the number it spells, so `007` counts as 7.
    ///
    /// Counted over the same values as `type_homogeneity`, and present
    /// whenever it is. `None` means the count did not run, including a report
    /// written before dataprof recorded it; `Some(0)` means none were found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_padded_count: Option<usize>,
    /// Of the values `type_homogeneity` counted as `numeric`, how many are
    /// written as one dot group: one to three digits, a dot and three digits,
    /// such as `27.977` (#433).
    ///
    /// They read as decimals, while in a locale that groups thousands with a
    /// dot `27.977` is twenty-seven thousand. When every numeric value of a
    /// `float` column has this form, the `ambiguous_dot_grouping` finding
    /// names the column, since its statistics may be a thousandth of the
    /// source's values. A column whose source declared a type other than text,
    /// such as an Arrow `double`, records `Some(0)`; a pandas `object` or
    /// `category` column declares none. A value read from a typed array, such
    /// as a pandas `object` column of floats, is never counted.
    ///
    /// Counted over the same values as `type_homogeneity`, and present
    /// whenever it is. `None` means the count did not run, including a report
    /// written before dataprof recorded it; `Some(0)` means none were found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dot_grouped_count: Option<usize>,
    /// Counts by lexical date format (0.17+). Empty when no dates were seen,
    /// absent when unrecorded. Native dates count under their rendered form.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_formats: Option<std::collections::BTreeMap<String, usize>>,
    /// A date came from a typed scalar, including in an undeclared Python column.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_native_dates: bool,
    /// Numeric values matching any compact or epoch form, including mixed forms.
    /// Counted on string, integer and mixed lexical float columns. Absent when unmeasured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numeric_date_count: Option<usize>,
    /// Shared candidate after excluding dense epoch runs. Absent without
    /// a single plausible reading, or when the count did not run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numeric_date_form: Option<NumericDateForm>,
    /// How many non-null values `patterns` were detected over (#1399): every
    /// value read, on every route, counted by the same scan as
    /// `type_homogeneity` (#1444).
    ///
    /// Short of `total_count - null_count`, the patterns describe a sample,
    /// and a pattern finding says nothing about the values outside it.
    /// Present whenever `patterns` is; `None` means detection did not run,
    /// including a report written before dataprof recorded the count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern_values_checked: Option<usize>,
    /// The type the source declared for the column, recorded as provenance
    /// (#906). `None` when the source declares none, which is every text
    /// input (CSV, JSON, JSONL), Python objects and SQLite, and on a report
    /// written before dataprof recorded it. See [`NativeType`] for the
    /// sources that declare one.
    ///
    /// `data_type` is what dataprof profiled the column as, and several
    /// declared types share one: an Arrow `decimal128(12, 2)` profiles as
    /// `Float` and a `timestamp[us, tz=UTC]` as `Date`. This keeps the
    /// declaration itself, so a reader can tell that a column kept its type.
    ///
    /// Provenance, not a metric: two input paths over the same logical data
    /// declare different types, or none, so it stays outside the
    /// serialized-value parity comparison.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_type: Option<NativeType>,
    /// Counts against the inclusive bounds requested for this column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_bounds: Option<ColumnValueBounds>,
    /// Bounded exact counts of canonical non-null values when the caller named
    /// this column in `value_counts` (#1067). Absent when not requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_counts: Option<ColumnValueCounts>,
    pub stats: ColumnStats,
    /// Detected patterns, or `None` when pattern detection did not run.
    ///
    /// `None` and `Some(vec![])` are not interchangeable: the former means the
    /// column was never scanned, the latter that it was scanned and nothing
    /// matched. Consumers that gate on sensitivity -- redaction, agent-facing
    /// output -- must treat `None` as "unknown", never as "no sensitive data".
    pub patterns: Option<Vec<Pattern>>,
}

impl ColumnProfile {
    /// Create a column profile with the given counts and no computed
    /// statistics, patterns, or optional provenance fields.
    pub fn new(
        name: impl Into<String>,
        data_type: DataType,
        total_count: usize,
        null_count: usize,
    ) -> Self {
        Self {
            name: name.into(),
            data_type,
            null_count,
            total_count,
            fingerprint: None,
            unique_count: None,
            unique_count_is_approximate: None,
            unique_count_lower_bound: None,
            invalid_count: None,
            type_homogeneity: None,
            locale_number_count: None,
            zero_padded_count: None,
            dot_grouped_count: None,
            date_formats: None,
            has_native_dates: false,
            numeric_date_count: None,
            numeric_date_form: None,
            pattern_values_checked: None,
            native_type: None,
            value_counts: None,
            value_bounds: None,
            stats: ColumnStats::None,
            patterns: None,
        }
    }

    /// Distinct values as a fraction of the column's non-null values (`0.0..=1.0`).
    ///
    /// Returns `None` when distinct values were not counted (`unique_count` is
    /// `None`) or when the column holds no non-null values (`total_count == 0`
    /// or every value is null): absence means nothing was measured, never 0.0.
    ///
    /// Uses `unique_count` directly whether it is exact or an HLL estimate
    /// (`unique_count_is_approximate == Some(true)`).
    pub fn uniqueness_ratio(&self) -> Option<f64> {
        let non_null = self.total_count.saturating_sub(self.null_count);
        if non_null == 0 {
            return None;
        }
        self.unique_count
            .map(|unique| unique as f64 / non_null as f64)
    }
}

/// A column type as the source declared it (#906).
///
/// `system` names the type system the declaration belongs to, and `name`
/// spells the type the way that system does:
///
/// - `arrow`: Arrow tables, record batches and streams, polars frames, ADBC
///   results and Parquet files. The name is the one pyarrow prints for the
///   type, such as `decimal128(12, 2)`, `timestamp[us, tz=UTC]` or
///   `dictionary<values=string, indices=int32, ordered=0>`. An extension type
///   is named as the extension (`extension<arrow.uuid>`), not its storage
///   type, and without the parameters pyarrow adds to a parameterized one.
///   A Parquet column
///   carries the Arrow type its reader produced from the file's schema, which
///   keeps the Arrow schema the writer stored with the file.
/// - `pandas`: pandas DataFrames. The name is the column's dtype as pandas
///   prints it (`int64`, `object`, `datetime64[ns, UTC]`, `Int64`). An
///   `object` column declares no type for its values; pyarrow infers one from
///   them, which is why the pandas dtype is recorded rather than the Arrow
///   type the profiler read.
/// - `postgresql` and `mysql`: the database connectors. The name is the
///   server's type name as the driver reports it (`NUMERIC`, `INT4`,
///   `TIMESTAMPTZ`, `DECIMAL`, `BIGINT UNSIGNED`).
///
/// Both are strings so that a report from a later release, which may record
/// a system this build does not know, still loads. Build one with
/// [`NativeType::new`]: the struct is `non_exhaustive`, as the rest of the
/// report model is to become before 1.0 (#1162).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct NativeType {
    pub system: String,
    pub name: String,
}

impl NativeType {
    /// The type system of Arrow and the readers built on it.
    pub const ARROW: &'static str = "arrow";
    /// pandas dtypes.
    pub const PANDAS: &'static str = "pandas";
    /// PostgreSQL type names.
    pub const POSTGRESQL: &'static str = "postgresql";
    /// MySQL type names.
    pub const MYSQL: &'static str = "mysql";

    pub fn new(system: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            system: system.into(),
            name: name.into(),
        }
    }

    /// Whether this declares a decimal, a type whose values no float wrote,
    /// so they are read as decimals and kept exact (#1268): an Arrow
    /// `decimal32` to `decimal256`, a pandas column of one
    /// (`decimal128(12, 2)[pyarrow]`), PostgreSQL `NUMERIC` and MySQL
    /// `DECIMAL`.
    ///
    /// A pandas `object` column declares no type, though pyarrow may read its
    /// `Decimal` values into a decimal; nor does an Arrow extension type over
    /// decimal storage, which is named as the extension.
    pub fn declares_decimal(&self) -> bool {
        let arrow_decimal = |name: &str| {
            ["decimal32(", "decimal64(", "decimal128(", "decimal256("]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        };
        match self.system.as_str() {
            Self::ARROW => arrow_decimal(&self.name),
            Self::PANDAS => self
                .name
                .strip_suffix("[pyarrow]")
                .is_some_and(arrow_decimal),
            Self::POSTGRESQL => self.name == "NUMERIC",
            Self::MYSQL => self.name == "DECIMAL",
            _ => false,
        }
    }

    /// Whether this declares a date or a timestamp, a type every value of
    /// the column holds whichever part of it was read (#1333): an Arrow
    /// `date32`, `date64` or `timestamp`, a pandas `datetime64` column or an
    /// Arrow-backed one of those, PostgreSQL `DATE`, `TIMESTAMP` and
    /// `TIMESTAMPTZ`, and MySQL `DATE`, `DATETIME` and `TIMESTAMP`.
    ///
    /// A text column holding dates declares none, so the values a partial
    /// read missed may still type it as text; so does a pandas `object`
    /// column of `datetime` values, and an extension type over date storage.
    pub fn declares_date(&self) -> bool {
        let arrow_date = |name: &str| {
            name == "date32[day]" || name == "date64[ms]" || name.starts_with("timestamp[")
        };
        match self.system.as_str() {
            Self::ARROW => arrow_date(&self.name),
            Self::PANDAS => {
                self.name.starts_with("datetime64[")
                    || self.name.strip_suffix("[pyarrow]").is_some_and(arrow_date)
            }
            Self::POSTGRESQL => matches!(self.name.as_str(), "DATE" | "TIMESTAMP" | "TIMESTAMPTZ"),
            Self::MYSQL => matches!(self.name.as_str(), "DATE" | "DATETIME" | "TIMESTAMP"),
            _ => false,
        }
    }

    /// Whether this declares a text type: an Arrow `string`, `large_string`
    /// or `string_view`, plain or under a dictionary or run-end encoding, a
    /// pandas `str` or `string` column, PostgreSQL `TEXT`, `VARCHAR`, `CHAR`
    /// and `NAME`, and MySQL `VARCHAR`, `CHAR` and the `TEXT` family.
    ///
    /// The profiler types such a column numeric only when every value is a
    /// number (#1551). A pandas `object` or `category` column and an Arrow
    /// extension type name no value type, so they declare none.
    pub fn declares_text(&self) -> bool {
        let arrow_text = |name: &str| {
            matches!(
                Self::arrow_value_type(name),
                "string" | "large_string" | "string_view"
            )
        };
        match self.system.as_str() {
            Self::ARROW => arrow_text(&self.name),
            Self::PANDAS => {
                matches!(self.name.as_str(), "str" | "string")
                    || self.name.starts_with("string[")
                    || self.name.strip_suffix("[pyarrow]").is_some_and(arrow_text)
            }
            Self::POSTGRESQL => {
                matches!(self.name.as_str(), "TEXT" | "VARCHAR" | "CHAR" | "NAME")
            }
            Self::MYSQL => matches!(
                self.name.as_str(),
                "VARCHAR" | "CHAR" | "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT"
            ),
            _ => false,
        }
    }

    /// The value type an Arrow type name declares, without its physical
    /// encodings (`dictionary`, `run_end_encoded`), mirroring
    /// `logical_arrow_type`.
    fn arrow_value_type(mut name: &str) -> &str {
        for _ in 0..8 {
            if let Some(inner) = name
                .strip_prefix("dictionary<values=")
                .and_then(|s| s.strip_suffix('>'))
                .and_then(|s| s.rsplit_once(", indices="))
                .map(|(values, _)| values)
            {
                name = inner;
                continue;
            }
            if let Some(inner) = name
                .strip_prefix("run_end_encoded<run_ends: ")
                .and_then(|s| s.strip_suffix('>'))
                .and_then(|s| s.split_once(", values: "))
                .map(|(_, values)| values)
            {
                name = inner;
                continue;
            }
            break;
        }
        name
    }

    /// Whether this declares a column type that the profiler maps directly from
    /// the schema without re-inferring from values (#1025).
    ///
    /// A text-typed column (Arrow `string`, `large_string`, `string_view`,
    /// pandas `object` or `string`, database `TEXT` or `VARCHAR`) is re-inferred
    /// from the values read, so unread rows in a partial scan may change its
    /// inferred type. A schema-typed non-text column (such as Arrow `int64`,
    /// `decimal128(12, 2)`, `timestamp[us, tz=UTC]`, `bool`, `list<...>`,
    /// `binary`, or a dictionary or run-end encoding over one of those) keeps
    /// its profiled type regardless of which rows were read.
    ///
    /// Extension types (`extension<...>`) and pandas `category` return `false`
    /// because the declaration does not name the underlying value type.
    /// Database `NUMERIC` and `DECIMAL`, and MySQL `BIGINT UNSIGNED`, return
    /// `false` because database columns arrive as text and their inferred type
    /// can shift between `integer` and `float` depending on the values read.
    pub fn declares_fixed_type(&self) -> bool {
        fn arrow_fixed(name: &str) -> bool {
            let name = NativeType::arrow_value_type(name);
            matches!(
                name,
                "bool"
                    | "int8"
                    | "int16"
                    | "int32"
                    | "int64"
                    | "uint8"
                    | "uint16"
                    | "uint32"
                    | "uint64"
                    | "halffloat"
                    | "float"
                    | "double"
                    | "date32[day]"
                    | "date64[ms]"
                    | "binary"
                    | "large_binary"
                    | "binary_view"
            ) || [
                "timestamp[",
                "duration[",
                "decimal32(",
                "decimal64(",
                "decimal128(",
                "decimal256(",
                "fixed_size_binary[",
                "list<",
                "large_list<",
                "list_view<",
                "large_list_view<",
                "fixed_size_list<",
                "struct<",
                "map<",
            ]
            .iter()
            .any(|prefix| name.starts_with(prefix))
        }

        match self.system.as_str() {
            Self::ARROW => arrow_fixed(&self.name),
            Self::PANDAS => {
                matches!(
                    self.name.as_str(),
                    "bool"
                        | "boolean"
                        | "int8"
                        | "int16"
                        | "int32"
                        | "int64"
                        | "uint8"
                        | "uint16"
                        | "uint32"
                        | "uint64"
                        | "Int8"
                        | "Int16"
                        | "Int32"
                        | "Int64"
                        | "UInt8"
                        | "UInt16"
                        | "UInt32"
                        | "UInt64"
                        | "float16"
                        | "float32"
                        | "float64"
                        | "Float32"
                        | "Float64"
                ) || self.name.starts_with("datetime64[")
                    || self.name.starts_with("timedelta64[")
                    || self.name.strip_suffix("[pyarrow]").is_some_and(arrow_fixed)
            }
            Self::POSTGRESQL => matches!(
                self.name.as_str(),
                "INT2"
                    | "INT4"
                    | "INT8"
                    | "FLOAT4"
                    | "FLOAT8"
                    | "BOOL"
                    | "DATE"
                    | "TIMESTAMP"
                    | "TIMESTAMPTZ"
            ),
            Self::MYSQL => matches!(
                self.name.as_str(),
                "TINYINT"
                    | "SMALLINT"
                    | "MEDIUMINT"
                    | "INT"
                    | "BIGINT"
                    | "TINYINT UNSIGNED"
                    | "SMALLINT UNSIGNED"
                    | "MEDIUMINT UNSIGNED"
                    | "INT UNSIGNED"
                    | "FLOAT"
                    | "DOUBLE"
                    | "BOOLEAN"
                    | "DATE"
                    | "DATETIME"
                    | "TIMESTAMP"
            ),
            _ => false,
        }
    }
}

/// Quartile statistics for numeric distributions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct Quartiles {
    pub q1: f64,
    pub q2: f64,
    pub q3: f64,
    /// `q3 - q1`, or `None` when that difference exceeds the finite `f64`
    /// range; the quartiles themselves are still reported. Equal quartiles
    /// give `Some(0.0)`, so `None` never means "no spread".
    #[serde(deserialize_with = "crate::serde_helpers::required_nullable")]
    pub iqr: Option<f64>,
}

impl Quartiles {
    /// Create quartile statistics.
    pub fn new(q1: f64, q2: f64, q3: f64, iqr: Option<f64>) -> Self {
        Self { q1, q2, q3, iqr }
    }
}

/// The order statistics of an integer or decimal column, exactly, as
/// canonical decimal strings: no exponent, no trailing zeros in a fraction,
/// `-` for a negative value (#1038). An integer past 2^53 or a decimal with
/// more digits than `f64` keeps is rounded in the `f64` fields beside these.
///
/// Present on every integer column and every decimal-typed column, absent on
/// a float column. Each field covers what the `f64` field of the same name
/// covers: `min` and `max` every value, the others the same sample, and each
/// is present exactly when that field is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ExactNumericStats {
    pub min: String,
    pub max: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub median: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub q1: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub q2: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub q3: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
}

impl ExactNumericStats {
    /// Create exact order statistics with the given minimum and maximum and no
    /// optional sample order statistics.
    pub fn new(min: impl Into<String>, max: impl Into<String>) -> Self {
        Self {
            min: min.into(),
            max: max.into(),
            median: None,
            q1: None,
            q2: None,
            q3: None,
            mode: None,
        }
    }
}

/// One distinct non-null canonical value and its row count in a column (#1067).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct ValueCountItem {
    pub value: String,
    pub count: usize,
}

impl ValueCountItem {
    /// Create a value count entry.
    pub fn new(value: impl Into<String>, count: usize) -> Self {
        Self {
            value: value.into(),
            count,
        }
    }
}

/// Bounded exact value counts for a caller-named column (#1067).
///
/// Values use the canonical cell encoding shared with `unique_keys`, so CSV
/// text and typed Arrow columns agree. Ordered by `count` descending, then by
/// `value`. Nulls are not listed (`null_count` holds them under the report's
/// null vocabulary). Because equivalent canonical spellings collapse (`1`,
/// `1.0`, `1e0`), the number of listed values can be fewer than `unique_count`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ColumnValueCounts {
    /// Every distinct non-null value of the rows read is listed.
    #[non_exhaustive]
    Complete {
        limit: usize,
        values: Vec<ValueCountItem>,
        /// The day/month order the column's slash dates were read in; absent
        /// when it holds none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slash_date_order: Option<SlashDateOrder>,
    },
    /// More than `limit` distinct non-null values were seen; no values are retained.
    #[non_exhaustive]
    Exceeded {
        limit: usize,
        /// Present only when reading the column's ambiguous slash dates in the
        /// other day/month order stays within `limit`: the order this count used.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slash_date_order: Option<SlashDateOrder>,
    },
    /// A sensitive pattern matched the held values; no values are retained and
    /// `reason` names the pattern.
    #[non_exhaustive]
    Withheld { limit: usize, reason: String },
}

impl ColumnValueCounts {
    /// Create a complete value-counts record.
    pub fn complete(
        limit: usize,
        values: Vec<ValueCountItem>,
        slash_date_order: Option<SlashDateOrder>,
    ) -> Self {
        Self::Complete {
            limit,
            values,
            slash_date_order,
        }
    }

    /// Create an exceeded value-counts record.
    pub fn exceeded(limit: usize) -> Self {
        Self::Exceeded {
            limit,
            slash_date_order: None,
        }
    }

    /// Create an exceeded record whose other day/month reading did not exceed.
    pub fn exceeded_in_order(limit: usize, slash_date_order: Option<SlashDateOrder>) -> Self {
        Self::Exceeded {
            limit,
            slash_date_order,
        }
    }

    /// Create a withheld value-counts record.
    pub fn withheld(limit: usize, reason: impl Into<String>) -> Self {
        Self::Withheld {
            limit,
            reason: reason.into(),
        }
    }

    /// The configured cap for this column.
    pub fn limit(&self) -> usize {
        match self {
            Self::Complete { limit, .. }
            | Self::Exceeded { limit, .. }
            | Self::Withheld { limit, .. } => *limit,
        }
    }

    /// The serialized state name (`"complete"`, `"exceeded"`, or `"withheld"`).
    pub fn state_name(&self) -> &'static str {
        match self {
            Self::Complete { .. } => "complete",
            Self::Exceeded { .. } => "exceeded",
            Self::Withheld { .. } => "withheld",
        }
    }
}

/// Grouping settings recorded under `analysis_settings.group_by` (#1154).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct GroupBySettings {
    pub columns: Vec<String>,
    pub limit: usize,
}

impl GroupBySettings {
    /// Create grouping settings for `columns` with cap `limit`.
    pub fn new(columns: Vec<String>, limit: usize) -> Self {
        Self { columns, limit }
    }

    /// Build from [`crate::AnalysisOptions`] when `group_by` is configured.
    pub fn from_options(options: &crate::AnalysisOptions) -> Option<Self> {
        options.group_by().map(|column| Self {
            columns: vec![column.to_owned()],
            limit: options.group_limit(),
        })
    }
}

/// One group inside a grouped profile (#1154).
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct GroupProfile {
    /// Canonical key values, one per column in [`ProfileGroups::columns`]
    /// (`None` for a null cell in that column).
    pub key: Vec<Option<String>>,
    /// Number of profiled rows in this group.
    pub rows: usize,
    /// Per-column profiles computed over this group's rows.
    pub column_profiles: Vec<ColumnProfile>,
}

impl GroupProfile {
    /// Create a group profile entry.
    pub fn new(key: Vec<Option<String>>, rows: usize, column_profiles: Vec<ColumnProfile>) -> Self {
        Self {
            key,
            rows,
            column_profiles,
        }
    }
}

/// Grouped profile block on a `ProfileReport` (#1154).
///
/// Groups rows by the canonical cell encoding of the caller-named column.
/// Rows with a null in the grouping column form their own group (`key: [null]`)
/// and count towards `limit`. Items are ordered by key (non-null keys in
/// lexicographic order, null last) so row order does not change the report.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ProfileGroups {
    /// Every distinct group of the rows read is listed, ordered by key.
    #[non_exhaustive]
    Complete {
        columns: Vec<String>,
        limit: usize,
        items: Vec<GroupProfile>,
        /// The day/month order the grouping column's slash dates were read in;
        /// absent when it holds none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slash_date_order: Option<SlashDateOrder>,
    },
    /// More than `limit` distinct groups were seen; no groups are retained.
    #[non_exhaustive]
    Exceeded {
        columns: Vec<String>,
        limit: usize,
        /// Present only when reading the grouping column's ambiguous slash
        /// dates in the other day/month order stays within `limit`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slash_date_order: Option<SlashDateOrder>,
    },
    /// A sensitive pattern matched the grouping column; no groups are retained
    /// and `reason` names the pattern.
    #[non_exhaustive]
    Withheld {
        columns: Vec<String>,
        limit: usize,
        reason: String,
    },
}

/// Read by hand: a derived tagged enum buffers its fields, and a buffered map
/// no longer reads its keys as numbers, which the month, year and hour counts
/// of a group's date columns need.
impl<'de> Deserialize<'de> for ProfileGroups {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum State {
            Complete,
            Exceeded,
            Withheld,
        }
        #[derive(Deserialize)]
        struct Fields {
            state: State,
            columns: Vec<String>,
            limit: usize,
            items: Option<Vec<GroupProfile>>,
            slash_date_order: Option<SlashDateOrder>,
            reason: Option<String>,
        }
        let fields = Fields::deserialize(deserializer)?;
        let missing = serde::de::Error::missing_field;
        Ok(match fields.state {
            State::Complete => Self::Complete {
                columns: fields.columns,
                limit: fields.limit,
                items: fields.items.ok_or_else(|| missing("items"))?,
                slash_date_order: fields.slash_date_order,
            },
            State::Exceeded => Self::Exceeded {
                columns: fields.columns,
                limit: fields.limit,
                slash_date_order: fields.slash_date_order,
            },
            State::Withheld => Self::Withheld {
                columns: fields.columns,
                limit: fields.limit,
                reason: fields.reason.ok_or_else(|| missing("reason"))?,
            },
        })
    }
}

impl ProfileGroups {
    /// Create a complete grouped-profile block.
    pub fn complete(
        columns: Vec<String>,
        limit: usize,
        items: Vec<GroupProfile>,
        slash_date_order: Option<SlashDateOrder>,
    ) -> Self {
        Self::Complete {
            columns,
            limit,
            items,
            slash_date_order,
        }
    }

    /// Create an exceeded grouped-profile block.
    pub fn exceeded(
        columns: Vec<String>,
        limit: usize,
        slash_date_order: Option<SlashDateOrder>,
    ) -> Self {
        Self::Exceeded {
            columns,
            limit,
            slash_date_order,
        }
    }

    /// Create a withheld grouped-profile block.
    pub fn withheld(columns: Vec<String>, limit: usize, reason: impl Into<String>) -> Self {
        Self::Withheld {
            columns,
            limit,
            reason: reason.into(),
        }
    }

    /// The grouping columns.
    pub fn columns(&self) -> &[String] {
        match self {
            Self::Complete { columns, .. }
            | Self::Exceeded { columns, .. }
            | Self::Withheld { columns, .. } => columns,
        }
    }

    /// The configured group cap.
    pub fn limit(&self) -> usize {
        match self {
            Self::Complete { limit, .. }
            | Self::Exceeded { limit, .. }
            | Self::Withheld { limit, .. } => *limit,
        }
    }

    /// The serialized state name (`"complete"`, `"exceeded"`, or `"withheld"`).
    pub fn state_name(&self) -> &'static str {
        match self {
            Self::Complete { .. } => "complete",
            Self::Exceeded { .. } => "exceeded",
            Self::Withheld { .. } => "withheld",
        }
    }
}

/// A value and its frequency count within a column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct FrequencyItem {
    pub value: String,
    pub count: usize,
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub percentage: f64,
}

impl FrequencyItem {
    /// Create a frequency item.
    pub fn new(value: impl Into<String>, count: usize, percentage: f64) -> Self {
        Self {
            value: value.into(),
            count,
            percentage,
        }
    }
}

/// How a report's moment statistics (`mean`, `std_dev`, `variance`,
/// `skewness`, `kurtosis`) are rounded when serialized, as recorded in its
/// metric semantics.
///
/// Only the current rule has a value. Through 0.13 they kept 4 decimal places
/// at any magnitude, and those releases recorded no definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StatisticRounding {
    /// 4 decimal places and at most 12 significant digits, so a value past
    /// 1e8 drops the digits where accumulation order drifts (#1178).
    FourDecimalsTwelveSignificant,
}

/// The estimator behind `skewness` and `kurtosis`, as recorded in a report's
/// metric semantics.
///
/// Only the current estimator has a value. Through 0.12 both divided
/// population moments by the sample standard deviation, a form matching
/// neither the population nor the adjusted estimators, and those releases
/// recorded no definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ShapeMomentEstimator {
    /// Adjusted Fisher-Pearson sample skewness from three values and adjusted
    /// Fisher sample excess kurtosis from four, as pandas computes them.
    AdjustedSample,
}

/// Statistics for numeric (integer or float) columns.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct NumericStats {
    // min/max/median/mode are data values, not summary percentages: they are
    // rounded at the statistics precision so a column whose values carry more
    // than two decimals is not reported with a min it never contained.
    #[serde(serialize_with = "crate::serde_helpers::round_4")]
    pub min: f64,
    #[serde(serialize_with = "crate::serde_helpers::round_4")]
    pub max: f64,
    #[serde(serialize_with = "crate::serde_helpers::round_statistic")]
    pub mean: f64,
    /// `None` when the spread of the values exceeds the finite `f64` range.
    /// A constant column is `Some(0.0)`, so `None` never means "no spread".
    #[serde(
        serialize_with = "crate::serde_helpers::round_statistic_opt",
        deserialize_with = "crate::serde_helpers::required_nullable"
    )]
    pub std_dev: Option<f64>,
    /// `None` when the spread of the values exceeds the finite `f64` range.
    /// A constant column is `Some(0.0)`, so `None` never means "no spread".
    #[serde(
        serialize_with = "crate::serde_helpers::round_statistic_opt",
        deserialize_with = "crate::serde_helpers::required_nullable"
    )]
    pub variance: Option<f64>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::serde_helpers::round_4_opt"
    )]
    pub median: Option<f64>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::serde_helpers::quartiles::serialize"
    )]
    pub quartiles: Option<Quartiles>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::serde_helpers::round_4_opt"
    )]
    pub mode: Option<f64>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::serde_helpers::round_2_opt"
    )]
    pub coefficient_of_variation: Option<f64>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::serde_helpers::round_statistic_opt"
    )]
    pub skewness: Option<f64>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::serde_helpers::round_statistic_opt"
    )]
    pub kurtosis: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_approximate: Option<bool>,
    /// Number of values flagged as IQR-based outliers in this column.
    ///
    /// Uses the same Tukey-style detection (Q1 − k·IQR, Q3 + k·IQR with
    /// k = 1.5 by default) that feeds the global `accuracy.outlier_ratio`.
    /// `None` when outlier detection didn't run (sample below the configured
    /// minimum or non-numeric column).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outlier_count: Option<usize>,
    /// The order statistics exactly, on an integer or decimal column; `None`
    /// on a float column, whose values are not held exactly. See
    /// [`ExactNumericStats`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact: Option<ExactNumericStats>,
}

impl NumericStats {
    pub fn empty() -> Self {
        Self {
            min: 0.0,
            max: 0.0,
            mean: 0.0,
            std_dev: Some(0.0),
            variance: Some(0.0),
            median: None,
            quartiles: None,
            mode: None,
            coefficient_of_variation: None,
            skewness: None,
            kurtosis: None,
            is_approximate: None,
            outlier_count: None,
            exact: None,
        }
    }
}

/// Statistics for text/string columns.
///
/// Every length here is a count of Unicode scalar values, not UTF-8 bytes and
/// not grapheme clusters. ASCII text is unaffected by that distinction; a
/// combining sequence counts each scalar, so the decomposed and precomposed
/// spellings of the same word report different lengths. The `text_units` module
/// carries the reasoning.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct TextStats {
    /// Shortest value, in Unicode scalar values.
    pub min_length: usize,
    /// Longest value, in Unicode scalar values.
    pub max_length: usize,
    /// Mean length in Unicode scalar values. A mean, so it rounds at the
    /// statistics precision rather than the percentage one.
    #[serde(serialize_with = "crate::serde_helpers::round_4")]
    pub avg_length: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub most_frequent: Option<Vec<FrequencyItem>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub least_frequent: Option<Vec<FrequencyItem>>,
}

impl TextStats {
    pub fn empty() -> Self {
        Self {
            min_length: 0,
            max_length: 0,
            avg_length: 0.0,
            most_frequent: None,
            least_frequent: None,
        }
    }

    pub fn from_lengths(min_length: usize, max_length: usize, avg_length: f64) -> Self {
        Self {
            min_length: if min_length == usize::MAX {
                0
            } else {
                min_length
            },
            max_length,
            avg_length,
            most_frequent: None,
            least_frequent: None,
        }
    }
}

/// Statistics for date/datetime columns.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct DateTimeStats {
    pub min_datetime: String,
    pub max_datetime: String,
    #[serde(serialize_with = "crate::serde_helpers::round_2")]
    pub duration_days: f64,
    pub year_distribution: HashMap<i32, usize>,
    pub month_distribution: HashMap<u32, usize>,
    pub day_of_week_distribution: HashMap<String, usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hour_distribution: Option<HashMap<u32, usize>>,
    /// How the column's `NN/NN/YYYY` values were read (#811).
    ///
    /// Decided once per column from its own values, so `01/02/2024` is read
    /// the same way as the `12/31/2024` beside it. `None` when the column
    /// holds no slash dates, or the report predates the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slash_date_order: Option<SlashDateOrder>,
    /// The longest stretch between two consecutive distinct days of the
    /// column (#1300), over every value read.
    ///
    /// A daily file that lost a period from the middle of its range keeps its
    /// newest date and most of its rows, and shows here: the gap grows from 1
    /// to the length of the hole. `None` when no value parsed as a date, the
    /// column's dates span more than 10,000 distinct years (the profiler
    /// stops tracking days past that), or the report predates the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub largest_gap: Option<DateGap>,
}

/// How many distinct years a date column may span before the profiler stops
/// tracking its distinct days, and reports no [`DateTimeStats::largest_gap`].
///
/// The days are kept as one 48-byte bitmap per year, about 60 bytes with its
/// key and tree overhead, so one set at the limit holds about 0.6 MB. The
/// limit applies to each set: a column keeps one for the values whose reading
/// is settled and one for each reading of its ambiguous slash dates, so a
/// column holding both at the limit retains about 1.8 MB, and finishing its
/// statistics copies one set more while it merges them.
pub const DATE_GAP_YEAR_LIMIT: usize = 10_000;

/// Two consecutive distinct days of a date column, and the days between
/// them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct DateGap {
    /// Days from `from` to `to`: `1` for consecutive days, `0` for a column
    /// holding a single distinct day.
    pub days: i64,
    /// The last day before the gap, `YYYY-MM-DD`.
    pub from: String,
    /// The first day after the gap, `YYYY-MM-DD`.
    pub to: String,
}

impl DateGap {
    /// The gap from `from` to `to`, both written `YYYY-MM-DD`.
    pub fn new(from: chrono::NaiveDate, to: chrono::NaiveDate) -> Self {
        Self {
            days: (to - from).num_days(),
            from: from.format("%Y-%m-%d").to_string(),
            to: to.format("%Y-%m-%d").to_string(),
        }
    }
}

/// The day/month order a column's slash dates were read in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SlashDateOrder {
    /// Some values only parse day-first (`31/12/2024`) and none only
    /// month-first.
    DayFirst,
    /// Some values only parse month-first (`12/31/2024`) and none only
    /// day-first.
    MonthFirst,
    /// Every value parses both ways, so nothing in the column decides it; the
    /// values were read day-first.
    AssumedDayFirst,
    /// Values that only parse day-first and values that only parse
    /// month-first are both present. The column contradicts itself: each value
    /// was read in the order it parses, day-first where both do, and the dates
    /// cannot all be right.
    Mixed,
}

impl SlashDateOrder {
    /// Whether more values could change the reading of an ambiguous date.
    /// Month-first becomes mixed, which reads ambiguous values day-first,
    /// if another value only parses day-first.
    pub fn alternate_reading(self) -> Option<Self> {
        match self {
            Self::AssumedDayFirst => Some(Self::MonthFirst),
            Self::MonthFirst => Some(Self::DayFirst),
            _ => None,
        }
    }
}

impl DateTimeStats {
    pub fn empty() -> Self {
        Self {
            min_datetime: String::new(),
            max_datetime: String::new(),
            duration_days: 0.0,
            year_distribution: HashMap::new(),
            month_distribution: HashMap::new(),
            day_of_week_distribution: HashMap::new(),
            hour_distribution: None,
            slash_date_order: None,
            largest_gap: None,
        }
    }
}

/// Statistics for boolean columns.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub struct BooleanStats {
    pub true_count: usize,
    pub false_count: usize,
    #[serde(serialize_with = "crate::serde_helpers::round_4")]
    pub true_ratio: f64,
}

impl BooleanStats {
    /// Create boolean column statistics.
    pub fn new(true_count: usize, false_count: usize, true_ratio: f64) -> Self {
        Self {
            true_count,
            false_count,
            true_ratio,
        }
    }
}

/// Type-specific statistics for a column, determined by the inferred data type.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[non_exhaustive]
pub enum ColumnStats {
    Numeric(NumericStats),
    Text(TextStats),
    DateTime(DateTimeStats),
    Boolean(BooleanStats),
    None,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every declaration that names a decimal, and the neighbours that do
    /// not: a float, an array of decimals, an extension over one, a pandas
    /// `object` column, and a system this build does not know (#1268).
    #[test]
    fn declares_decimal_names_each_systems_decimal() {
        let cases = [
            (NativeType::ARROW, "decimal32(9, 2)", true),
            (NativeType::ARROW, "decimal64(18, 2)", true),
            (NativeType::ARROW, "decimal128(12, 2)", true),
            (NativeType::ARROW, "decimal256(40, -2)", true),
            (NativeType::PANDAS, "decimal128(12, 2)[pyarrow]", true),
            (NativeType::POSTGRESQL, "NUMERIC", true),
            (NativeType::MYSQL, "DECIMAL", true),
            (NativeType::ARROW, "double", false),
            (NativeType::ARROW, "list<item: decimal128(12, 2)>", false),
            (NativeType::ARROW, "extension<example.money>", false),
            (NativeType::PANDAS, "object", false),
            (NativeType::PANDAS, "decimal128(12, 2)", false),
            (NativeType::PANDAS, "Float64", false),
            (NativeType::POSTGRESQL, "NUMERIC[]", false),
            (NativeType::POSTGRESQL, "FLOAT8", false),
            (NativeType::MYSQL, "DOUBLE", false),
            ("duckdb", "DECIMAL", false),
        ];
        let wrong: Vec<String> = cases
            .iter()
            .filter(|(system, name, want)| {
                NativeType::new(*system, *name).declares_decimal() != *want
            })
            .map(|(system, name, want)| format!("{system} {name}: expected {want}"))
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Every declaration that names a date or timestamp, and the neighbours
    /// that do not: a time of day, text, a list of dates, an extension over
    /// one, a pandas `object` column and a system this build does not know
    /// (#1333).
    #[test]
    fn declares_date_names_each_systems_date() {
        let cases = [
            (NativeType::ARROW, "date32[day]", true),
            (NativeType::ARROW, "date64[ms]", true),
            (NativeType::ARROW, "timestamp[us]", true),
            (NativeType::ARROW, "timestamp[ns, tz=UTC]", true),
            (NativeType::PANDAS, "datetime64[ns]", true),
            (NativeType::PANDAS, "datetime64[us, Europe/Rome]", true),
            (NativeType::PANDAS, "timestamp[us, tz=UTC][pyarrow]", true),
            (NativeType::PANDAS, "date32[day][pyarrow]", true),
            (NativeType::POSTGRESQL, "DATE", true),
            (NativeType::POSTGRESQL, "TIMESTAMP", true),
            (NativeType::POSTGRESQL, "TIMESTAMPTZ", true),
            (NativeType::MYSQL, "DATE", true),
            (NativeType::MYSQL, "DATETIME", true),
            (NativeType::MYSQL, "TIMESTAMP", true),
            (NativeType::ARROW, "time64[us]", false),
            (NativeType::ARROW, "string", false),
            (NativeType::ARROW, "large_string", false),
            (NativeType::ARROW, "list<item: date32[day]>", false),
            (NativeType::ARROW, "extension<example.day>", false),
            (NativeType::PANDAS, "object", false),
            (NativeType::PANDAS, "string", false),
            (NativeType::PANDAS, "date32[day]", false),
            (NativeType::POSTGRESQL, "TEXT", false),
            (NativeType::POSTGRESQL, "TIME", false),
            (NativeType::POSTGRESQL, "DATE[]", false),
            (NativeType::MYSQL, "VARCHAR", false),
            ("duckdb", "DATE", false),
        ];
        let wrong: Vec<String> = cases
            .iter()
            .filter(|(system, name, want)| NativeType::new(*system, *name).declares_date() != *want)
            .map(|(system, name, want)| format!("{system} {name}: expected {want}"))
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Every declaration that fixes the profiled type without re-inference,
    /// and the text / untyped / ambiguous neighbours that do not (#1025).
    #[test]
    fn declares_fixed_type_separates_schema_typed_from_re_inferred() {
        let cases = [
            // Arrow non-text types mapped directly from schema
            (NativeType::ARROW, "bool", true),
            (NativeType::ARROW, "int8", true),
            (NativeType::ARROW, "int64", true),
            (NativeType::ARROW, "uint64", true),
            (NativeType::ARROW, "halffloat", true),
            (NativeType::ARROW, "float", true),
            (NativeType::ARROW, "double", true),
            (NativeType::ARROW, "decimal128(12, 2)", true),
            (NativeType::ARROW, "date32[day]", true),
            (NativeType::ARROW, "date64[ms]", true),
            (NativeType::ARROW, "timestamp[us, tz=UTC]", true),
            (NativeType::ARROW, "duration[ms]", true),
            (NativeType::ARROW, "binary", true),
            (NativeType::ARROW, "large_binary", true),
            (NativeType::ARROW, "binary_view", true),
            (NativeType::ARROW, "fixed_size_binary[16]", true),
            (NativeType::ARROW, "list<item: int64>", true),
            (NativeType::ARROW, "struct<a: int64, b: string>", true),
            (NativeType::ARROW, "map<string, int64>", true),
            (
                NativeType::ARROW,
                "dictionary<values=int64, indices=int32, ordered=0>",
                true,
            ),
            (
                NativeType::ARROW,
                "run_end_encoded<run_ends: int32, values: double>",
                true,
            ),
            // Arrow text, untyped, fallback-formatted, and extension types
            (NativeType::ARROW, "string", false),
            (NativeType::ARROW, "large_string", false),
            (NativeType::ARROW, "string_view", false),
            (
                NativeType::ARROW,
                "dictionary<values=string, indices=int32, ordered=0>",
                false,
            ),
            (
                NativeType::ARROW,
                "run_end_encoded<run_ends: int32, values: string>",
                false,
            ),
            (NativeType::ARROW, "null", false),
            (NativeType::ARROW, "time32[s]", false),
            (NativeType::ARROW, "time64[ns]", false),
            (NativeType::ARROW, "month_day_nano_interval", false),
            (NativeType::ARROW, "sparse_union<a: int32=0>", false),
            (NativeType::ARROW, "extension<arrow.uuid>", false),
            // pandas fixed vs text/object/category
            (NativeType::PANDAS, "int64", true),
            (NativeType::PANDAS, "Int64", true),
            (NativeType::PANDAS, "float64", true),
            (NativeType::PANDAS, "Float64", true),
            (NativeType::PANDAS, "bool", true),
            (NativeType::PANDAS, "boolean", true),
            (NativeType::PANDAS, "datetime64[ns, UTC]", true),
            (NativeType::PANDAS, "timedelta64[ns]", true),
            (NativeType::PANDAS, "int64[pyarrow]", true),
            (NativeType::PANDAS, "decimal128(12, 2)[pyarrow]", true),
            (NativeType::PANDAS, "object", false),
            (NativeType::PANDAS, "string", false),
            (NativeType::PANDAS, "str", false),
            (NativeType::PANDAS, "string[python]", false),
            (NativeType::PANDAS, "string[pyarrow]", false),
            (NativeType::PANDAS, "large_string[pyarrow]", false),
            (NativeType::PANDAS, "category", false),
            // PostgreSQL
            (NativeType::POSTGRESQL, "INT4", true),
            (NativeType::POSTGRESQL, "FLOAT8", true),
            (NativeType::POSTGRESQL, "BOOL", true),
            (NativeType::POSTGRESQL, "TIMESTAMPTZ", true),
            (NativeType::POSTGRESQL, "NUMERIC", false),
            (NativeType::POSTGRESQL, "TEXT", false),
            (NativeType::POSTGRESQL, "VARCHAR", false),
            (NativeType::POSTGRESQL, "JSONB", false),
            // MySQL
            (NativeType::MYSQL, "INT", true),
            (NativeType::MYSQL, "BIGINT", true),
            (NativeType::MYSQL, "INT UNSIGNED", true),
            (NativeType::MYSQL, "DOUBLE", true),
            (NativeType::MYSQL, "DATETIME", true),
            (NativeType::MYSQL, "BIGINT UNSIGNED", false),
            (NativeType::MYSQL, "DECIMAL", false),
            (NativeType::MYSQL, "VARCHAR", false),
            (NativeType::MYSQL, "TEXT", false),
            // Unknown system
            ("duckdb", "INTEGER", false),
        ];
        let wrong: Vec<String> = cases
            .iter()
            .filter(|(system, name, want)| {
                NativeType::new(*system, *name).declares_fixed_type() != *want
            })
            .map(|(system, name, want)| format!("{system} {name}: expected {want}"))
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Every declaration of text, and the neighbours that name another type
    /// or none (#1551).
    #[test]
    fn declares_text_separates_text_from_other_and_untyped_declarations() {
        let cases = [
            (NativeType::ARROW, "string", true),
            (NativeType::ARROW, "large_string", true),
            (NativeType::ARROW, "string_view", true),
            (
                NativeType::ARROW,
                "dictionary<values=string, indices=int32, ordered=0>",
                true,
            ),
            (
                NativeType::ARROW,
                "run_end_encoded<run_ends: int32, values: large_string>",
                true,
            ),
            (
                NativeType::ARROW,
                "dictionary<values=int64, indices=int32, ordered=0>",
                false,
            ),
            (NativeType::ARROW, "int64", false),
            (NativeType::ARROW, "binary", false),
            (NativeType::ARROW, "list<item: string>", false),
            (NativeType::ARROW, "extension<arrow.json>", false),
            (NativeType::ARROW, "null", false),
            (NativeType::PANDAS, "str", true),
            (NativeType::PANDAS, "string", true),
            (NativeType::PANDAS, "string[python]", true),
            (NativeType::PANDAS, "string[pyarrow]", true),
            (NativeType::PANDAS, "large_string[pyarrow]", true),
            (NativeType::PANDAS, "object", false),
            (NativeType::PANDAS, "category", false),
            (NativeType::PANDAS, "int64[pyarrow]", false),
            (NativeType::POSTGRESQL, "TEXT", true),
            (NativeType::POSTGRESQL, "VARCHAR", true),
            (NativeType::POSTGRESQL, "NUMERIC", false),
            (NativeType::POSTGRESQL, "JSONB", false),
            (NativeType::MYSQL, "VARCHAR", true),
            (NativeType::MYSQL, "LONGTEXT", true),
            (NativeType::MYSQL, "DECIMAL", false),
            ("duckdb", "VARCHAR", false),
        ];
        let wrong: Vec<String> = cases
            .iter()
            .filter(|(system, name, want)| NativeType::new(*system, *name).declares_text() != *want)
            .map(|(system, name, want)| format!("{system} {name}: expected {want}"))
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// `std_dev`, `variance` and `quartiles.iqr` are nullable but required: a
    /// `null` is a spread that overflowed `f64`, a missing key a malformed
    /// document. Serde reads a missing `Option` as `None`, which conflates them.
    #[test]
    fn nullable_spread_fields_are_still_required() {
        let stats = NumericStats {
            std_dev: None,
            variance: None,
            quartiles: Some(Quartiles {
                q1: 1.0,
                q2: 2.0,
                q3: 3.0,
                iqr: None,
            }),
            ..NumericStats::empty()
        };
        let document = serde_json::to_value(&stats).unwrap();
        let restored: NumericStats = serde_json::from_value(document.clone()).unwrap();
        assert_eq!(serde_json::to_value(restored).unwrap(), document);

        for (parent, key) in [
            (None, "std_dev"),
            (None, "variance"),
            (Some("quartiles"), "iqr"),
        ] {
            let mut malformed = document.clone();
            let object = match parent {
                Some(parent) => &mut malformed[parent],
                None => &mut malformed,
            };
            object.as_object_mut().unwrap().remove(key).unwrap();
            let error = serde_json::from_value::<NumericStats>(malformed).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("missing field `{key}`")),
                "{key}: {error}"
            );
        }
    }

    #[test]
    fn test_column_profile_json_roundtrip() {
        let profile = ColumnProfile {
            name: "test_col".to_string(),
            data_type: DataType::Integer,
            null_count: 2,
            total_count: 10,
            unique_count: Some(8),
            unique_count_is_approximate: Some(false),
            fingerprint: None,
            unique_count_lower_bound: None,
            invalid_count: Some(0),
            type_homogeneity: None,
            locale_number_count: None,
            zero_padded_count: None,
            dot_grouped_count: None,
            date_formats: None,
            has_native_dates: false,
            numeric_date_count: None,
            numeric_date_form: None,
            pattern_values_checked: None,
            native_type: None,
            value_counts: None,
            value_bounds: None,
            stats: ColumnStats::Numeric(NumericStats {
                min: 1.0,
                max: 100.0,
                mean: 50.5,
                std_dev: Some(28.87),
                variance: Some(833.25),
                median: Some(50.0),
                quartiles: Some(Quartiles {
                    q1: 25.0,
                    q2: 50.0,
                    q3: 75.0,
                    iqr: Some(50.0),
                }),
                mode: Some(42.0),
                coefficient_of_variation: Some(57.17),
                skewness: Some(0.0),
                kurtosis: Some(-1.2),
                is_approximate: Some(false),
                outlier_count: Some(0),
                exact: None,
            }),
            patterns: Some(vec![]),
        };

        let json = serde_json::to_string(&profile).unwrap();
        let deserialized: ColumnProfile = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized.name, "test_col");
        assert_eq!(deserialized.data_type, DataType::Integer);
        assert_eq!(deserialized.total_count, 10);
        assert_eq!(deserialized.null_count, 2);
        assert_eq!(deserialized.unique_count_is_approximate, Some(false));

        if let ColumnStats::Numeric(n) = &deserialized.stats {
            assert!((n.min - 1.0).abs() < 0.01);
            assert!((n.max - 100.0).abs() < 0.01);
            assert!((n.mean - 50.5).abs() < 0.01);
            assert!(n.median.is_some());
            assert!(n.quartiles.is_some());
        } else {
            panic!("Expected Numeric stats after roundtrip");
        }
    }

    #[test]
    fn test_text_stats_json_roundtrip() {
        let profile = ColumnProfile {
            name: "name".to_string(),
            data_type: DataType::String,
            null_count: 0,
            total_count: 3,
            unique_count: Some(3),
            unique_count_is_approximate: Some(false),
            fingerprint: None,
            unique_count_lower_bound: None,
            invalid_count: None,
            type_homogeneity: None,
            locale_number_count: None,
            zero_padded_count: None,
            dot_grouped_count: None,
            date_formats: None,
            has_native_dates: false,
            numeric_date_count: None,
            numeric_date_form: None,
            pattern_values_checked: None,
            native_type: None,
            value_counts: None,
            value_bounds: None,
            stats: ColumnStats::Text(TextStats {
                min_length: 3,
                max_length: 7,
                avg_length: 5.0,
                most_frequent: None,
                least_frequent: None,
            }),
            patterns: Some(vec![]),
        };

        let json = serde_json::to_string(&profile).unwrap();
        let deserialized: ColumnProfile = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized.data_type, DataType::String);
        if let ColumnStats::Text(t) = &deserialized.stats {
            assert_eq!(t.min_length, 3);
            assert_eq!(t.max_length, 7);
        } else {
            panic!("Expected Text stats after roundtrip");
        }
    }

    #[test]
    fn uniqueness_ratio_counts_over_non_null_values() {
        let make = |total: usize, nulls: usize, unique: Option<usize>| ColumnProfile {
            name: "note".to_string(),
            data_type: DataType::String,
            null_count: nulls,
            total_count: total,
            unique_count: unique,
            unique_count_is_approximate: unique.map(|_| false),
            fingerprint: None,
            unique_count_lower_bound: None,
            invalid_count: None,
            type_homogeneity: None,
            locale_number_count: None,
            zero_padded_count: None,
            dot_grouped_count: None,
            date_formats: None,
            has_native_dates: false,
            numeric_date_count: None,
            numeric_date_form: None,
            pattern_values_checked: None,
            native_type: None,
            value_counts: None,
            value_bounds: None,
            stats: ColumnStats::None,
            patterns: None,
        };

        assert_eq!(make(200, 0, Some(200)).uniqueness_ratio(), Some(1.0));
        assert_eq!(make(200, 100, Some(100)).uniqueness_ratio(), Some(1.0));
        assert_eq!(make(200, 100, Some(50)).uniqueness_ratio(), Some(0.5));
        assert_eq!(make(200, 200, Some(0)).uniqueness_ratio(), None);
        assert_eq!(make(0, 0, Some(0)).uniqueness_ratio(), None);
        assert_eq!(make(200, 100, None).uniqueness_ratio(), None);
    }
}
