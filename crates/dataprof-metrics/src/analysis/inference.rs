use regex::Regex;
use std::collections::BTreeMap;
use std::sync::LazyLock;

use dataprof_core::{LexicalClass, NumericDateForm, TypeHomogeneity};

use crate::analysis::metrics::accuracy::{
    RULE_REGION_COUNT, classify_rule_region_f64, classify_rule_region_i64, classify_rule_region_u64,
};
use crate::analysis::metrics::consistency::has_encoding_issue;
use crate::analysis::metrics::precision::decimal_scale;
use crate::analysis::metrics::utils::extract_year;
use crate::analysis::metrics::utils::{
    DATE_FORMAT_NAMES, MONTH_NAME_FORMAT, TWO_DIGIT_FORMAT, YEAR_MONTH_FORMAT,
};
use crate::stats::datetime::{
    SlashReading, is_month_name_date, is_two_digit_year_date, may_parse_as_date, slash_reading,
    year_month,
};
use crate::types::DataType;

// Date grammar shared by type inference and the date patterns in `patterns.rs`,
// so a value is a date to both or to neither. The datetimes are the exception:
// inference reads more of them than the `DateTime (ISO)` pattern does.
pub(crate) const DATE_ISO_PATTERN: &str = r"^\d{4}-\d{2}-\d{2}$";
pub(crate) const DATE_SLASH_PATTERN: &str = r"^\d{2}/\d{2}/\d{4}$";
pub(crate) const DATE_DASH_PATTERN: &str = r"^\d{2}-\d{2}-\d{4}$";
pub(crate) const DATE_YEAR_SLASH_PATTERN: &str = r"^\d{4}/\d{2}/\d{2}$";
pub(crate) const DATE_DOT_PATTERN: &str = r"^\d{2}\.\d{2}\.\d{4}$";
pub(crate) const ISO_DATETIME_PATTERN: &str =
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-](?:[01]\d|2[0-3]):[0-5]\d)?$";
/// The ISO datetime type inference reads, with a `T` or a space: seconds
/// optional (`2026-11-05 18:28`), a fraction only after seconds, and an
/// offset of `Z`, `±HH`, `±HHMM` or `±HH:MM` (#815). The offsets are exactly
/// the ones the date reader accepts (`%#z`), range-bound for the reason given
/// on [`DATE_REGEXES`]. Type inference only: the `DateTime (ISO)` pattern
/// keeps [`ISO_DATETIME_PATTERN`], and validity with it.
const INFERRED_ISO_DATETIME_PATTERN: &str = concat!(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?",
    r"(?:[Zz]|[+-](?:[01]\d|2[0-3])(?::?[0-5]\d)?)?$",
);
/// The time a dashed, dotted or slash date may carry after a space: hours and
/// minutes, seconds optional, no fraction and no offset (#815). The hour may
/// have one digit, as spreadsheets write `1/5/2026 8:30`.
macro_rules! with_time {
    ($date:literal) => {
        concat!("^", $date, r" \d{1,2}:\d{2}(?::\d{2})?$")
    };
}

// Pre-compile regex patterns for better performance
// These patterns are compiled once at startup instead of on every column analysis
//
// NOTE: Some patterns (^\d{2}/\d{2}/\d{4}$) are ambiguous between DD/MM/YYYY and MM/DD/YYYY.
// The datetime parsing module assumes European format (DD/MM/YYYY) by default.
// See datetime.rs documentation for details on date format handling.
static DATE_REGEXES: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    vec![
        Regex::new(DATE_ISO_PATTERN)
            .expect("BUG: Invalid hardcoded regex pattern for ISO 8601 date"),
        Regex::new(DATE_SLASH_PATTERN)
            .expect("BUG: Invalid hardcoded regex pattern for DD/MM/YYYY date"),
        Regex::new(DATE_DASH_PATTERN)
            .expect("BUG: Invalid hardcoded regex pattern for DD-MM-YYYY date"),
        Regex::new(DATE_YEAR_SLASH_PATTERN)
            .expect("BUG: Invalid hardcoded regex pattern for YYYY/MM/DD date"),
        Regex::new(DATE_DOT_PATTERN)
            .expect("BUG: Invalid hardcoded regex pattern for DD.MM.YYYY date"),
        // The ISO datetime, with a `T` or a space: RFC 3339 and the forms
        // around it that exports write, minutes without seconds and an
        // hour-only or basic offset (#815). Python's `str()` of a datetime,
        // pandas timestamps and SQL exports write the spaced form, with an
        // offset when the value is timezone-aware (#1335); PostgreSQL writes
        // a `timestamptz` with an hour-only one.
        //
        // The offset is range-bound, not `\d{2}:?\d{2}`: chrono rejects `+24`
        // and `+00:60` as out of range, so a looser pattern would type the
        // column `Date` and then count every value as `invalid_date_values` —
        // the exact mismatch this pattern exists to avoid.
        Regex::new(INFERRED_ISO_DATETIME_PATTERN)
            .expect("BUG: Invalid hardcoded regex pattern for ISO datetime"),
        // The other date forms with a time of day (#815), day and month in
        // one digit or two.
        Regex::new(with_time!(r"\d{1,2}/\d{1,2}/\d{4}"))
            .expect("BUG: Invalid hardcoded regex pattern for D/M/YYYY datetime"),
        Regex::new(with_time!(r"\d{1,2}-\d{1,2}-\d{4}"))
            .expect("BUG: Invalid hardcoded regex pattern for D-M-YYYY datetime"),
        Regex::new(with_time!(r"\d{1,2}\.\d{1,2}\.\d{4}"))
            .expect("BUG: Invalid hardcoded regex pattern for D.M.YYYY datetime"),
        Regex::new(with_time!(r"\d{4}/\d{1,2}/\d{1,2}"))
            .expect("BUG: Invalid hardcoded regex pattern for YYYY/M/D datetime"),
        // The date forms with a one-digit day or month (#815): US and
        // spreadsheet exports write `1/5/2026`. Validation always took them,
        // so a column of them was all date values and still typed as text.
        // After the five forms above, so `date_formats` keeps counting only
        // the two-digit ones.
        Regex::new(r"^\d{4}-\d{1,2}-\d{1,2}$")
            .expect("BUG: Invalid hardcoded regex pattern for YYYY-M-D date"),
        Regex::new(r"^\d{1,2}/\d{1,2}/\d{4}$")
            .expect("BUG: Invalid hardcoded regex pattern for D/M/YYYY date"),
        Regex::new(r"^\d{1,2}-\d{1,2}-\d{4}$")
            .expect("BUG: Invalid hardcoded regex pattern for D-M-YYYY date"),
        Regex::new(r"^\d{4}/\d{1,2}/\d{1,2}$")
            .expect("BUG: Invalid hardcoded regex pattern for YYYY/M/D date"),
        Regex::new(r"^\d{1,2}\.\d{1,2}\.\d{4}$")
            .expect("BUG: Invalid hardcoded regex pattern for D.M.YYYY date"),
    ]
});

/// A number written with a decimal comma or with digit-group separators: the
/// forms locale-formatted exports carry and plain numeric parsing rejects.
///
/// Digits are ASCII on purpose: `\d` is Unicode-aware in this crate and would
/// accept digits no numeric parser here reads. Space-like grouping requires a
/// decimal part, because `333 123 456` is more often a phone number or a code
/// than an integer. The pattern alone also accepts `1.234`, which plain parsing
/// reads as a number; [`is_locale_number_token`] keeps only text values.
static LOCALE_NUMBER_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"^[+-]?(?:",
        // 10,50 and 1,234: a decimal comma, or one comma-grouped thousand.
        r"[0-9]+,[0-9]+",
        // 1.234,56 and 1.234.567: dot grouping, optional comma decimals.
        r"|[0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]+)?",
        // 1,234.56 and 1,234,567: comma grouping, optional dot decimals.
        r"|[0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]+)?",
        // 12,34,567.89: Indian grouping, pairs above the first thousand.
        r"|[0-9]{1,2}(?:,[0-9]{2})+,[0-9]{3}(?:\.[0-9]+)?",
        // 1'234.56: apostrophe grouping, either decimal mark.
        r"|[0-9]{1,3}(?:['\u{2019}][0-9]{3})+(?:[.,][0-9]+)?",
        // 1 234,56: space, no-break or narrow no-break space grouping.
        r"|[0-9]{1,3}(?:[ \u{A0}\u{202F}][0-9]{3})+[.,][0-9]+",
        r")$",
    ))
    .expect("BUG: Invalid hardcoded regex pattern for locale-formatted numbers")
});

/// Type a column of text values.
///
/// [`LexicalTally`] over `data`: the engines that stream a column count the
/// same tally one value at a time, so a column is typed the same way whether
/// its values arrive at once or in a stream.
pub fn infer_type(data: &[String]) -> DataType {
    LexicalTally::from_values(data).data_type()
}

/// Inline bins for common decimal scales (`0..16`), avoiding heap allocation
/// for nearly every column.
const INLINE_DECIMAL_SCALES: usize = 16;

/// Histogram of effective decimal scales observed on finite numeric tokens.
///
/// Scales of 16 and above are kept in a map with no cap, so the dominant
/// scale is exact and does not depend on merge order. Scientific notation
/// such as `0e-17`, `0e-18`, ... parses as a finite `0.0` with any scale, so
/// the map can hold one entry per distinct value at worst: no more than the
/// column's exact distinct set, and counted in [`LexicalTally::heap_bytes`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct DecimalScaleHistogram {
    small: [usize; INLINE_DECIMAL_SCALES],
    overflow: BTreeMap<usize, usize>,
}

impl DecimalScaleHistogram {
    fn record(&mut self, scale: usize) {
        if scale < INLINE_DECIMAL_SCALES {
            self.small[scale] += 1;
        } else {
            *self.overflow.entry(scale).or_default() += 1;
        }
    }

    fn merge(&mut self, other: &Self) {
        for (dst, src) in self.small.iter_mut().zip(other.small.iter()) {
            *dst += *src;
        }
        for (&scale, &count) in &other.overflow {
            *self.overflow.entry(scale).or_default() += count;
        }
    }

    /// `(total_values, dominant_scale_count)` over finite numeric values.
    fn summary(&self) -> (usize, usize) {
        let (total, _, dominant) = self.dominant_summary();
        (total, dominant)
    }

    /// `(total_values, dominant_scale, dominant_scale_count)` over finite numeric values.
    /// Ties break in favor of the smallest scale.
    fn dominant_summary(&self) -> (usize, usize, usize) {
        let mut total = 0;
        let mut dominant_scale = 0usize;
        let mut dominant = 0usize;
        for (scale, &count) in self
            .small
            .iter()
            .enumerate()
            .chain(self.overflow.iter().map(|(&s, c)| (s, c)))
        {
            total += count;
            if count > dominant {
                dominant = count;
                dominant_scale = scale;
            }
        }
        (total, dominant_scale, dominant)
    }

    const ENTRY_BYTES: usize = size_of::<usize>() * 2 + 16;

    fn heap_bytes(&self) -> usize {
        self.overflow.len() * Self::ENTRY_BYTES
    }
}

/// Only untracked spellings need this check. Two-digit years are always
/// counted in their own format, including values with a time of day.
fn has_four_digit_slash_year(trimmed: &str) -> bool {
    trimmed.splitn(3, '/').nth(2).is_some_and(|field| {
        field
            .trim_ascii_start()
            .bytes()
            .take_while(|byte| byte.is_ascii_digit())
            .count()
            == 4
    })
}

/// Forced slash readings by tracked format and for all untracked spellings.
/// Subtract contradictions from their own format before choosing the dominant
/// one, so a minority spelling cannot fail twice (#1451).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SlashOrderCounts {
    /// `NN/NN/YYYY` (`date_formats[1]`) values that parse only day-first.
    pub day_only_fixed: usize,
    /// `NN/NN/YYYY` (`date_formats[1]`) values that parse only month-first.
    pub month_only_fixed: usize,
    /// Forced readings in the two-digit year format, including times.
    pub day_only_short: usize,
    pub month_only_short: usize,
    /// Other slash dates (`date_formats` unmatched) that parse only day-first.
    pub day_only_other: usize,
    /// Other slash dates (`date_formats` unmatched) that parse only month-first.
    pub month_only_other: usize,
    /// Other slash dates (`date_formats` unmatched) that parse in both orders.
    pub ambiguous_other: usize,
}

impl SlashOrderCounts {
    pub(crate) fn record_fixed(&mut self, trimmed: &str) {
        match slash_reading(trimmed) {
            SlashReading::DayOnly => self.day_only_fixed += 1,
            SlashReading::MonthOnly => self.month_only_fixed += 1,
            SlashReading::Ambiguous | SlashReading::None => {}
        }
    }

    pub(crate) fn record_short(&mut self, trimmed: &str) {
        match slash_reading(trimmed) {
            SlashReading::DayOnly => self.day_only_short += 1,
            SlashReading::MonthOnly => self.month_only_short += 1,
            SlashReading::Ambiguous | SlashReading::None => {}
        }
    }

    pub(crate) fn record_other(&mut self, trimmed: &str) -> SlashReading {
        let reading = if trimmed.as_bytes().contains(&b'/')
            && may_parse_as_date(trimmed)
            && has_four_digit_slash_year(trimmed)
        {
            slash_reading(trimmed)
        } else {
            SlashReading::None
        };
        self.record_other_reading(reading);
        reading
    }

    fn record_other_reading(&mut self, reading: SlashReading) {
        match reading {
            SlashReading::DayOnly => self.day_only_other += 1,
            SlashReading::MonthOnly => self.month_only_other += 1,
            SlashReading::Ambiguous => self.ambiguous_other += 1,
            SlashReading::None => {}
        }
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        self.day_only_fixed += other.day_only_fixed;
        self.day_only_short += other.day_only_short;
        self.month_only_fixed += other.month_only_fixed;
        self.month_only_short += other.month_only_short;
        self.day_only_other += other.day_only_other;
        self.month_only_other += other.month_only_other;
        self.ambiguous_other += other.ambiguous_other;
    }

    pub(crate) fn total_day_only(&self) -> usize {
        self.day_only_fixed + self.day_only_short + self.day_only_other
    }

    pub(crate) fn total_month_only(&self) -> usize {
        self.month_only_fixed + self.month_only_short + self.month_only_other
    }

    pub(crate) fn other_total(&self) -> usize {
        self.day_only_other + self.month_only_other + self.ambiguous_other
    }

    pub(crate) fn is_mixed(&self) -> bool {
        self.total_day_only() > 0 && self.total_month_only() > 0
    }

    /// The majority forced slash order when both forced orders are present.
    /// Ties break in favor of `"day_first"`, so month-first values fail.
    pub(crate) fn majority_order(&self) -> Option<&'static str> {
        if !self.is_mixed() {
            return None;
        }
        if self.total_day_only() >= self.total_month_only() {
            Some("day_first")
        } else {
            Some("month_first")
        }
    }

    /// True when forced month-first slash dates strictly outnumber forced
    /// day-first ones (either pure month-first or month-first majority).
    pub(crate) fn is_month_first(&self) -> bool {
        self.total_month_only() > self.total_day_only()
    }

    /// Remove forced readings against the majority from their format.
    /// Return the contradictions outside the tracked formats.
    pub(crate) fn discount_contradictions(
        &self,
        counts: &mut [usize; DATE_FORMAT_NAMES.len()],
    ) -> usize {
        if !self.is_mixed() {
            return 0;
        }
        let (fixed, short, other) = if self.is_month_first() {
            (
                self.day_only_fixed,
                self.day_only_short,
                self.day_only_other,
            )
        } else {
            (
                self.month_only_fixed,
                self.month_only_short,
                self.month_only_other,
            )
        };
        counts[1] = counts[1].saturating_sub(fixed);
        counts[TWO_DIGIT_FORMAT] = counts[TWO_DIGIT_FORMAT].saturating_sub(short);
        other
    }
}

/// Per-column quality counters fed beside type inference over every scanned
/// non-null value (#788 steps 2–3).
///
/// Tracks numeric, month-name, year-month and two-digit year formats, slash-date order
/// evidence, decimal separator usage, encoding issues, the decimal scale
/// histogram for precision, the six accuracy rule-bound regions, and raw
/// temporal-hint matches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ValueQualityCounters {
    /// Counts in `DATE_FORMAT_NAMES` order.
    date_formats: [usize; DATE_FORMAT_NAMES.len()],
    /// Date-shaped values that did not parse, including the untracked formats.
    invalid_date_shapes: usize,
    /// The subset of `date_formats` that did not parse.
    invalid_date_formats: [usize; DATE_FORMAT_NAMES.len()],
    /// Mergeable forced/ambiguous slash-date order counts (#1451).
    slash_order: SlashOrderCounts,
    /// Other slash readings that also matched the lexical date grammar.
    /// The fixed slash evidence is already lexical and calendar-valid.
    valid_other_slash_order: SlashOrderCounts,
    /// The separators of the values that are numbers (#1552).
    separators: SeparatorCounts,
    /// Values containing U+FFFD or a mojibake artifact.
    encoding_issues: usize,
    /// Effective decimal scales of finite numeric tokens.
    decimal_scales: DecimalScaleHistogram,
    /// Counts of rule-checkable numeric values across the six real-line regions
    /// partitioned by `{0, 100, 150, 1900, 2100}`. Their sum is also the
    /// `positive_columns` hint match count.
    rule_regions: [usize; RULE_REGION_COUNT],
    /// Non-null values whose original (untrimmed) text parses via
    /// [`extract_year`]: the `temporal_columns` / `temporal_pairs` hint match
    /// count and date-column parsed count.
    temporal_hint_matches: usize,
}

/// The decimal separators of a column's numbers, behind the
/// `mixed_decimal_separators` check.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SeparatorCounts {
    /// Numbers holding both `.` and `,`.
    pub both: usize,
    /// Numbers holding exactly one `.` and no `,`.
    pub single_dot: usize,
    /// Numbers holding exactly one `,` and no `.`.
    pub single_comma: usize,
}

impl SeparatorCounts {
    /// Count a trimmed value when it is a number: one `f64` reads, or one
    /// [`is_locale_number_token`] accepts. Any other text, such as a sentence,
    /// has punctuation and no decimal separator.
    pub fn record(&mut self, value: &str) {
        if value.parse::<f64>().is_ok() || is_locale_number_token(value) {
            self.record_number(value);
        }
    }

    /// Count a value already known to be a number.
    fn record_number(&mut self, number: &str) {
        let count = |separator| number.bytes().filter(|&byte| byte == separator).count();
        match (count(b'.'), count(b',')) {
            (1.., 1..) => self.both += 1,
            (1, 0) => self.single_dot += 1,
            (0, 1) => self.single_comma += 1,
            _ => {}
        }
    }

    /// Numbers that hold both separators, or the column's minority one.
    pub fn failing(&self) -> usize {
        self.both + self.single_dot.min(self.single_comma)
    }

    fn merge(&mut self, other: &Self) {
        self.both += other.both;
        self.single_dot += other.single_dot;
        self.single_comma += other.single_comma;
    }
}

impl ValueQualityCounters {
    fn record_encoding(&mut self, value: &str) {
        if !value.is_ascii() && has_encoding_issue(value) {
            self.encoding_issues += 1;
        }
    }

    fn merge(&mut self, other: &Self) {
        for (dst, src) in self.date_formats.iter_mut().zip(other.date_formats.iter()) {
            *dst += *src;
        }
        self.invalid_date_shapes += other.invalid_date_shapes;
        for (dst, src) in self
            .invalid_date_formats
            .iter_mut()
            .zip(other.invalid_date_formats)
        {
            *dst += src;
        }
        self.slash_order.merge(&other.slash_order);
        self.valid_other_slash_order
            .merge(&other.valid_other_slash_order);
        self.separators.merge(&other.separators);
        self.encoding_issues += other.encoding_issues;
        self.decimal_scales.merge(&other.decimal_scales);
        for (dst, src) in self.rule_regions.iter_mut().zip(other.rule_regions.iter()) {
            *dst += *src;
        }
        self.temporal_hint_matches += other.temporal_hint_matches;
    }

    #[cfg(test)]
    fn format_violations(&self) -> usize {
        let date_sum: usize = self.date_formats.iter().sum();
        let mut effective = self.date_formats;
        let contradicting_other = self.slash_order.discount_contradictions(&mut effective);
        let date_max = effective.iter().copied().max().unwrap_or(0);
        let mixed_dates = date_sum.saturating_sub(date_max) + contradicting_other;

        mixed_dates + self.separators.failing()
    }

    fn heap_bytes(&self) -> usize {
        self.decimal_scales.heap_bytes()
    }
}

/// The lexical facts about a column's non-null text values that type
/// inference, `type_homogeneity`, `locale_number_count`, consistency and
/// precision read, counted one value at a time (#788).
///
/// Every engine that reads a column as text feeds each value it reads to
/// [`Self::record`], so the type, shares, consistency and precision cover
/// every value read rather than a retained sample: one zero-padded code,
/// minority format, encoding issue or precision outlier past the sample gives
/// the same result from a file and from memory. Parts read separately combine
/// with [`Self::merge`] in any order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LexicalTally {
    patterns: super::patterns::PatternTallies,
    /// Patterns of whole numbers held as floats, without the `.0`: a column of
    /// card numbers with a null is a float column in pandas. Recorded for
    /// [`Self::sensitive_pattern`] alone, so reports name no new pattern.
    whole_floats: super::patterns::PatternTallies,
    /// Each value's [`LexicalClass`]: the `type_homogeneity` a profile reports.
    forms: TypeHomogeneity,
    true_count: usize,
    /// Numeric values that are integers in the signed or unsigned 64-bit range.
    integers: usize,
    /// Numeric values written with a leading zero, such as `007` (#814).
    zero_padded: usize,
    /// Numeric values written as one dot group, such as `27.977` (#433).
    dot_grouped: usize,
    recorded_formats: std::collections::BTreeMap<&'static str, usize>,
    pub(crate) has_native_dates: bool,
    /// Calendar days and timestamps written in compact form.
    compact_dates: usize,
    epochs: usize,
    /// Values that are both a compact date and in an epoch window, such as
    /// `2024011512`, counted once in `numeric_dates` (#815).
    compact_epochs: usize,
    epoch_range: Option<(i64, i64)>,
    /// Date values in a form [`is_inferred_date_token`] types a column by.
    inferred_dates: usize,
    /// Text values that are locale-formatted numbers.
    locale_numbers: usize,
    /// Exact consistency and precision counters over the same values.
    quality: ValueQualityCounters,
}

impl LexicalTally {
    pub fn new() -> Self {
        Self::default()
    }

    /// The tally of every value in `values`.
    pub fn from_values<S: AsRef<str>>(values: &[S]) -> Self {
        let mut tally = Self::new();
        for value in values {
            tally.record(value.as_ref());
        }
        tally
    }

    /// Count one value. Surrounding whitespace is ignored, and a null-like
    /// value is not counted: it is absence, not a lexical form.
    ///
    /// Returns the value's class, or `None` for a null-like value, so a caller
    /// that also fingerprints the value does not classify it a second time
    /// ([`ColumnFingerprint::update_classified_text`](crate::stats::canonical_value::ColumnFingerprint::update_classified_text)).
    pub fn record(&mut self, value: &str) -> Option<LexicalClass> {
        if is_null_like_token(value.trim()) {
            return None;
        }
        Some(self.record_present(value))
    }

    /// Count one value that has already survived null classification.
    #[doc(hidden)]
    pub fn record_present(&mut self, value: &str) -> LexicalClass {
        self.record_present_for_packs_classified(value, true, true, true)
            .class
    }

    /// Count one value that has already survived null classification, returning
    /// its class together with the trimmed digits and parsed numeric token
    /// (#1564).
    #[doc(hidden)]
    pub fn record_present_classified<'a>(&mut self, value: &'a str) -> ClassifiedCell<'a> {
        self.record_present_for_packs_classified(value, true, true, true)
    }

    /// Classify a present value for the selected packs and return its parsed
    /// numeric token, so no accumulator parses the same text again (#1564).
    /// The caller must use the same selection throughout a scan.
    ///
    /// `written_as_text` is false for a value rendered from a typed array: a
    /// float read as a float was never written as a dot group (#433).
    pub(crate) fn record_present_for_packs_classified<'a>(
        &mut self,
        value: &'a str,
        patterns: bool,
        quality: bool,
        written_as_text: bool,
    ) -> ClassifiedCell<'a> {
        let trimmed = value.trim();
        let Classified {
            class,
            numeric_token,
            inferred_date,
            date_format,
        } = classify(trimmed);
        self.forms.record(class);
        let parsed_integer = matches!(
            numeric_token,
            NumericToken::IntegerI64 { .. } | NumericToken::IntegerU64(_)
        );
        if patterns {
            self.patterns.record(trimmed, parsed_integer, None);
        }
        let mut is_digit_code = false;
        match class {
            LexicalClass::Numeric => {
                self.integers += usize::from(parsed_integer);
                let zero_padded = is_zero_padded_digits(trimmed);
                if zero_padded {
                    self.zero_padded += 1;
                }
                self.dot_grouped += usize::from(written_as_text && is_dot_grouped_token(trimmed));
                let compact_date = is_compact_date_token(trimmed);
                if compact_date {
                    self.compact_dates += 1;
                }
                if let NumericToken::IntegerI64 { value, .. } = numeric_token
                    && !trimmed.starts_with(['+', '0'])
                    && epoch_form(value).is_some()
                {
                    self.epochs += 1;
                    self.compact_epochs += usize::from(compact_date);
                    self.extend_epoch_range(value, value);
                }
                is_digit_code = zero_padded || compact_date;
                if !quality {
                    return ClassifiedCell {
                        class,
                        trimmed,
                        numeric: numeric_token,
                        is_digit_code,
                    };
                }
                match numeric_token {
                    NumericToken::IntegerI64 { value: n, .. } => {
                        // Integer tokens are finite ASCII digits with optional sign
                        // (never `.`, `,`, or non-ASCII) and effective scale 0.
                        self.quality.decimal_scales.record(0);
                        self.quality.rule_regions[classify_rule_region_i64(n)] += 1;
                    }
                    NumericToken::IntegerU64(_) => {
                        self.quality.decimal_scales.record(0);
                        self.quality.rule_regions[classify_rule_region_u64()] += 1;
                    }
                    NumericToken::Float(number) => {
                        self.quality.separators.record_number(trimmed);
                        if number.is_finite()
                            && let Some(scale) = decimal_scale(trimmed)
                        {
                            self.quality.decimal_scales.record(scale);
                        }
                        if let Some(region) = classify_rule_region_f64(trimmed, number) {
                            self.quality.rule_regions[region] += 1;
                        }
                    }
                    NumericToken::None => unreachable!("Numeric class always carries a token"),
                }
            }
            // The inferred forms are a subset of the date class: a value in
            // them has a separator, so it never parses as a number first.
            LexicalClass::Date => {
                self.inferred_dates += usize::from(inferred_date);
                let parsed = extract_year(value).is_some();
                let format = recorded_date_format(trimmed, date_format, parsed);
                *self.recorded_formats.entry(format).or_default() += 1;
                self.has_native_dates |= !written_as_text;
                self.quality.temporal_hint_matches += usize::from(parsed);
                // Date invalid_count uses the raw parse count even without quality.
                if !quality {
                    return ClassifiedCell {
                        class,
                        trimmed,
                        numeric: numeric_token,
                        is_digit_code,
                    };
                }
                self.quality.invalid_date_shapes += usize::from(!parsed);
                if let Some(index) = date_format {
                    self.quality.date_formats[index] += 1;
                    self.quality.invalid_date_formats[index] += usize::from(!parsed);
                    if index == 1 {
                        self.quality.slash_order.record_fixed(trimmed);
                    } else if index == TWO_DIGIT_FORMAT {
                        self.quality.slash_order.record_short(trimmed);
                    }
                    if index < MONTH_NAME_FORMAT {
                        self.quality.record_encoding(trimmed);
                    }
                } else {
                    let reading = self.quality.slash_order.record_other(trimmed);
                    if parsed {
                        self.quality
                            .valid_other_slash_order
                            .record_other_reading(reading);
                    }
                    self.quality.record_encoding(trimmed);
                }
            }
            // Strict booleans (`true`/`false`) are ASCII letters with no
            // separators, encoding artifacts, or date shape.
            LexicalClass::Boolean => {
                self.true_count += usize::from(parse_strict_boolean_token(trimmed) == Some(true));
            }
            LexicalClass::Text => {
                if may_be_locale_number(trimmed) && LOCALE_NUMBER_REGEX.is_match(trimmed) {
                    self.locale_numbers += 1;
                    if quality {
                        self.quality.separators.record_number(trimmed);
                    }
                }
                if quality {
                    self.quality.slash_order.record_other(trimmed);
                    self.quality.record_encoding(trimmed);
                }
                if extract_year(value).is_some() {
                    self.quality.temporal_hint_matches += 1;
                }
            }
        }
        ClassifiedCell {
            class,
            trimmed,
            numeric: numeric_token,
            is_digit_code,
        }
    }

    /// Add the counts of a part of the same column read separately.
    pub fn merge(&mut self, other: &Self) {
        let TypeHomogeneity {
            numeric,
            date,
            boolean,
            text,
            ..
        } = other.forms;
        self.forms.numeric += numeric;
        self.forms.date += date;
        self.forms.boolean += boolean;
        self.true_count += other.true_count;
        self.forms.text += text;
        self.integers += other.integers;
        self.zero_padded += other.zero_padded;
        self.dot_grouped += other.dot_grouped;
        for (&format, count) in &other.recorded_formats {
            *self.recorded_formats.entry(format).or_default() += count;
        }
        self.has_native_dates |= other.has_native_dates;
        self.compact_dates += other.compact_dates;
        self.epochs += other.epochs;
        self.compact_epochs += other.compact_epochs;
        if let Some((min, max)) = other.epoch_range {
            self.extend_epoch_range(min, max);
        }
        self.inferred_dates += other.inferred_dates;
        self.locale_numbers += other.locale_numbers;
        self.quality.merge(&other.quality);
        self.patterns.merge(&other.patterns);
        self.whole_floats.merge(&other.whole_floats);
    }

    /// Counts of true and false tokens over every value recorded.
    pub fn boolean_counts(&self) -> (usize, usize) {
        (self.true_count, self.forms.boolean - self.true_count)
    }

    /// Heap memory held by decimal-scale and pattern counters.
    pub fn heap_bytes(&self) -> usize {
        self.quality.heap_bytes() + self.patterns.heap_bytes() + self.whole_floats.heap_bytes()
    }

    /// The patterns among every value recorded, ranked for `locale` as
    /// [`detect_patterns`](crate::detect_patterns) ranks a slice of values: a
    /// profile reports them over every value read, not a retained sample.
    pub fn scan_patterns(
        &self,
        locale: Option<crate::types::Locale>,
    ) -> Vec<crate::types::Pattern> {
        self.patterns.detect(self.values_checked(), locale)
    }

    /// The highest-confidence sensitive pattern matched over every value
    /// recorded in this tally, using the same predicate as the
    /// `sensitive_pattern` finding (#1711).
    pub fn sensitive_pattern(&self, locale: Option<crate::types::Locale>) -> Option<String> {
        // A column can hold both forms of a number. No pattern matches a value
        // with its `.0` and without it, so the sum counts each value once.
        let mut patterns = self.patterns.clone();
        patterns.merge(&self.whole_floats);
        patterns.sensitive_pattern(self.values_checked(), locale)
    }

    /// Record the patterns of a whole number held as a float, as the integer
    /// it is. See [`Self::sensitive_pattern`]. `text` is the number as it was
    /// written: an `f64` rounds a long one to a whole number.
    pub(crate) fn record_whole_float(&mut self, text: &str, numeric: NumericToken) {
        // Past 2^53 a float no longer tells neighbouring integers apart.
        if let NumericToken::Float(value) = numeric
            && value.fract() == 0.0
            && value.abs() <= 9_007_199_254_740_992.0
            && is_written_whole(text)
        {
            self.whole_floats
                .record(&(value as i64).to_string(), true, None);
        }
    }

    /// Non-null values recorded in this tally: the denominator of every
    /// `match_percentage` in [`Self::scan_patterns`].
    pub fn values_checked(&self) -> usize {
        self.forms.classified_count()
    }

    /// Values matching `is_integer_token`.
    pub(crate) fn integer_count(&self) -> usize {
        self.integers
    }

    /// Whether the column's recorded values satisfy the digit-code share rule
    /// (`holds_digit_codes` over every value).
    pub(crate) fn holds_digit_codes(&self) -> bool {
        digit_code_rule(self.forms.numeric, self.zero_padded, self.compact_dates)
    }

    /// Mixed date formats and decimal-separator violations counted over every
    /// recorded value.
    #[cfg(test)]
    pub(crate) fn format_violations(&self) -> usize {
        self.quality.format_violations()
    }

    /// Counts in `DATE_FORMAT_NAMES` order over every recorded value.
    pub(crate) fn date_format_counts(&self) -> [usize; DATE_FORMAT_NAMES.len()] {
        self.quality.date_formats
    }

    /// Mergeable forced/ambiguous slash-date order counts over every recorded
    /// value (#1451).
    pub(crate) fn slash_order_counts(&self) -> SlashOrderCounts {
        self.quality.slash_order
    }

    /// Date-shaped values that failed calendar or clock parsing.
    pub(crate) fn invalid_date_shapes(&self) -> usize {
        self.quality.invalid_date_shapes
    }

    /// Format and slash order evidence from valid, date-shaped values.
    pub(crate) fn valid_date_formats(
        &self,
    ) -> ([usize; DATE_FORMAT_NAMES.len()], SlashOrderCounts) {
        let formats = std::array::from_fn(|i| {
            self.quality.date_formats[i] - self.quality.invalid_date_formats[i]
        });
        let slash = SlashOrderCounts {
            day_only_fixed: self.quality.slash_order.day_only_fixed,
            day_only_short: self.quality.slash_order.day_only_short,
            month_only_fixed: self.quality.slash_order.month_only_fixed,
            month_only_short: self.quality.slash_order.month_only_short,
            ..self.quality.valid_other_slash_order
        };
        (formats, slash)
    }

    /// Separator counts over every recorded value that is a number.
    pub(crate) fn decimal_separator_counts(&self) -> SeparatorCounts {
        self.quality.separators
    }

    /// Values with U+FFFD or mojibake artifacts counted over every recorded
    /// value.
    pub(crate) fn encoding_issues(&self) -> usize {
        self.quality.encoding_issues
    }

    /// `(finite_numeric_values, dominant_scale_count)` for precision.
    #[allow(dead_code)]
    pub(crate) fn decimal_scale_summary(&self) -> (usize, usize) {
        self.quality.decimal_scales.summary()
    }

    /// `(finite_numeric_values, dominant_scale, dominant_scale_count)` for precision.
    pub(crate) fn decimal_scale_dominant(&self) -> (usize, usize, usize) {
        self.quality.decimal_scales.dominant_summary()
    }

    /// Counts of rule-checkable numeric values across the six accuracy
    /// rule-bound regions (#788 step 3).
    pub(crate) fn rule_regions(&self) -> [usize; RULE_REGION_COUNT] {
        self.quality.rule_regions
    }

    /// Non-null values accepted by [`crate::analysis::metrics::accuracy::rule_value`]:
    /// the `positive_columns` hint match count and numeric rule denominator.
    pub(crate) fn rule_numeric_count(&self) -> usize {
        self.quality.rule_regions.iter().sum()
    }

    /// Non-null values whose original (untrimmed) text parses as a calendar
    /// date (`value_matches_hint(_, Temporal)`): the `temporal_columns` /
    /// `temporal_pairs` hint match count and date-column parsed count.
    pub fn temporal_match_count(&self) -> usize {
        self.quality.temporal_hint_matches
    }

    /// The counts by lexical class, which a profile reports as
    /// `type_homogeneity`.
    pub fn type_homogeneity(&self) -> TypeHomogeneity {
        self.forms
    }

    /// Of the values counted as text, how many are locale-formatted numbers
    /// ([`is_locale_number_token`]), which a profile reports as
    /// `locale_number_count`.
    pub fn locale_number_count(&self) -> usize {
        self.locale_numbers
    }

    /// Of the values counted as numeric, how many keep a leading zero, which
    /// a profile reports as `zero_padded_count`.
    pub fn zero_padded_count(&self) -> usize {
        self.zero_padded
    }

    /// Of the values counted as numeric, how many are written as one dot
    /// group (`27.977`), which a profile reports as `dot_grouped_count`.
    pub fn dot_grouped_count(&self) -> usize {
        self.dot_grouped
    }

    pub(crate) fn recorded_date_formats(&self) -> std::collections::BTreeMap<String, usize> {
        self.recorded_formats
            .iter()
            .map(|(&name, &count)| (name.to_owned(), count))
            .collect()
    }

    fn extend_epoch_range(&mut self, min: i64, max: i64) {
        let (low, high) = self.epoch_range.get_or_insert((min, max));
        *low = (*low).min(min);
        *high = (*high).max(max);
    }

    /// Keep the count even for mixed readings. A form needs every value of
    /// the column to be a number: an identifier such as `2023010419183`
    /// beside `2023440JH0331` is a code, not a timestamp. For ten or more
    /// values, suppress a nonconstant epoch range packed into at most as many
    /// ticks as rows. This excludes consecutive IDs, but also dense real
    /// samples. Short runs, sparse IDs and phone numbers in range can still
    /// match. A column whose every value is a compact date reads as one even
    /// where the values also fit an epoch window: `2024011512` is a day and
    /// an hour (`YYYYMMDDHH`), and a real epoch column passes the month, day
    /// and hour checks on every value only by chance.
    pub(crate) fn numeric_dates(&self) -> (usize, Option<NumericDateForm>) {
        let n = self.forms.numeric;
        let fully_numeric = n > 0 && n == self.forms.classified_count();
        let form = if !fully_numeric {
            None
        } else if self.compact_dates == n {
            Some(NumericDateForm::CompactDate)
        } else if let Some((min, max)) = self.epoch_range
            && self.epochs == n
            && epoch_form(min) == epoch_form(max)
            && (n < 10 || min == max || (max - min) as u64 >= n as u64)
        {
            epoch_form(min)
        } else {
            None
        };
        (self.compact_dates + self.epochs - self.compact_epochs, form)
    }

    /// The column's type, from the shares of the values counted.
    ///
    /// Numbers come first, unless the values are digit codes; then booleans
    /// (at least 90%) and dates (more than 70%), which no value can be both of,
    /// so their order does not matter. Pure `0`/`1` columns are integers.
    pub fn data_type(&self) -> DataType {
        let counted = self.forms.classified_count();
        if counted == 0 {
            return DataType::String;
        }
        let share = |count: usize| count as f64 / counted as f64;
        // Codes written in digits are text: typed numeric, they get a mean (#814).
        let digit_codes = digit_code_rule(self.forms.numeric, self.zero_padded, self.compact_dates);
        if !digit_codes && self.integers == counted {
            return DataType::Integer;
        }
        // Infinity is a numeric lexical form even though it cannot enter
        // finite statistics, so it counts here, and the profile's
        // `invalid_count` discloses the unusable value.
        if !digit_codes && mostly_numeric(&self.forms) {
            return DataType::Float;
        }
        if share(self.forms.boolean) >= 0.9 {
            return DataType::Boolean;
        }
        // Supported date forms count together, so a column mixing them is
        // still a date column.
        if share(self.inferred_dates) > 0.7 {
            return DataType::Date;
        }
        DataType::String
    }

    /// The type of a column whose source declares it as text
    /// ([`NativeType::declares_text`](dataprof_core::NativeType::declares_text)).
    ///
    /// Numbers stored as text are still typed numeric, but only when every
    /// value is one. The tolerance [`Self::data_type`] has for a few others
    /// reads untyped input: here the declaration says the column may hold
    /// them, so `PMC1234` among numeric identifiers is a value, not a number
    /// that failed to parse (#1551).
    pub fn data_type_of_declared_text(&self) -> DataType {
        match self.data_type() {
            DataType::Float if self.forms.numeric < self.forms.classified_count() => {
                DataType::String
            }
            inferred => inferred,
        }
    }
}

/// Whether more than 80% of the values counted in `forms` are numbers: the
/// share that types a column numeric, tolerating a few others such as "x".
///
/// Consistency asks it too. A column of text can be mostly numbers when its
/// source declared it as text, and its name then says nothing about dates
/// (#1551).
pub(crate) fn mostly_numeric(forms: &TypeHomogeneity) -> bool {
    let counted = forms.classified_count();
    counted > 0 && forms.numeric as f64 / counted as f64 > 0.8
}

/// Whether a value carries one of the date forms `infer_type` counts towards
/// typing a column as [`DataType::Date`].
///
/// Deliberately narrower than `is_date_token`: this set decides the *type*, so
/// widening it changes which columns are dates.
///
/// The streaming engines type their columns from sampled strings and call this
/// directly; the buffered paths reach it through [`infer_type`]. Both decide
/// "is this a date" on the same set, so a file cannot be a date column through
/// one engine and a text column through the other.
pub fn is_inferred_date_token(value: &str) -> bool {
    (may_be_numeric_date_token(value) && DATE_REGEXES.iter().any(|regex| regex.is_match(value)))
        || is_two_digit_year_date(value)
        || is_month_name_date(value)
        || year_month(value).is_some()
}

/// A cheap necessary condition for the numeric regexes, so the regular
/// expressions run only on values that could match one (#788 counts every
/// value). Every pattern in [`DATE_REGEXES`] and in the validation set starts
/// with `\d`, which is Unicode-aware here and lies inside
/// [`char::is_numeric`], and the shortest form, `1/2/2024`, has eight
/// characters, so at least eight bytes.
fn may_be_numeric_date_token(value: &str) -> bool {
    value.len() >= 8 && value.chars().next().is_some_and(char::is_numeric)
}

/// Whether a value has the lexical form of a date in any format dataprof
/// recognizes.
///
/// The union of the forms [`is_inferred_date_token`] scores when typing a column
/// and the numeric forms `is_valid_date_format` accepts when validating one.
/// A value recognized by either path has a date shape.
///
/// Classifying against only one set silently reunites dates with junk: a column
/// of 70% ISO datetimes and 30% junk falls short of the inference threshold, and
/// if the datetimes then fail the date test too, every value lands in the text
/// class and the column reports a perfect consistency score. Reconciling the two
/// sets into one is tracked separately; until then this union is what "looks like
/// a date" means for classification.
pub(crate) fn is_date_token(value: &str) -> bool {
    is_inferred_date_token(value)
        || (may_be_numeric_date_token(value)
            && crate::analysis::metrics::utils::is_valid_date_format(value))
}

/// Whether trimmed, non-null `values` are codes written in digits rather than
/// quantities, so a numeric type would give them a mean (#814).
///
/// Two shapes qualify:
///
/// - At least [`ZERO_PADDED_CODE_PERCENT`] of the numeric values keep a
///   leading zero, such as `007` or a postal code `08001`. No quantity is
///   written that way, but one stray code among many quantities does not make
///   them codes (#788), so the rule is a share. `0` alone is a quantity and
///   does not count.
/// - Every numeric value is a compact calendar day or timestamp (#815).
///
/// Both inference paths, [`infer_type`] and the streaming one, ask this before
/// typing a column numeric, so every engine and input path agrees. A column a
/// source declares numeric (an Arrow integer type) is not re-inferred: it has
/// no leading zeros to see.
pub fn holds_digit_codes<'a>(values: impl IntoIterator<Item = &'a str>) -> bool {
    let mut numeric = 0usize;
    let mut zero_padded = 0usize;
    let mut compact_dates = 0usize;
    for value in values {
        if is_integer_token(value) || value.parse::<f64>().is_ok() {
            numeric += 1;
            if is_zero_padded_digits(value) {
                zero_padded += 1;
            }
            if is_compact_date_token(value) {
                compact_dates += 1;
            }
        }
    }
    digit_code_rule(numeric, zero_padded, compact_dates)
}

/// The share of a column's numeric values, in percent, that must keep a
/// leading zero for the column to be digit codes (#788).
///
/// Postal codes, phone numbers and product codes keep a leading zero on a
/// few percent of their values or more: US ZIP codes of the north-eastern
/// states, Italian CAPs of Lazio, most Italian landlines. A quantity column
/// holds one only as a stray: a single `007` among 40,000 integers is
/// 0.0025%.
pub const ZERO_PADDED_CODE_PERCENT: usize = 1;

/// The digit-code rule of [`holds_digit_codes`] over counts: at least
/// [`ZERO_PADDED_CODE_PERCENT`] of the numeric values zero-padded, or every
/// numeric value a compact date. [`LexicalTally`] applies it to the counts it
/// keeps, so the two can never disagree. Compared in integers, so a share at
/// the threshold is not decided by rounding.
fn digit_code_rule(numeric: usize, zero_padded: usize, compact_dates: usize) -> bool {
    let codes = zero_padded > 0
        && zero_padded.saturating_mul(100) >= numeric.saturating_mul(ZERO_PADDED_CODE_PERCENT);
    codes || (numeric > 0 && compact_dates == numeric)
}

/// Whether one numeric token is a digit code on its own: exactly what
/// `holds_digit_codes([value])` decides for a value already known numeric,
/// without parsing it again.
pub(crate) fn is_digit_code_token(value: &str) -> bool {
    is_zero_padded_digits(value) || is_compact_date_token(value)
}

/// One to three digits without a leading zero, a dot and exactly three
/// digits, after an optional sign: `27.977`, `-1.500`, not `0.500`,
/// `1234.567` or `27.97` (#433). A decimal reading and a thousands-group
/// reading of these values differ by a factor of a thousand.
pub(crate) fn is_dot_grouped_token(value: &str) -> bool {
    let digits = value.strip_prefix(['+', '-']).unwrap_or(value).as_bytes();
    let Some(dot) = digits.iter().position(|&b| b == b'.') else {
        return false;
    };
    let (whole, fraction) = (&digits[..dot], &digits[dot + 1..]);
    (1..=3).contains(&whole.len())
        && whole[0] != b'0'
        && fraction.len() == 3
        && whole.iter().chain(fraction).all(u8::is_ascii_digit)
}

/// `0` followed by one or more ASCII digits, and nothing else.
fn is_zero_padded_digits(value: &str) -> bool {
    value.len() > 1 && value.starts_with('0') && value.bytes().all(|b| b.is_ascii_digit())
}

/// Unix timestamps from 2000 inclusive to 2100 exclusive. The windows
/// are disjoint, so the two endpoints suffice to check a shared scale.
fn epoch_form(value: i64) -> Option<NumericDateForm> {
    use NumericDateForm::*;
    match value {
        946_684_800..4_102_444_800 => Some(EpochSeconds),
        946_684_800_000..4_102_444_800_000 => Some(EpochMilliseconds),
        946_684_800_000_000..4_102_444_800_000_000 => Some(EpochMicroseconds),
        946_684_800_000_000_000..4_102_444_800_000_000_000 => Some(EpochNanoseconds),
        _ => None,
    }
}

const COMPACT_DATE_YEARS: std::ops::Range<u32> = 1800..2200;

/// Whether numeric extrema overlap the magnitude of a compact day or
/// timestamp, including timestamps with fractional seconds.
#[doc(hidden)]
pub fn may_hold_compact_date(min: f64, max: f64) -> bool {
    [10_000.0, 1_000_000.0, 100_000_000.0, 10_000_000_000.0]
        .into_iter()
        .any(|scale| {
            max >= f64::from(COMPACT_DATE_YEARS.start) * scale
                && min < f64::from(COMPACT_DATE_YEARS.end) * scale
        })
}

/// A real day in 1800-2199 as `YYYYMMDD`, optionally followed by the hour
/// (`YYYYMMDDHH`), hour and minute (`YYYYMMDDHHMM`), or hour, minute and
/// second (`YYYYMMDDHHMMSS`, which alone may end with 1-9 fractional digits).
///
/// The year window keeps arbitrary eight-digit numbers out: `10101010` is a
/// valid date in year 1010, and no data this profiler reads dates from then.
fn is_compact_date_token(value: &str) -> bool {
    let digits = value.as_bytes();
    let digits = match digits.len() {
        8 | 10 | 12 | 14 => digits,
        16..=24 if digits[14] == b'.' && digits[15..].iter().all(u8::is_ascii_digit) => {
            &digits[..14]
        }
        _ => return false,
    };
    if !digits.iter().all(u8::is_ascii_digit) {
        return false;
    }
    let number = |range: std::ops::Range<usize>| {
        digits[range]
            .iter()
            .fold(0u32, |n, digit| n * 10 + u32::from(digit - b'0'))
    };
    let year = number(0..4);
    COMPACT_DATE_YEARS.contains(&year)
        && (digits.len() < 10 || number(8..10) < 24)
        && (digits.len() < 12 || number(10..12) < 60)
        && (digits.len() < 14 || number(12..14) < 60)
        && chrono::NaiveDate::from_ymd_opt(year as i32, number(4..6), number(6..8)).is_some()
}

/// Return whether a token is an integer representable by dataprof's signed or
/// unsigned 64-bit integer contract.
///
/// Keep inference and quality validation on this shared predicate: values above
/// `i64::MAX` are valid integer tokens even though they require `u64` to parse.
pub fn is_integer_token(value: &str) -> bool {
    value.parse::<i64>().is_ok() || value.parse::<u64>().is_ok()
}

pub use dataprof_core::is_null_like_token;

pub fn parse_strict_boolean_token(value: &str) -> Option<bool> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("true") {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

/// Classify one trimmed, non-null value into its [`LexicalClass`].
///
/// The precedence matches the order [`infer_type`] tries types on whole columns,
/// so a column that just missed a type threshold reports the same share of
/// matching values that it reported while it still had that type. Integers and
/// fractions share [`LexicalClass::Numeric`] deliberately: `["1.5", "2", "3"]`
/// is one numeric column, not a two-class mixture.
///
/// Dates use `is_date_token`, the union of the forms inference and validation
/// each recognize. Using only the validation set would drop ISO datetimes and
/// dotted dates into `Text` alongside genuine junk.
pub fn lexical_class(value: &str) -> LexicalClass {
    classify(value).class
}

/// The parsed numeric value remembered from lexical classification (#1564),
/// so [`LexicalTally`], [`ParsedNumber`](crate::stats::ParsedNumber) and
/// [`ColumnFingerprint`](crate::stats::canonical_value::ColumnFingerprint)
/// reuse one parse instead of parsing the same cell text again.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum NumericToken {
    None,
    /// Signed 64-bit integer; `negative_zero` records spellings such as `"-0"`
    /// whose `f64` parse is `-0.0`.
    IntegerI64 {
        value: i64,
        negative_zero: bool,
    },
    /// Unsigned 64-bit integer strictly greater than `i64::MAX`.
    IntegerU64(u64),
    /// Floating-point value parsed by `str::parse::<f64>()` (including
    /// non-finite tokens such as `NaN`, `inf`, `-inf`, and overflow).
    Float(f64),
}

/// Lexical classification of one present cell, together with its trimmed
/// slice and any numeric token parsed during classification (#1564).
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct ClassifiedCell<'a> {
    pub class: LexicalClass,
    pub trimmed: &'a str,
    pub numeric: NumericToken,
    pub is_digit_code: bool,
}

/// One value's class and the facts the tally needs beside it, from a single
/// pass: an integer is parsed once, and an inferred date form matched once.
struct Classified {
    class: LexicalClass,
    /// Parsed numeric token when `class == LexicalClass::Numeric`.
    numeric_token: NumericToken,
    /// A date value in a form [`is_inferred_date_token`] accepts.
    inferred_date: bool,
    /// Index into `DATE_FORMAT_NAMES` when matched.
    date_format: Option<usize>,
}

// The quality tally groups short years together and skips some spellings.
// Keep its indices intact and name every lexical date separately here.
fn recorded_date_format(value: &str, quality_index: Option<usize>, parsed: bool) -> &'static str {
    match quality_index {
        Some(0) => return "YYYY-MM-DD",
        Some(MONTH_NAME_FORMAT) => return "month_name",
        Some(YEAR_MONTH_FORMAT) => return "year_month",
        Some(TWO_DIGIT_FORMAT) if value.chars().any(char::is_alphabetic) => return "month_name",
        _ => {}
    }
    let short = quality_index == Some(TWO_DIGIT_FORMAT);
    let timed = usize::from(value.contains(':'));
    let mut parts = value.split(['-', '/', '.']);
    let first = parts.next().expect("split yields one part");
    let year_first = first.chars().count() == 4;
    let names = match value.as_bytes()[first.len()] {
        b'-' if year_first => ["YYYY-MM-DD", "YYYY-MM-DD hh:mm"],
        b'/' if year_first => ["YYYY/MM/DD", "YYYY/MM/DD hh:mm"],
        b'-' if short => ["NN-NN-YY", "NN-NN-YY hh:mm"],
        b'.' if short => ["NN.NN.YY", "NN.NN.YY hh:mm"],
        b'-' => ["NN-NN-YYYY", "NN-NN-YYYY hh:mm"],
        b'.' => ["NN.NN.YYYY", "NN.NN.YYYY hh:mm"],
        _ => {
            // Once a calendar parse succeeds, only a part above twelve
            // can force the order. Invalid dates prove neither order.
            let exceeds_month = |part: &str| part.len() == 2 && part > "12";
            let second = parts.next().expect("slash month or day");
            match (
                parsed && exceeds_month(first),
                parsed && exceeds_month(second),
                short,
            ) {
                (true, _, true) => ["DD/MM/YY", "DD/MM/YY hh:mm"],
                (true, _, false) => ["DD/MM/YYYY", "DD/MM/YYYY hh:mm"],
                (_, true, true) => ["MM/DD/YY", "MM/DD/YY hh:mm"],
                (_, true, false) => ["MM/DD/YYYY", "MM/DD/YYYY hh:mm"],
                (_, _, true) => ["NN/NN/YY", "NN/NN/YY hh:mm"],
                (_, _, false) => ["NN/NN/YYYY", "NN/NN/YYYY hh:mm"],
            }
        }
    };
    names[timed]
}

fn classify(value: &str) -> Classified {
    if let Ok(n) = value.parse::<i64>() {
        return Classified {
            class: LexicalClass::Numeric,
            numeric_token: NumericToken::IntegerI64 {
                value: n,
                negative_zero: n == 0 && value.starts_with('-'),
            },
            inferred_date: false,
            date_format: None,
        };
    }
    if let Ok(n) = value.parse::<u64>() {
        return Classified {
            class: LexicalClass::Numeric,
            numeric_token: NumericToken::IntegerU64(n),
            inferred_date: false,
            date_format: None,
        };
    }
    if let Ok(number) = value.parse::<f64>() {
        return Classified {
            class: LexicalClass::Numeric,
            numeric_token: NumericToken::Float(number),
            inferred_date: false,
            date_format: None,
        };
    }
    // `is_date_token`, with the inferred forms tried first and remembered.
    let inferred_date_index = if may_be_numeric_date_token(value) {
        DATE_REGEXES.iter().position(|regex| regex.is_match(value))
    } else {
        None
    };
    let date_format = match inferred_date_index {
        Some(idx) => (idx < MONTH_NAME_FORMAT).then_some(idx),
        None if is_two_digit_year_date(value) => Some(TWO_DIGIT_FORMAT),
        None if is_month_name_date(value) => Some(MONTH_NAME_FORMAT),
        None if year_month(value).is_some() => Some(YEAR_MONTH_FORMAT),
        None => None,
    };
    let inferred_date = inferred_date_index.is_some() || date_format.is_some();
    let class = if inferred_date
        || (may_be_numeric_date_token(value)
            && crate::analysis::metrics::utils::is_valid_date_format(value))
    {
        LexicalClass::Date
    } else if parse_strict_boolean_token(value).is_some() {
        LexicalClass::Boolean
    } else {
        LexicalClass::Text
    };
    Classified {
        class,
        numeric_token: NumericToken::None,
        inferred_date,
        date_format,
    }
}

/// A cheap necessary condition for [`LOCALE_NUMBER_REGEX`]: an ASCII digit
/// first, after an optional sign.
fn may_be_locale_number(value: &str) -> bool {
    let bytes = value.as_bytes();
    let first = match bytes.first() {
        Some(b'+' | b'-') => bytes.get(1),
        other => other,
    };
    first.is_some_and(u8::is_ascii_digit)
}

/// Distribute `values` across the lexical classes, skipping null-like tokens.
///
/// This is the single classifier behind both the consistency score of a column
/// with no inferred type and the `type_homogeneity` a profile reports, so the
/// two can never disagree about what a column holds.
pub fn classify_lexical_forms<S: AsRef<str>>(values: &[S]) -> TypeHomogeneity {
    classify_lexical_forms_with_matcher(values, &dataprof_core::ColumnNullMatcher::default())
}

/// Distribute `values` across the lexical classes, skipping values matched as
/// null by `matcher`.
#[doc(hidden)]
pub fn classify_lexical_forms_with_matcher<S: AsRef<str>>(
    values: &[S],
    matcher: &dataprof_core::ColumnNullMatcher,
) -> TypeHomogeneity {
    let mut homogeneity = TypeHomogeneity::default();
    for value in values {
        let text = value.as_ref();
        if !matcher.is_text_null(text) {
            homogeneity.record(lexical_class(text.trim()));
        }
    }
    homogeneity
}

/// Whether a trimmed value is a number written with a decimal comma or with
/// digit-group separators, such as `10,50`, `1.234,56`, `1,234.56`,
/// `1'234.56` or `1 234,56` (#433).
///
/// Only [`LexicalClass::Text`] values qualify, so every value this accepts is
/// one [`classify_lexical_forms`] counted as text, and one no statistic read
/// as a number. Which convention a value uses is not decided here: `1,234` is
/// a thousand in one locale and a fraction in another, and either way it was
/// not read as a number.
pub fn is_locale_number_token(value: &str) -> bool {
    // The regex first: almost no value matches it, and `lexical_class` parses
    // and runs the date patterns.
    may_be_locale_number(value)
        && LOCALE_NUMBER_REGEX.is_match(value)
        && lexical_class(value) == LexicalClass::Text
}

/// Count the non-null `values` that [`is_locale_number_token`] accepts.
///
/// Classified over the same values as [`classify_lexical_forms`], so the count
/// is a subset of that result's `text` count.
pub fn count_locale_numbers<S: AsRef<str>>(values: &[S]) -> usize {
    count_locale_numbers_with_matcher(values, &dataprof_core::ColumnNullMatcher::default())
}

/// [`count_locale_numbers`] honouring `matcher`.
#[doc(hidden)]
pub fn count_locale_numbers_with_matcher<S: AsRef<str>>(
    values: &[S],
    matcher: &dataprof_core::ColumnNullMatcher,
) -> usize {
    values
        .iter()
        .map(AsRef::as_ref)
        .filter(|value| !matcher.is_text_null(value) && is_locale_number_token(value.trim()))
        .count()
}

/// Whether a decimal literal names a whole number: no digit but zero is left
/// of its fraction once the exponent has moved the point.
fn is_written_whole(text: &str) -> bool {
    let (mantissa, exponent) = match text.trim().split_once(['e', 'E']) {
        Some((mantissa, exponent)) => match exponent.parse::<i64>() {
            Ok(exponent) => (mantissa, exponent),
            Err(_) => return false,
        },
        None => (text.trim(), 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let fraction = fraction.trim_end_matches('0');
    if exponent >= 0 || !fraction.is_empty() {
        return fraction.len() as i64 <= exponent;
    }
    let zeros = whole.len() - whole.trim_end_matches('0').len();
    zeros as i64 >= exponent.saturating_neg()
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_rounded_fraction_is_not_a_whole_number() {
        for (text, whole) in [
            ("4111111111111111.0", true),
            ("4111111111111111.", true),
            ("4111111111111111.000", true),
            ("4111111111111111.1", false),
            ("4.111111111111111e15", true),
            ("4.1111111111111111e15", false),
            ("41111111111111110e-1", true),
            ("41111111111111111e-1", false),
            ("41111111111111110.1e-1", false),
            ("1e99999999999999999999", false),
        ] {
            assert_eq!(super::is_written_whole(text), whole, "{text}");
        }
    }

    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn each_value_lands_in_exactly_one_class() {
        for (value, expected) in [
            ("42", LexicalClass::Numeric),
            ("-1.5", LexicalClass::Numeric),
            (u64::MAX.to_string().as_str(), LexicalClass::Numeric),
            ("2024-01-15", LexicalClass::Date),
            ("2024-01-15T10:30:00", LexicalClass::Date),
            ("15.01.2024", LexicalClass::Date),
            ("true", LexicalClass::Boolean),
            ("FALSE", LexicalClass::Boolean),
            ("junk0", LexicalClass::Text),
            ("N/A", LexicalClass::Text),
        ] {
            assert_eq!(lexical_class(value), expected, "{value}");
        }
    }

    #[test]
    fn compact_timestamp_tokens() {
        for token in [
            "18000101000000",
            "21991231235959.1",
            "20240229235959.123456789",
        ] {
            assert!(is_compact_date_token(token), "{token}");
        }
        for token in [
            "20230229000000",
            "20240101240000",
            "20240101006000",
            "20240101000060",
            "20240101000000.",
            "20240101000000.1234567890",
            "20240101000000.1x",
        ] {
            assert!(!is_compact_date_token(token), "{token}");
        }
    }

    #[test]
    fn compact_hour_and_minute_tokens() {
        for token in ["2024011500", "2024011523", "202401152359", "180001010000"] {
            assert!(is_compact_date_token(token), "{token}");
        }
        for token in [
            "2024011524",
            "202401152360",
            "2024013100x",
            "1705312200",
            "17991231235",
            "20240115.5",
            "2024011500.5",
        ] {
            assert!(!is_compact_date_token(token), "{token}");
        }
        // Hourly stamps are in the epoch-seconds window too: read as compact,
        // counted once.
        let hours: Vec<String> = (0..24).map(|h| format!("20240115{h:02}")).collect();
        let tally = LexicalTally::from_values(&hours);
        assert_eq!(
            tally.numeric_dates(),
            (24, Some(NumericDateForm::CompactDate))
        );
    }

    #[test]
    fn compact_counts_merge() {
        let mut tally = LexicalTally::from_values(&["20240115"]);
        tally.merge(&LexicalTally::from_values(&["20240229"]));
        assert_eq!(
            tally.numeric_dates(),
            (2, Some(NumericDateForm::CompactDate))
        );
    }

    #[test]
    fn epoch_counts_merge() {
        let mut tally = LexicalTally::from_values(&["946684800"]);
        tally.merge(&LexicalTally::from_values(&["4102444799"]));
        assert_eq!(
            tally.numeric_dates(),
            (2, Some(NumericDateForm::EpochSeconds))
        );
        tally.merge(&LexicalTally::from_values(&["946684800000"]));
        assert_eq!(tally.numeric_dates(), (3, None));
        // One value that is not a number keeps the count and drops the form.
        let mut mixed = LexicalTally::from_values(&["1705312200", "2023440JH0331"]);
        assert_eq!(mixed.numeric_dates(), (1, None));
        mixed = LexicalTally::from_values(&["20240115", "20240116", "pending"]);
        assert_eq!(mixed.numeric_dates(), (2, None));
        for start in [1_100_000_000, 2_000_000_000] {
            let ids: Vec<_> = (start..start + 60).map(|id| id.to_string()).collect();
            let mut tally = LexicalTally::from_values(&ids[30..]);
            tally.merge(&LexicalTally::from_values(&ids[..30]));
            assert_eq!(tally.numeric_dates(), (60, None));
        }
    }

    #[test]
    fn digit_codes_are_text_and_quantities_stay_numeric() {
        let strings = |values: &[&str]| values.iter().map(|v| v.to_string()).collect::<Vec<_>>();

        // #814: a leading zero anywhere, or every value a YYYYMMDD date.
        for codes in [
            &["00123", "00456", "01234", "09999"][..],
            &["28013", "08001", "41001"],
            &["20240115", "20240216", "19991231"],
            &["0612345678", "3471234567"],
            &["007", "12", "N/A"],
            &["20240115", "", "null"],
        ] {
            assert_eq!(infer_type(&strings(codes)), DataType::String, "{codes:?}");
        }

        for (quantities, expected) in [
            (&["0", "1", "10", "250"][..], DataType::Integer),
            (&["12345678", "20240115"], DataType::Integer),
            (&["20241315", "20240230"], DataType::Integer),
            (&["17991231", "22000101"], DataType::Integer),
            (&["0.5", "0.25", "12"], DataType::Float),
            (&["-01", "-02", "3"], DataType::Integer),
        ] {
            assert_eq!(infer_type(&strings(quantities)), expected, "{quantities:?}");
        }
    }

    #[test]
    fn a_tally_merged_from_parts_is_the_tally_of_the_whole() {
        // Zero-padded codes past the share in the second part type the whole
        // column as codes, however the column was split (#788).
        let values = [
            "12",
            " 34 ",
            "null",
            "1.234,56",
            "2024-01-15",
            "true",
            "007",
            "20240115",
            "junk",
            "",
        ];
        let whole = LexicalTally::from_values(&values);
        for split in 0..=values.len() {
            let (left, right) = values.split_at(split);
            let mut merged = LexicalTally::from_values(right);
            merged.merge(&LexicalTally::from_values(left));
            assert_eq!(merged, whole, "split at {split}");
        }
        assert_eq!(whole.type_homogeneity(), classify_lexical_forms(&values));
        assert_eq!(whole.locale_number_count(), count_locale_numbers(&values));
        assert_eq!(whole.data_type(), DataType::String);

        let mut quantities = LexicalTally::from_values(&["12", "34"]);
        assert_eq!(quantities.data_type(), DataType::Integer);
        quantities.merge(&LexicalTally::from_values(&["007"]));
        assert_eq!(quantities.data_type(), DataType::String);
        assert_eq!(quantities.zero_padded_count(), 1);
    }

    #[test]
    fn recorded_formats_cover_every_date_and_merge() {
        let cases = [
            ("2026-1-2", "YYYY-MM-DD"),
            ("2026/1/2", "YYYY/MM/DD"),
            ("1/13/2026", "MM/DD/YYYY"),
            ("13/1/2026", "DD/MM/YYYY"),
            ("1/2/2026", "NN/NN/YYYY"),
            ("31/31/2026", "NN/NN/YYYY"),
            ("13-1-2026", "NN-NN-YYYY"),
            ("13.1.2026", "NN.NN.YYYY"),
            ("1/13/26", "MM/DD/YY"),
            ("13/1/26", "DD/MM/YY"),
            ("1/2/26", "NN/NN/YY"),
            ("13-01-26", "NN-NN-YY"),
            ("13.01.26", "NN.NN.YY"),
            ("13-01-26 8:30", "NN-NN-YY hh:mm"),
            ("13.01.26 8:30", "NN.NN.YY hh:mm"),
            ("1/13/26 8:30", "MM/DD/YY hh:mm"),
            ("13/1/26 8:30", "DD/MM/YY hh:mm"),
            ("1/2/26 8:30", "NN/NN/YY hh:mm"),
            ("15-Jan-26", "month_name"),
            ("January 15, 2026", "month_name"),
            ("2026-01", "year_month"),
            ("2026-01-15T10:20:30Z", "YYYY-MM-DD hh:mm"),
            ("2026-01-15 10:20", "YYYY-MM-DD hh:mm"),
            ("1/15/2026 8:30", "MM/DD/YYYY hh:mm"),
            ("15/1/2026 8:30", "DD/MM/YYYY hh:mm"),
            ("1/2/2026 8:30", "NN/NN/YYYY hh:mm"),
            ("15-1-2026 8:30", "NN-NN-YYYY hh:mm"),
            ("15.1.2026 8:30", "NN.NN.YYYY hh:mm"),
            ("2026/1/15 8:30", "YYYY/MM/DD hh:mm"),
        ];
        let mut wrong = vec![];
        let mut merged = LexicalTally::default();
        for (value, name) in cases.into_iter().rev() {
            let one = LexicalTally::from_values(&[value]);
            if one.recorded_formats.get(name) != Some(&1) {
                wrong.push((value, name, one.recorded_date_formats()));
            }
            merged.merge(&one);
        }
        assert!(wrong.is_empty(), "{wrong:?}");
        let whole = LexicalTally::from_values(&cases.map(|(v, _)| v));
        assert_eq!(whole.recorded_formats, merged.recorded_formats);
        assert_eq!(
            whole.recorded_formats.values().sum::<usize>(),
            whole.type_homogeneity().date
        );
    }

    #[test]
    fn dot_grouped_tokens_are_one_to_three_digits_a_dot_and_three() {
        for value in ["27.977", "1.500", "999.999", "-1.205", "+12.990"] {
            assert!(is_dot_grouped_token(value), "{value}");
        }
        for value in [
            "0.500",
            "1234.567",
            "27.97",
            "27.9770",
            "27977",
            "1.205.000",
            "-0.500",
            ".977",
            "27.",
            "2a.977",
            "27.97a",
            "--1.500",
        ] {
            assert!(!is_dot_grouped_token(value), "{value}");
        }
        let tally = LexicalTally::from_values(&["27.977", "1.5", "0.500", "abc", "519.779"]);
        assert_eq!(tally.dot_grouped_count(), 2);
    }

    #[test]
    fn zero_padded_values_make_codes_from_one_percent_of_the_numbers() {
        // #788: one stray code among quantities no longer retypes the column;
        // a share of them still does. 99 quantities and one code is exactly
        // 1%; 100 quantities and one code is just under.
        let quantities = |count: usize| (1..=count).map(|n| n.to_string());
        let at: Vec<String> = quantities(99).chain(["007".to_string()]).collect();
        let under: Vec<String> = quantities(100).chain(["007".to_string()]).collect();
        let tally = LexicalTally::from_values(&at);
        assert_eq!(
            (tally.data_type(), tally.zero_padded_count()),
            (DataType::String, 1)
        );
        let tally = LexicalTally::from_values(&under);
        assert_eq!(
            (tally.data_type(), tally.zero_padded_count()),
            (DataType::Integer, 1)
        );
        // The sample-reading predicate applies the same rule.
        assert!(holds_digit_codes(at.iter().map(String::as_str)));
        assert!(!holds_digit_codes(under.iter().map(String::as_str)));
        // Text values do not count towards the share: half the numbers are codes.
        assert_eq!(
            infer_type(&["007".into(), "12".into(), "N/A".into()]),
            DataType::String
        );
    }

    #[test]
    fn classification_counts_only_non_null_values() {
        // Null-like tokens are absence, not a lexical form: counting them would
        // make a sparse numeric column look mixed.
        let values = ["1", "2", "", "null", "NaN", "junk", "2024-01-15"].map(String::from);

        let counts = classify_lexical_forms(&values);

        assert_eq!(counts.numeric, 2);
        assert_eq!(counts.date, 1);
        assert_eq!(counts.text, 1);
        assert_eq!(counts.classified_count(), 4);
    }

    #[test]
    fn classification_matches_the_consistency_score_it_shares_a_classifier_with() {
        // 800 integers and 200 junk values: the shape from #544. The dominant
        // share and the consistency score of the same column are one number,
        // computed once, so the flag and the score can never disagree.
        let values: Vec<String> = (0..800)
            .map(|i| (1000 + i).to_string())
            .chain((0..200).map(|i| format!("junk{i}")))
            .collect();

        let counts = classify_lexical_forms(&values);

        assert_eq!(counts.dominant(), Some((LexicalClass::Numeric, 800)));
        assert_eq!(counts.dominant_share(), Some(0.8));
    }

    #[test]
    fn a_column_of_only_nulls_is_classified_and_holds_nothing() {
        let values = ["", "   ", "NULL"].map(String::from);

        // Not the same as "never classified": the caller can tell the two apart
        // because one is `Some` and the other is absent from the profile.
        assert_eq!(classify_lexical_forms(&values), TypeHomogeneity::default());
    }

    #[test]
    fn locale_formatted_numbers_are_recognized_and_nothing_else_is() {
        for value in [
            "10,50",
            "-0,5",
            "+3,14",
            "1,234",
            "1.234,56",
            "1.234.567",
            "12.345.678,9",
            "1,234.56",
            "1,234,567",
            "12,34,567",
            "1,00,000.50",
            "1'234.56",
            "1\u{2019}234,5",
            "1 234,56",
            "1\u{A0}234,56",
            "1\u{202F}234.5",
        ] {
            assert!(is_locale_number_token(value), "{value:?} not recognized");
            assert_eq!(lexical_class(value), LexicalClass::Text, "{value:?}");
        }

        for value in [
            // Read as numbers already: not text, so not a missed number.
            "1.234",
            "10.50",
            "1234",
            "-7",
            "1e3",
            // Dates and other dotted or grouped forms.
            "15.01.2024",
            "2024-01-15",
            "1.2.3",
            "192.168.1.1",
            // Space grouping without decimals is a phone number or a code as
            // often as it is an integer.
            "333 123 456",
            "1 234",
            // Malformed grouping and separators without digits.
            "1,2,3",
            "1,23,4",
            "123,45,678",
            "1.23,4",
            ",5",
            "5,",
            "1,,5",
            // Not ASCII digits.
            "\u{0661},\u{0665}",
            // Units, currencies and other text around a number are out of
            // scope for this recognizer.
            "10,50 EUR",
            "\u{20AC} 10,50",
            "10,5%",
            "junk",
        ] {
            assert!(!is_locale_number_token(value), "{value:?} recognized");
        }
    }

    #[test]
    fn locale_numbers_are_counted_among_the_text_values_only() {
        let values = [
            "1.234,56",
            " 10,50 ",
            "",
            "null",
            "1.234",
            "12",
            "junk",
            "15.01.2024",
        ]
        .map(String::from);

        assert_eq!(count_locale_numbers(&values), 2);
        // The same values `classify_lexical_forms` puts in `text`, and no more.
        assert_eq!(classify_lexical_forms(&values).text, 3);
    }

    #[test]
    fn test_infer_integer() {
        let data = vec!["1".to_string(), "2".to_string(), "3".to_string()];
        assert!(matches!(infer_type(&data), DataType::Integer));
    }

    #[test]
    fn test_infer_float() {
        let data = vec!["1.5".to_string(), "2.3".to_string(), "3.7".to_string()];
        assert!(matches!(infer_type(&data), DataType::Float));
    }

    #[test]
    fn test_infer_mixed_numeric_as_float() {
        // Mix of integers and floats should be detected as Float
        let data = vec!["1".to_string(), "2.5".to_string(), "3".to_string()];
        assert!(matches!(infer_type(&data), DataType::Float));
    }

    #[test]
    fn test_infer_unsigned_integer_beyond_i64() {
        let data = vec![
            u64::MAX.to_string(),
            (u64::MAX - 1).to_string(),
            (i64::MAX as u64 + 1).to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Integer));
    }

    #[test]
    fn test_infer_non_finite_numeric_tokens_as_float() {
        let data = vec![
            "1.0".to_string(),
            "Infinity".to_string(),
            "-inf".to_string(),
            "2.0".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Float));
    }

    #[test]
    fn test_infer_date_iso() {
        let data = vec![
            "2023-01-15".to_string(),
            "2023-02-20".to_string(),
            "2023-03-25".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Date));
    }

    #[test]
    fn test_infer_date_european_slash() {
        let data = vec![
            "15/01/2023".to_string(),
            "20/02/2023".to_string(),
            "25/03/2023".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Date));
    }

    #[test]
    fn test_infer_date_european_dash() {
        let data = vec![
            "15-01-2023".to_string(),
            "20-02-2023".to_string(),
            "25-03-2023".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Date));
    }

    #[test]
    fn test_infer_date_european_dot() {
        let data = vec![
            "15.01.2023".to_string(),
            "20.02.2023".to_string(),
            "25.03.2023".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Date));
    }

    #[test]
    fn test_infer_date_threshold() {
        // 71.4% dates (5 out of 7), should still be detected as Date (threshold > 70%)
        let data = vec![
            "2023-01-15".to_string(),
            "2023-02-20".to_string(),
            "2023-03-25".to_string(),
            "2023-04-30".to_string(),
            "2023-05-15".to_string(),
            "not a date".to_string(),
            "also not".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Date));
    }

    #[test]
    fn test_infer_mixed_date_formats() {
        let data = vec![
            "2024-01-15".to_string(),
            "15/01/2024".to_string(),
            "2024-01-16".to_string(),
            "16-01-2024".to_string(),
            "2024-01-17".to_string(),
            "2024-01-18".to_string(),
            "2024/01/19".to_string(),
            "19/01/2024".to_string(),
            "".to_string(),
            "2024-01-20".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Date));
    }

    #[test]
    fn test_infer_iso_datetime() {
        let data = vec![
            "2024-01-15T10:00:00".to_string(),
            "2024-01-15T10:15:00".to_string(),
            "2024-01-15T10:30:00".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Date));
    }

    #[test]
    fn test_infer_string() {
        let data = vec!["hello".to_string(), "world".to_string()];
        assert!(matches!(infer_type(&data), DataType::String));
    }

    #[test]
    fn test_infer_empty_data() {
        let data: Vec<String> = vec![];
        assert!(matches!(infer_type(&data), DataType::String));
    }

    #[test]
    fn test_infer_all_empty_strings() {
        let data = vec!["".to_string(), "".to_string(), "".to_string()];
        assert!(matches!(infer_type(&data), DataType::String));
    }

    #[test]
    fn test_infer_whitespace_handling() {
        // Integers with leading/trailing whitespace
        let data = vec![" 1 ".to_string(), "  2".to_string(), "3  ".to_string()];
        assert!(matches!(infer_type(&data), DataType::Integer));
    }

    #[test]
    fn test_infer_whitespace_only_strings() {
        let data = vec!["  ".to_string(), "\t".to_string(), " \n ".to_string()];
        assert!(matches!(infer_type(&data), DataType::String));
    }

    #[test]
    fn test_infer_dates_with_whitespace() {
        let data = vec![
            " 2023-01-15 ".to_string(),
            "  2023-02-20".to_string(),
            "2023-03-25  ".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Date));
    }

    #[test]
    fn test_infer_floats_with_whitespace() {
        let data = vec![
            " 1.5 ".to_string(),
            "  2.3".to_string(),
            "3.7  ".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Float));
    }

    #[test]
    fn test_infer_mixed_non_numeric() {
        // Mix of different non-numeric types should be String
        let data = vec![
            "hello".to_string(),
            "123abc".to_string(),
            "2023".to_string(), // This looks like a year but alone is an integer
        ];
        assert!(matches!(infer_type(&data), DataType::String));
    }

    #[test]
    fn test_infer_boolean_lowercase() {
        let data = vec![
            "true".to_string(),
            "false".to_string(),
            "true".to_string(),
            "false".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Boolean));
    }

    #[test]
    fn test_infer_boolean_titlecase() {
        let data = vec!["True".to_string(), "False".to_string(), "True".to_string()];
        assert!(matches!(infer_type(&data), DataType::Boolean));
    }

    #[test]
    fn test_infer_boolean_uppercase() {
        let data = vec!["TRUE".to_string(), "FALSE".to_string(), "TRUE".to_string()];
        assert!(matches!(infer_type(&data), DataType::Boolean));
    }

    #[test]
    fn test_infer_boolean_yes_no() {
        let data = vec!["yes".to_string(), "no".to_string(), "yes".to_string()];
        assert!(matches!(infer_type(&data), DataType::String));
    }

    #[test]
    fn test_infer_boolean_mixed_case() {
        let data = vec![
            "True".to_string(),
            "false".to_string(),
            "TRUE".to_string(),
            "False".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Boolean));
    }

    #[test]
    fn test_infer_boolean_with_whitespace() {
        let data = vec![
            " true ".to_string(),
            "  false".to_string(),
            "true  ".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Boolean));
    }

    #[test]
    fn test_infer_boolean_threshold() {
        // 90% threshold: 9 of 10 are boolean → should detect
        let data = vec![
            "true".to_string(),
            "false".to_string(),
            "true".to_string(),
            "false".to_string(),
            "true".to_string(),
            "false".to_string(),
            "true".to_string(),
            "false".to_string(),
            "true".to_string(),
            "maybe".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Boolean));
    }

    #[test]
    fn test_infer_not_boolean_below_threshold() {
        // Only 50% are boolean → should be String
        let data = vec![
            "true".to_string(),
            "false".to_string(),
            "hello".to_string(),
            "world".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::String));
    }

    #[test]
    fn test_infer_pure_01_stays_integer() {
        // Pure 0/1 columns should remain Integer, not Boolean
        let data = vec![
            "0".to_string(),
            "1".to_string(),
            "0".to_string(),
            "1".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Integer));
    }

    #[test]
    fn test_infer_boolean_with_null_like_tokens() {
        let data = vec![
            "true".to_string(),
            "FALSE".to_string(),
            "null".to_string(),
            "NULL".to_string(),
            "nan".to_string(),
            "NaN".to_string(),
            "".to_string(),
        ];
        assert!(matches!(infer_type(&data), DataType::Boolean));
    }

    #[test]
    fn test_date_regex_patterns_are_valid() {
        // Validate that all hardcoded regex patterns compile successfully
        // This test will fail at initialization if any pattern is invalid
        assert_eq!(DATE_REGEXES.len(), 15);
    }

    #[test]
    fn year_month_recognition_agrees_with_classification() {
        for value in [
            "2026-09",
            "2026/09",
            "09/2026",
            "09-2026",
            "Sep-2026",
            "MÄRZ 2026",
            "FÉVR. 2026",
            "settembre 2026",
        ] {
            assert!(is_inferred_date_token(value), "{value}");
            assert_eq!(classify_lexical_forms(&[value]).date, 1, "{value}");
        }
        for value in [
            "2026-9",
            "9/2026",
            "09.2026",
            "2026.09",
            "00/2026",
            "2026-00",
            "2019-20",
            "2026-09-",
            "09/2026/",
            "202609",
            "2026",
            "12026-09",
            "+2026-09",
            "-2026-09",
            "Sep- 2026",
            "Sep 26",
            "09/26",
        ] {
            assert!(!is_date_token(value), "{value}");
            assert_eq!(classify_lexical_forms(&[value]).date, 0, "{value}");
        }
        for month in 13..=99 {
            assert!(!is_date_token(&format!("2026-{month}")));
        }
    }

    #[test]
    fn test_is_inferred_date_token() {
        // Test various date formats
        assert!(is_inferred_date_token("2024-01-15"));
        assert!(is_inferred_date_token("15/01/2024"));
        assert!(is_inferred_date_token("15-01-2024"));
        assert!(is_inferred_date_token("2024/01/15"));
        assert!(is_inferred_date_token("15.01.2024"));
        assert!(is_inferred_date_token("2024-01-15T10:30:00"));

        // Test non-dates
        assert!(!is_inferred_date_token("not a date"));
        assert!(!is_inferred_date_token("12345"));
        assert!(!is_inferred_date_token("user@example.com"));
    }

    /// The streaming engines type their columns through `is_inferred_date_token`
    /// and the buffered ones through `infer_type`. Both read the same set, so
    /// the forms one accepts are exactly the forms the other accepts.
    #[test]
    fn inferred_date_token_accepts_offsets_and_rejects_what_chrono_cannot_parse() {
        for value in [
            // Forms the streaming engines' old private list missed, so a column
            // of them used to be a date through the buffered engines and text
            // through streaming.
            "2024-01-15T10:30:00Z",
            "2024-01-15T10:30:00+02:00",
            "2024-01-15T10:30:00.500-05:00",
            "2024-01-15 10:30:00",
            "15/01/2024 10:30:00",
            // Minutes without seconds, other dates with a time, and the
            // offsets RFC 3339 leaves out (#815).
            "2024-01-15T10:30",
            "2024-01-15 10:30",
            "2024-01-15T10:30Z",
            "2024-01-15 10:30-05",
            "15/01/2024 10:30",
            "15-01-2024 10:30",
            "15-01-2024 10:30:00",
            "15.01.2024 10:30",
            "15.01.2024 10:30:00",
            "2024/01/15 10:30",
            "2024/01/15 10:30:00",
            "2024-01-15 10:30:00+00",
            "2024-01-15T10:30:00+0200",
            "2024-01-15T10:30:00.5+0200",
            // A one-digit day, month or hour, as US and spreadsheet exports
            // write them (#815).
            "1/2/2024",
            "12/31/2024",
            "2024-1-5",
            "1-2-2024",
            "2024/1/5",
            "5.1.2024",
            "1/5/2024 8:30",
            "1/5/2024 18:30:00",
            "15.1.2024 9:30",
            "2024/1/5 8:30",
            // Forms both lists always shared.
            "2024-01-15",
            "15.01.2024",
        ] {
            assert!(
                is_inferred_date_token(value),
                "{value:?} should be an inferred date"
            );
        }

        for value in [
            // The old list's ISO datetime pattern was unanchored, so it typed
            // these as dates and then failed to parse a single one of them.
            "2024-01-15T10:",
            "2024-01-15T10:30:00 (UTC)",
            // Offsets chrono rejects as out of range or malformed. A grammar
            // that took these would type the column `Date` and then fail to
            // parse a value of it.
            "2024-01-15T10:30:00+24:00",
            "2024-01-15T10:30:00+24",
            "2024-01-15T10:30:00+99:99",
            "2024-01-15T10:30:00-00:60",
            "2024-01-15T10:30:00+0060",
            "2024-01-15T10:30:00+1",
            "2024-01-15T10:30:00+000",
            // A fraction needs seconds; only the ISO forms take one or an offset.
            "2024-01-15T10:30.5",
            "15/01/2024 10:30:00.5",
            "15.01.2024 10:30Z",
            "15-01-2024 10:30+01:00",
            // A time needs an hour and two-digit minutes, after a space; the
            // ISO forms keep a two-digit hour.
            "15.01.2024 10",
            "15.01.2024T10:30",
            "1/5/2024 8:3",
            "2024-01-15 8:30",
            // A day or month has at most two digits, a year two or four.
            "123/1/2024",
            "1/2/234",
            "2024-1-5T10:30",
            "not a date",
        ] {
            assert!(
                !is_inferred_date_token(value),
                "{value:?} should not be an inferred date"
            );
        }
    }

    /// Every date pattern dataprof recognizes, paired with an example of it.
    ///
    /// Keyed by regex source rather than by example, because the two sets
    /// overlap: the lenient `^\d{1,2}/\d{1,2}/\d{4}$` also matches `15/01/2024`,
    /// so a table checked only by "some example matches this pattern" stays green
    /// when a pattern is added or its example deleted. Pinning the pattern set
    /// makes any change to either set fail here until this table is updated.
    ///
    /// The four patterns the two sets share appear once, so this is the union.
    const DATE_FORM_EXAMPLES: [(&str, &str); 15] = [
        (r"^\d{4}-\d{2}-\d{2}$", "2024-01-15"),
        (r"^\d{2}/\d{2}/\d{4}$", "15/01/2024"),
        (r"^\d{2}-\d{2}-\d{4}$", "15-01-2024"),
        (r"^\d{4}/\d{2}/\d{2}$", "2024/01/15"),
        (r"^\d{2}\.\d{2}\.\d{4}$", "15.01.2024"),
        (
            r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[Zz]|[+-](?:[01]\d|2[0-3])(?::?[0-5]\d)?)?$",
            "2024-01-15 10:30:00.5+02:00",
        ),
        (
            r"^\d{1,2}/\d{1,2}/\d{4} \d{1,2}:\d{2}(?::\d{2})?$",
            "1/5/2024 8:30",
        ),
        (
            r"^\d{1,2}-\d{1,2}-\d{4} \d{1,2}:\d{2}(?::\d{2})?$",
            "15-01-2024 10:30",
        ),
        (
            r"^\d{1,2}\.\d{1,2}\.\d{4} \d{1,2}:\d{2}(?::\d{2})?$",
            "15.1.2024 9:30:00",
        ),
        (
            r"^\d{4}/\d{1,2}/\d{1,2} \d{1,2}:\d{2}(?::\d{2})?$",
            "2024/01/15 10:30",
        ),
        (r"^\d{1,2}/\d{1,2}/\d{4}$", "1/2/2024"),
        (r"^\d{4}-\d{1,2}-\d{1,2}$", "2024-1-5"),
        (r"^\d{1,2}-\d{1,2}-\d{4}$", "1-2-2024"),
        (r"^\d{4}/\d{1,2}/\d{1,2}$", "2024/1/5"),
        (r"^\d{1,2}\.\d{1,2}\.\d{4}$", "5.1.2024"),
    ];

    #[test]
    fn month_name_shapes_reach_inference_and_lexical_classification() {
        let dates = ["1 Jan 2024", "31 Feb 2024", "1. MÄRZ 2024", "Jan 1, 2024"];
        assert!(dates.iter().all(|value| is_inferred_date_token(value)));
        assert_eq!(LexicalTally::from_values(&dates).type_homogeneity().date, 4);
    }

    #[test]
    fn month_names_have_their_own_format_tally() {
        let values = ["2024-01-15", "2024-01-16", "17 janvier 2024"];
        assert_eq!(
            LexicalTally::from_values(&values).date_format_counts(),
            [2, 0, 0, 0, 1, 0, 0]
        );
    }

    #[test]
    fn is_date_token_accepts_every_form_either_regex_set_recognizes() {
        // The two sets exist for different jobs — one types a column, the other
        // validates its values — and neither contains the other. When they were
        // used independently a column of clean ISO datetimes was typed `Date` on
        // one set and then failed every value against the other, scoring 0%
        // consistency. `is_date_token` is the union both jobs now share.
        let validation = &crate::analysis::metrics::utils::DATE_VALIDATION_REGEXES;
        let recognized: BTreeSet<&str> = DATE_REGEXES
            .iter()
            .chain(validation.iter())
            .map(|regex| regex.as_str())
            .collect();
        let covered: BTreeSet<&str> = DATE_FORM_EXAMPLES
            .iter()
            .map(|(pattern, _)| *pattern)
            .collect();

        // Adding, removing, or editing a pattern in either set fails here until
        // this table is updated, so no date form can arrive without an example.
        assert_eq!(
            recognized, covered,
            "the recognized date patterns and the examples below have diverged"
        );

        for (pattern, example) in DATE_FORM_EXAMPLES {
            let regex = DATE_REGEXES
                .iter()
                .chain(validation.iter())
                .find(|regex| regex.as_str() == pattern)
                .expect("checked by the set equality above");
            assert!(
                regex.is_match(example),
                "{example:?} is not an example of {pattern}"
            );
            assert!(
                is_date_token(example),
                "{example:?} is a recognized date form but is_date_token rejects it"
            );
        }
    }

    #[test]
    fn the_pre_filters_never_change_an_answer() {
        // The cheap checks in front of the regular expressions (#788) must
        // only skip values no pattern matches: Unicode digits included, since
        // `\d` is Unicode-aware here.
        let unfiltered_inferred = |v: &str| DATE_REGEXES.iter().any(|r| r.is_match(v));
        let unfiltered_date = |v: &str| {
            unfiltered_inferred(v)
                || crate::analysis::metrics::utils::DATE_VALIDATION_REGEXES
                    .iter()
                    .any(|r| r.is_match(v))
        };
        let unfiltered_locale = |v: &str| {
            LOCALE_NUMBER_REGEX.is_match(v)
                && (if is_integer_token(v) || v.parse::<f64>().is_ok() {
                    false
                } else {
                    !unfiltered_date(v) && parse_strict_boolean_token(v).is_none()
                })
        };
        let mut values: Vec<String> = DATE_FORM_EXAMPLES
            .iter()
            .map(|(_, example)| example.to_string())
            .collect();
        values.extend(
            [
                "1/2/2024",
                "1/2/202",
                "\u{0662}\u{0660}\u{0662}\u{0664}-\u{0660}\u{0661}-\u{0661}\u{0665}",
                "\u{FF12}\u{FF10}\u{FF12}\u{FF14}-01-15",
                "x2024-01-15",
                "2024-01-15x",
                "user 12",
                "1.234,56",
                "+1.234,56",
                "-10,50",
                "+",
                "-",
                "",
                "10,50 EUR",
                "\u{20AC}10,50",
                "1 234,56",
                "true",
                "007",
            ]
            .map(String::from),
        );
        for value in &values {
            let v = value.as_str();
            assert_eq!(is_inferred_date_token(v), unfiltered_inferred(v), "{v:?}");
            assert_eq!(is_date_token(v), unfiltered_date(v), "{v:?}");
            assert_eq!(is_locale_number_token(v), unfiltered_locale(v), "{v:?}");
        }
    }

    #[test]
    fn a_value_that_is_not_a_date_is_not_a_date_token() {
        // The union must not become a predicate that accepts anything; a date
        // column full of malformed values still has to lose consistency.
        for value in [
            "not-a-date",
            "2024",
            "15/01",
            "2024-13-45x",
            "",
            "junk1",
            "10:30:00",
        ] {
            assert!(!is_date_token(value), "{value:?} was accepted as a date");
        }
    }

    #[test]
    fn tally_merge_matches_whole_for_consistency_and_precision_counters() {
        let values = [
            "42",
            "007",
            "20240115",
            "12.30",
            "12.345",
            "1.5e-20",
            "1.5e-20",
            "inf",
            "NaN",
            "NA",
            "2024-03-15",
            "15/03/2024",
            "15-03-2024",
            "2024/03/15",
            "2024-03-15T12:00:00.5Z",
            "true",
            "false",
            "1,234.56",
            "10,50",
            "10.50",
            "Caf\u{00c3}\u{00a9}",
            "bad\u{FFFD}utf8",
            "plain text",
            "",
        ];
        let whole = LexicalTally::from_values(&values);
        for split in [0, 1, 5, 11, 17, values.len()] {
            let mut left = LexicalTally::from_values(&values[..split]);
            let right = LexicalTally::from_values(&values[split..]);
            left.merge(&right);
            assert_eq!(left, whole, "split at {split}");
            assert_eq!(left.format_violations(), whole.format_violations());
            assert_eq!(left.encoding_issues(), whole.encoding_issues());
            assert_eq!(left.decimal_scale_summary(), whole.decimal_scale_summary());
        }
    }

    #[test]
    fn many_distinct_large_scales_keep_an_exact_mode_in_any_merge_order() {
        // 1,024 distinct scales above the inline bins, then 2,000 values at
        // one more scale: that last scale is the mode however the values
        // are split and merged.
        let spread: Vec<String> = (0..1024)
            .map(|i| format!("0e-{}", INLINE_DECIMAL_SCALES + i))
            .collect();
        let repeated = vec![format!("0e-{}", INLINE_DECIMAL_SCALES + 1024); 2000];
        let whole = LexicalTally::from_values(&[spread.clone(), repeated.clone()].concat());
        assert_eq!(whole.decimal_scale_summary(), (3024, 2000));

        let mut forward = LexicalTally::from_values(&spread);
        forward.merge(&LexicalTally::from_values(&repeated));
        let mut reverse = LexicalTally::from_values(&repeated);
        reverse.merge(&LexicalTally::from_values(&spread));
        assert_eq!(forward.decimal_scale_summary(), (3024, 2000));
        assert_eq!(reverse.decimal_scale_summary(), (3024, 2000));
        assert!(whole.heap_bytes() > 0);
    }

    #[test]
    fn an_extreme_exponent_does_not_overflow_the_decimal_scale() {
        let mut tally = LexicalTally::new();
        tally.record("0e-2147483648");
        tally.record("0e2147483647");
        assert_eq!(tally.decimal_scale_summary(), (2, 1));
    }

    #[test]
    fn tally_merge_matches_whole_for_accuracy_rules_and_hint_bindings() {
        let values = [
            "-1e-700",
            "-5",
            " 0 ",
            "50",
            "100",
            "100.000000000000000001",
            "150",
            "1000",
            "1900",
            "2100",
            "2100.000000000000000001",
            "1e400",
            "inf",
            "NaN",
            "2024-06-15",
            " 2024-06-15",
            "not-a-date",
            "",
        ];
        let whole = LexicalTally::from_values(&values);
        // Leading whitespace is accepted for both numeric rules and temporal
        // dates, matching `DateTimeAccumulator` (#788 step 4).
        assert_eq!(whole.rule_numeric_count(), 12);
        assert_eq!(whole.temporal_match_count(), 2);
        assert_eq!(whole.rule_regions(), [2, 3, 2, 1, 2, 2]);
        for split in [0, 1, 4, 9, 14, values.len()] {
            let mut left = LexicalTally::from_values(&values[..split]);
            let right = LexicalTally::from_values(&values[split..]);
            left.merge(&right);
            assert_eq!(left, whole, "split at {split}");
            assert_eq!(left.rule_regions(), whole.rule_regions());
            assert_eq!(left.rule_numeric_count(), whole.rule_numeric_count());
            assert_eq!(left.temporal_match_count(), whole.temporal_match_count());
        }
    }

    #[test]
    fn short_year_recognition() {
        for v in [
            "15/01/24",
            "1/15/24",
            "1/5/24",
            "15-01-24",
            "15.01.24",
            "29/02/24",
            "15/01/24 10:30",
            "15.01.24 10:30:00",
            "15 Jan 24",
            "Jan 15, 24",
            "15-Jan-24",
            "15 gennaio 24",
            "15. März 24",
            "février 15, 24",
        ] {
            assert!(is_inferred_date_token(v) && is_date_token(v), "{v}");
        }
        for v in [
            "1.10.12",
            "4-12-10",
            "13/2/5",
            "13/02/026",
            "09/26",
            "Sep 26",
            "15.01.24.",
            "15/01/24/",
            "31/02/24",
            "29/02/23",
            "Mon 15 Jan 24",
            "31 Feb 24",
            "15/01/24 24:00",
            "32-01-15",
            "99/01/15",
        ] {
            assert!(!is_inferred_date_token(v) && !is_date_token(v), "{v}");
        }
    }

    #[test]
    fn short_year_order_evidence() {
        let tally = LexicalTally::from_values(&["13/02/26", "02/13/26", "2/14/26 10:30"]);
        assert_eq!(
            tally.slash_order_counts().majority_order(),
            Some("month_first")
        );
        assert_eq!(tally.quality.format_violations(), 1);
    }

    #[test]
    fn slash_order_counts_merge_in_any_order_and_match_whole() {
        let values = [
            "13/02/2026",
            "02/13/2026",
            "03/04/2026",
            "13/02/2026 10:30:00",
            "02/13/2026 10:30:00",
            "03/04/2026 10:30:00",
            "13/2/2026",
            "2/13/2026",
            "2026-02-13",
            "99/99/2026",
            "13/02/2026 10:30",
            "13/02/ 2026",
            "13/2/5",
            "2/13/7",
            "13/02/26",
            "13/2/02026",
        ];
        let whole = LexicalTally::from_values(&values);
        let slash = whole.slash_order_counts();
        assert_eq!(slash.day_only_fixed, 1);
        assert_eq!(slash.day_only_short, 1);
        assert_eq!(slash.month_only_fixed, 1);
        // `13/02/2026 10:30` is a slash datetime too since #815.
        assert_eq!(slash.day_only_other, 4);
        assert_eq!(slash.month_only_other, 2);
        assert_eq!(slash.ambiguous_other, 1);
        assert_eq!(slash.majority_order(), Some("day_first"));
        for split in 0..=values.len() {
            let mut forward = LexicalTally::from_values(&values[..split]);
            let right = LexicalTally::from_values(&values[split..]);
            forward.merge(&right);
            assert_eq!(forward, whole, "forward split at {split}");

            let mut reverse = LexicalTally::from_values(&values[split..]);
            reverse.merge(&LexicalTally::from_values(&values[..split]));
            assert_eq!(
                reverse.slash_order_counts(),
                whole.slash_order_counts(),
                "reverse split at {split}"
            );
            assert_eq!(reverse.format_violations(), whole.format_violations());
        }
    }
}
