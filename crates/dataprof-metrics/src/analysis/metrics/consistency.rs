//! Consistency Dimension (ISO 8000-61)
//!
//! Measures the coherence and contradiction-free nature of data.
//! Key metrics: data type consistency, format violations, encoding issues.

use super::utils::{
    DATE_FORMAT_NAMES, DATE_FORMAT_REGEXES, MONTH_NAME_FORMAT, is_likely_date_column,
};
use crate::analysis::inference::{
    LexicalTally, SlashOrderCounts, classify_lexical_forms, holds_digit_codes, is_date_token,
    is_integer_token, is_null_like_token, lexical_class, parse_strict_boolean_token,
};
use crate::core::errors::DataProfilerError;
use crate::quality::{ContributionCoverage, ContributionRuleValue, QualityContribution};
use crate::stats::datetime::is_month_name_date;
use crate::types::{ColumnProfile, DataType, LexicalClass};
use std::collections::{BTreeMap, HashMap};

fn lexical_class_name(class: LexicalClass) -> &'static str {
    match class {
        LexicalClass::Numeric => "numeric",
        LexicalClass::Date => "date",
        LexicalClass::Boolean => "boolean",
        LexicalClass::Text => "text",
    }
}

const ENCODING_PREFIX: &[u8] = "Ã".as_bytes();
const ENCODING_ARTIFACTS: &[&str] = &["Ã¡", "Ã©", "Ã\u{AD}", "Ã³", "Ãº", "Ã±", "Ã§"];

/// Whether a single value contains a UTF-8 replacement character or a common
/// mojibake artifact.
pub(crate) fn has_encoding_issue(text: &str) -> bool {
    let bytes = text.as_bytes();
    for (i, &byte) in bytes.iter().enumerate() {
        match byte {
            0xef if bytes[i..].starts_with("\u{FFFD}".as_bytes()) => return true,
            0xc3 if bytes[i..].starts_with(ENCODING_PREFIX) => {
                return text.contains('\u{FFFD}') || has_encoding_artifacts(text);
            }
            _ => {}
        }
    }
    false
}

fn has_encoding_artifacts(text: &str) -> bool {
    ENCODING_ARTIFACTS
        .iter()
        .any(|artifact| text.contains(artifact))
}

/// Consistency metrics container
#[derive(Debug)]
pub(crate) struct ConsistencyMetrics {
    pub data_type_consistency: f64,
    pub format_violations: usize,
    pub encoding_issues: usize,
    pub values_checked: usize,
    pub contributions: Vec<QualityContribution>,
}

/// Whether `value` can match one of [`DATE_FORMAT_REGEXES`]: ten characters,
/// with a `-` or `/` third (`DD/MM/YYYY`) or fifth (`YYYY-MM-DD`).
///
/// A necessary condition only, so it skips the regexes for most values of a
/// column without changing which values match them.
fn has_date_shape(value: &str) -> bool {
    let mut chars = value.chars();
    let mut shape = ['\0'; 10];
    for slot in &mut shape {
        match chars.next() {
            Some(c) => *slot = c,
            None => return false,
        }
    }
    chars.next().is_none() && (matches!(shape[2], '-' | '/') || matches!(shape[4], '-' | '/'))
}

fn push_date_format_contribution(
    contributions: &mut Vec<QualityContribution>,
    column: &str,
    date_formats: [usize; DATE_FORMAT_NAMES.len()],
    slash: SlashOrderCounts,
    sampled_window: Option<(usize, usize)>,
) {
    let date_sum: usize = date_formats.iter().sum();
    let is_mixed = slash.is_mixed();
    if date_sum == 0 && !is_mixed {
        return;
    }

    let mut rule = BTreeMap::new();
    let (checked, failing) = if date_sum == 0 {
        let (_, contradicting_other) = slash.contradicting();
        if let Some(order) = slash.majority_order() {
            rule.insert(
                "dominant_slash_order".to_string(),
                ContributionRuleValue::Text(order.to_string()),
            );
        }
        (slash.other_total(), contradicting_other)
    } else {
        let (contradicting_fixed, contradicting_other) = slash.contradicting();
        let mut effective = date_formats;
        effective[1] = effective[1].saturating_sub(contradicting_fixed);
        let mut dominant_idx = date_formats.iter().position(|&c| c > 0).unwrap_or(0);
        let mut dominant_count = effective[dominant_idx];
        for (idx, &count) in effective.iter().enumerate() {
            if count > dominant_count {
                dominant_count = count;
                dominant_idx = idx;
            }
        }
        let dominant_format = if dominant_idx == 1 && slash.is_month_first() {
            "MM/DD/YYYY"
        } else {
            DATE_FORMAT_NAMES[dominant_idx]
        };
        rule.insert(
            "dominant_format".to_string(),
            ContributionRuleValue::Text(dominant_format.to_string()),
        );
        if let Some(order) = slash.majority_order()
            && (dominant_idx == 1 || contradicting_other > 0)
        {
            rule.insert(
                "dominant_slash_order".to_string(),
                ContributionRuleValue::Text(order.to_string()),
            );
        }
        let checked = if is_mixed {
            date_sum + slash.other_total()
        } else {
            date_sum
        };
        let failing = date_sum.saturating_sub(dominant_count) + contradicting_other;
        (checked, failing)
    };

    contributions.push(QualityContribution {
        column: Some(column.to_string()),
        component: "mixed_date_formats".to_string(),
        checked,
        failing,
        scored: true,
        rule,
        coverage: match sampled_window {
            Some((sample_size, population)) => ContributionCoverage::Sampled {
                sample_size,
                population,
            },
            None => ContributionCoverage::Complete,
        },
    });
}

fn push_decimal_separator_contribution(
    contributions: &mut Vec<QualityContribution>,
    column: &str,
    both_separators: usize,
    single_dot: usize,
    single_comma: usize,
    sampled_window: Option<(usize, usize)>,
) {
    let checked = both_separators + single_dot + single_comma;
    if checked == 0 {
        return;
    }
    let mixed = if single_dot > 0 && single_comma > 0 {
        single_dot.min(single_comma)
    } else {
        0
    };
    let failing = both_separators + mixed;
    if failing == 0 {
        return;
    }
    let mut rule = BTreeMap::new();
    if single_dot >= single_comma && single_dot > 0 {
        rule.insert(
            "dominant_separator".to_string(),
            ContributionRuleValue::Text(".".to_string()),
        );
    } else if single_comma > 0 {
        rule.insert(
            "dominant_separator".to_string(),
            ContributionRuleValue::Text(",".to_string()),
        );
    } else {
        rule.insert(
            "mixed_separators_in_value".to_string(),
            ContributionRuleValue::Bool(true),
        );
    }
    contributions.push(QualityContribution {
        column: Some(column.to_string()),
        component: "mixed_decimal_separators".to_string(),
        checked,
        failing,
        scored: true,
        rule,
        coverage: match sampled_window {
            Some((sample_size, population)) => ContributionCoverage::Sampled {
                sample_size,
                population,
            },
            None => ContributionCoverage::Complete,
        },
    });
}

fn push_invalid_dates_contribution(
    contributions: &mut Vec<QualityContribution>,
    column: &str,
    checked: usize,
    failing: usize,
    sampled_window: Option<(usize, usize)>,
) {
    if checked == 0 {
        return;
    }
    let mut rule = BTreeMap::new();
    rule.insert(
        "expected_type".to_string(),
        ContributionRuleValue::Text("date".to_string()),
    );
    contributions.push(QualityContribution {
        column: Some(column.to_string()),
        component: "invalid_dates".to_string(),
        checked,
        failing,
        scored: true,
        rule,
        coverage: match sampled_window {
            Some((sample_size, population)) => ContributionCoverage::Sampled {
                sample_size,
                population,
            },
            None => ContributionCoverage::Complete,
        },
    });
}

/// In a date column every value is checked for its shape. Only date-shaped
/// values reach calendar validation, and only valid dates reach format
/// consistency. Punctuation and encoding artifacts in rejected cells are
/// covered by their date failure.
fn push_date_column_contributions(
    contributions: &mut Vec<QualityContribution>,
    column: &str,
    tally: &LexicalTally,
    sampled_window: Option<(usize, usize)>,
) {
    let checked = tally.values_checked();
    if checked == 0 {
        return;
    }
    let date_shapes = tally.type_homogeneity().date;
    contributions.push(QualityContribution {
        column: Some(column.to_string()),
        component: "type_mismatch".to_string(),
        checked,
        failing: checked - date_shapes,
        scored: true,
        rule: BTreeMap::from([(
            "expected_type".to_string(),
            ContributionRuleValue::Text("date".to_string()),
        )]),
        coverage: match sampled_window {
            Some((sample_size, population)) => ContributionCoverage::Sampled {
                sample_size,
                population,
            },
            None => ContributionCoverage::Complete,
        },
    });
    let (formats, slash) = tally.valid_date_formats();
    push_date_format_contribution(contributions, column, formats, slash, sampled_window);
    push_invalid_dates_contribution(
        contributions,
        column,
        date_shapes,
        tally.invalid_date_shapes(),
        sampled_window,
    );
}

fn push_encoding_contribution(
    contributions: &mut Vec<QualityContribution>,
    column: &str,
    checked: usize,
    failing: usize,
    sampled_window: Option<(usize, usize)>,
) {
    if checked == 0 {
        return;
    }
    let mut rule = BTreeMap::new();
    rule.insert(
        "encoding".to_string(),
        ContributionRuleValue::Text("utf-8".to_string()),
    );
    contributions.push(QualityContribution {
        column: Some(column.to_string()),
        component: "encoding_artifacts".to_string(),
        checked,
        failing,
        scored: true,
        rule,
        coverage: match sampled_window {
            Some((sample_size, population)) => ContributionCoverage::Sampled {
                sample_size,
                population,
            },
            None => ContributionCoverage::Complete,
        },
    });
}

/// Calculator for consistency dimension metrics
pub(crate) struct ConsistencyCalculator;

impl ConsistencyCalculator {
    fn summarize(contributions: Vec<QualityContribution>) -> ConsistencyMetrics {
        let (values_checked, type_failing) = contributions
            .iter()
            .filter(|c| c.component == "type_mismatch")
            .fold((0usize, 0usize), |(checked, failing), c| {
                (checked + c.checked, failing + c.failing)
            });
        let format_violations: usize = contributions
            .iter()
            .filter(|c| {
                matches!(
                    c.component.as_str(),
                    "mixed_date_formats" | "mixed_decimal_separators" | "invalid_dates"
                )
            })
            .map(|c| c.failing)
            .sum();
        let encoding_issues: usize = contributions
            .iter()
            .filter(|c| c.component == "encoding_artifacts")
            .map(|c| c.failing)
            .sum();
        let data_type_consistency = if values_checked == 0 {
            100.0
        } else {
            (values_checked.saturating_sub(type_failing) as f64 / values_checked as f64) * 100.0
        };

        ConsistencyMetrics {
            data_type_consistency,
            format_violations,
            encoding_issues,
            values_checked,
            contributions,
        }
    }

    /// Calculate consistency metrics from per-column [`LexicalTally`] counters
    /// accumulated over every scanned value (#788 step 2).
    pub fn calculate_from_tallies(
        tallies: &HashMap<String, LexicalTally>,
        column_profiles: &[ColumnProfile],
    ) -> ConsistencyMetrics {
        let mut contributions = Vec::new();

        for profile in column_profiles {
            // A container has no lexical form of its own to be consistent
            // with; what reaches here is a serialisation of it (#637).
            if profile.data_type == DataType::Nested {
                continue;
            }
            let Some(tally) = tallies.get(&profile.name) else {
                continue;
            };
            let count = tally.values_checked();
            if count == 0 {
                continue;
            }
            if profile.data_type == DataType::Date {
                push_date_column_contributions(&mut contributions, &profile.name, tally, None);
                continue;
            }
            let (consistent, type_rule) = match profile.data_type {
                DataType::Integer => (
                    tally.integer_count(),
                    BTreeMap::from([(
                        "expected_type".to_string(),
                        ContributionRuleValue::Text("integer".to_string()),
                    )]),
                ),
                DataType::Float => (
                    tally.type_homogeneity().numeric,
                    BTreeMap::from([(
                        "expected_type".to_string(),
                        ContributionRuleValue::Text("float".to_string()),
                    )]),
                ),
                DataType::Date => unreachable!("date columns are scored above"),
                DataType::Boolean => (
                    tally.type_homogeneity().boolean,
                    BTreeMap::from([(
                        "expected_type".to_string(),
                        ContributionRuleValue::Text("boolean".to_string()),
                    )]),
                ),
                DataType::String => {
                    if !is_likely_date_column(&profile.name) || tally.holds_digit_codes() {
                        let (class, dominant) = tally
                            .type_homogeneity()
                            .dominant()
                            .unwrap_or((LexicalClass::Text, 0));
                        (
                            dominant,
                            BTreeMap::from([(
                                "dominant_class".to_string(),
                                ContributionRuleValue::Text(lexical_class_name(class).to_string()),
                            )]),
                        )
                    } else {
                        (
                            tally.type_homogeneity().date,
                            BTreeMap::from([(
                                "expected_type".to_string(),
                                ContributionRuleValue::Text("date".to_string()),
                            )]),
                        )
                    }
                }
                DataType::Identifier => {
                    if is_likely_date_column(&profile.name) {
                        (
                            tally.type_homogeneity().date,
                            BTreeMap::from([(
                                "expected_type".to_string(),
                                ContributionRuleValue::Text("date".to_string()),
                            )]),
                        )
                    } else {
                        (
                            count,
                            BTreeMap::from([(
                                "expected_type".to_string(),
                                ContributionRuleValue::Text("identifier".to_string()),
                            )]),
                        )
                    }
                }
                DataType::Nested => unreachable!("nested columns are skipped above"),
            };
            contributions.push(QualityContribution {
                column: Some(profile.name.clone()),
                component: "type_mismatch".to_string(),
                checked: count,
                failing: count.saturating_sub(consistent),
                scored: true,
                rule: type_rule,
                coverage: ContributionCoverage::Complete,
            });

            push_date_format_contribution(
                &mut contributions,
                &profile.name,
                tally.date_format_counts(),
                tally.slash_order_counts(),
                None,
            );

            let (both_sep, single_dot, single_comma) = tally.decimal_separator_counts();
            push_decimal_separator_contribution(
                &mut contributions,
                &profile.name,
                both_sep,
                single_dot,
                single_comma,
                None,
            );

            let encoding_issues = tally.encoding_issues();
            if tally.type_homogeneity().text > 0 || encoding_issues > 0 {
                push_encoding_contribution(
                    &mut contributions,
                    &profile.name,
                    count,
                    encoding_issues,
                    None,
                );
            }
        }

        Self::summarize(contributions)
    }

    /// Calculate consistency dimension metrics
    pub fn calculate(
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
    ) -> Result<ConsistencyMetrics, DataProfilerError> {
        Self::calculate_with_coverage(data, column_profiles, false)
    }

    /// Calculate consistency dimension metrics over raw string samples with
    /// explicit sampled coverage provenance.
    pub fn calculate_with_coverage(
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        sampled: bool,
    ) -> Result<ConsistencyMetrics, DataProfilerError> {
        let mut contributions = Vec::new();
        let mut seen = std::collections::HashSet::new();

        for profile in column_profiles {
            seen.insert(profile.name.as_str());
            // A container has no lexical form of its own to be consistent
            // with; what reaches here is a serialisation of it (#637).
            if profile.data_type == DataType::Nested {
                continue;
            }
            let Some(column_data) = data.get(&profile.name) else {
                continue;
            };
            let sampled_window = sampled.then(|| {
                let (_, col_sampled, population) = super::sample_coverage(data, profile);
                (col_sampled, population)
            });
            if profile.data_type == DataType::Date {
                let tally = LexicalTally::from_values(column_data);
                push_date_column_contributions(
                    &mut contributions,
                    &profile.name,
                    &tally,
                    sampled_window,
                );
                continue;
            }
            let dominant_class = if profile.data_type == DataType::String
                && (!is_likely_date_column(&profile.name)
                    || holds_digit_codes(
                        column_data
                            .iter()
                            .map(|value| value.trim())
                            .filter(|trimmed| !is_null_like_token(trimmed)),
                    )) {
                classify_lexical_forms(column_data)
                    .dominant()
                    .map(|(class, _)| class)
            } else {
                None
            };

            let mut count = 0usize;
            let mut consistent = 0usize;
            let mut has_text = false;
            for value in column_data {
                let trimmed = value.trim();
                if is_null_like_token(trimmed) {
                    continue;
                }
                count += 1;
                let is_consistent = match profile.data_type {
                    DataType::Integer => is_integer_token(trimmed),
                    DataType::Float => trimmed.parse::<f64>().is_ok(),
                    DataType::Date => unreachable!("date columns are scored above"),
                    DataType::Boolean => parse_strict_boolean_token(trimmed).is_some(),
                    DataType::String | DataType::Identifier => match dominant_class {
                        Some(class) => lexical_class(trimmed) == class,
                        None => !is_likely_date_column(&profile.name) || is_date_token(trimmed),
                    },
                    DataType::Nested => unreachable!("nested columns are skipped above"),
                };
                if is_consistent {
                    consistent += 1;
                }
                if matches!(lexical_class(trimmed), LexicalClass::Text) {
                    has_text = true;
                }
            }

            if count > 0 {
                let type_rule = match profile.data_type {
                    DataType::Integer => BTreeMap::from([(
                        "expected_type".to_string(),
                        ContributionRuleValue::Text("integer".to_string()),
                    )]),
                    DataType::Float => BTreeMap::from([(
                        "expected_type".to_string(),
                        ContributionRuleValue::Text("float".to_string()),
                    )]),
                    DataType::Date => unreachable!("date columns are scored above"),
                    DataType::Boolean => BTreeMap::from([(
                        "expected_type".to_string(),
                        ContributionRuleValue::Text("boolean".to_string()),
                    )]),
                    DataType::String => match dominant_class {
                        Some(class) => BTreeMap::from([(
                            "dominant_class".to_string(),
                            ContributionRuleValue::Text(lexical_class_name(class).to_string()),
                        )]),
                        None => BTreeMap::from([(
                            "expected_type".to_string(),
                            ContributionRuleValue::Text("date".to_string()),
                        )]),
                    },
                    DataType::Identifier => BTreeMap::from([(
                        "expected_type".to_string(),
                        ContributionRuleValue::Text(
                            if is_likely_date_column(&profile.name) {
                                "date"
                            } else {
                                "identifier"
                            }
                            .to_string(),
                        ),
                    )]),
                    DataType::Nested => unreachable!("nested columns are skipped above"),
                };
                contributions.push(QualityContribution {
                    column: Some(profile.name.clone()),
                    component: "type_mismatch".to_string(),
                    checked: count,
                    failing: count.saturating_sub(consistent),
                    scored: true,
                    rule: type_rule,
                    coverage: match sampled_window {
                        Some((sample_size, population)) => ContributionCoverage::Sampled {
                            sample_size,
                            population,
                        },
                        None => ContributionCoverage::Complete,
                    },
                });
            }

            let (date_counts, slash_counts) = Self::date_format_and_slash_counts(column_data);
            push_date_format_contribution(
                &mut contributions,
                &profile.name,
                date_counts,
                slash_counts,
                sampled_window,
            );

            let (both_sep, single_dot, single_comma) = Self::separator_counts(column_data);
            push_decimal_separator_contribution(
                &mut contributions,
                &profile.name,
                both_sep,
                single_dot,
                single_comma,
                sampled_window,
            );

            let enc_issues =
                Self::detect_encoding_issues(std::iter::once((&profile.name, column_data)))?;
            if has_text || enc_issues > 0 {
                push_encoding_contribution(
                    &mut contributions,
                    &profile.name,
                    count.max(enc_issues),
                    enc_issues,
                    sampled_window,
                );
            }
        }

        // Preserve behavior for direct callers that pass columns in `data`
        // absent from `column_profiles` (sorted for determinism).
        let mut extra_names: Vec<&String> = data
            .keys()
            .filter(|name| !seen.contains(name.as_str()))
            .collect();
        extra_names.sort();
        for name in extra_names {
            let column_data = &data[name];
            let sampled_window = sampled.then_some((column_data.len(), column_data.len()));
            let (date_counts, slash_counts) = Self::date_format_and_slash_counts(column_data);
            push_date_format_contribution(
                &mut contributions,
                name,
                date_counts,
                slash_counts,
                sampled_window,
            );
            let (both_sep, single_dot, single_comma) = Self::separator_counts(column_data);
            push_decimal_separator_contribution(
                &mut contributions,
                name,
                both_sep,
                single_dot,
                single_comma,
                sampled_window,
            );
            let enc_issues = Self::detect_encoding_issues(std::iter::once((name, column_data)))?;
            if enc_issues > 0 {
                let checked = column_data.len().max(enc_issues);
                push_encoding_contribution(
                    &mut contributions,
                    name,
                    checked,
                    enc_issues,
                    sampled_window,
                );
            }
        }

        Ok(Self::summarize(contributions))
    }

    fn date_format_and_slash_counts(
        values: &[String],
    ) -> ([usize; DATE_FORMAT_NAMES.len()], SlashOrderCounts) {
        let mut counts = [0usize; DATE_FORMAT_NAMES.len()];
        let mut slash = SlashOrderCounts::default();
        for value in values {
            let trimmed = value.trim();
            if is_null_like_token(trimmed) {
                continue;
            }
            let mut matched_format = false;
            if has_date_shape(trimmed) {
                for (idx, (_, regex)) in DATE_FORMAT_REGEXES.iter().enumerate() {
                    if regex.is_match(trimmed) {
                        counts[idx] += 1;
                        if idx == 1 {
                            slash.record_fixed(trimmed);
                        }
                        matched_format = true;
                        break;
                    }
                }
            }
            if !matched_format {
                if is_month_name_date(trimmed) {
                    counts[MONTH_NAME_FORMAT] += 1;
                } else {
                    slash.record_other(trimmed);
                }
            }
        }
        (counts, slash)
    }

    #[cfg(test)]
    fn count_mixed_date_formats(values: &[String]) -> usize {
        let (counts, slash) = Self::date_format_and_slash_counts(values);
        let sum: usize = counts.iter().sum();
        let (contradicting_fixed, contradicting_other) = slash.contradicting();
        let mut effective = counts;
        effective[1] = effective[1].saturating_sub(contradicting_fixed);
        let max = effective.iter().copied().max().unwrap_or(0);
        sum.saturating_sub(max) + contradicting_other
    }

    fn separator_counts(values: &[String]) -> (usize, usize, usize) {
        let mut both_separators = 0usize;
        let mut single_dot = 0usize;
        let mut single_comma = 0usize;

        for value in values {
            if value.is_empty() || is_month_name_date(value.trim()) {
                continue;
            }
            if value.contains('.') && value.contains(',') {
                both_separators += 1;
                continue;
            }
            if value.contains('.') {
                if value.chars().filter(|&c| c == '.').count() == 1 {
                    single_dot += 1;
                }
            } else if value.contains(',') && value.chars().filter(|&c| c == ',').count() == 1 {
                single_comma += 1;
            }
        }

        (both_separators, single_dot, single_comma)
    }

    /// Detect UTF-8 encoding issues.
    ///
    /// Counts each affected value once, even when it shows several symptoms,
    /// so the count stays comparable to `values_checked`.
    fn detect_encoding_issues<'a>(
        data: impl Iterator<Item = (&'a String, &'a Vec<String>)>,
    ) -> Result<usize, DataProfilerError> {
        let mut issues = 0;

        for (_, values) in data {
            for value in values {
                // Replacement characters (�) or mojibake artifacts both
                // indicate the same defect: the value was mis-decoded.
                if has_encoding_issue(value) {
                    issues += 1;
                }
            }
        }

        Ok(issues)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ColumnStats;

    #[test]
    fn encoding_artifacts_share_prefilter_prefix() {
        for artifact in ENCODING_ARTIFACTS {
            assert!(
                artifact.as_bytes().starts_with(ENCODING_PREFIX),
                "{artifact:?}"
            );
        }
    }

    #[test]
    fn encoding_issue_detects_each_marker() {
        for marker in ["Ã¡", "Ã©", "Ã\u{AD}", "Ã³", "Ãº", "Ã±", "Ã§", "\u{FFFD}"] {
            assert!(has_encoding_issue(marker), "{marker:?}");
            assert!(
                has_encoding_issue(&format!("東京{marker}café")),
                "{marker:?}"
            );
        }
        assert!(has_encoding_issue("Ãx\u{FFFD}"));
    }

    #[test]
    fn encoding_issue_rejects_clean_text() {
        for text in ["", "plain", "東京", "café", "Ã", "Ãx", "🐱", "Ａ"] {
            assert!(!has_encoding_issue(text), "{text:?}");
        }
    }

    fn string_profile(name: &str) -> ColumnProfile {
        ColumnProfile {
            name: name.to_string(),
            data_type: DataType::String,
            null_count: 0,
            total_count: 0,
            unique_count: None,
            unique_count_is_approximate: None,
            fingerprint: None,
            unique_count_lower_bound: None,
            invalid_count: None,
            type_homogeneity: None,
            locale_number_count: None,
            zero_padded_count: None,
            pattern_values_checked: None,
            native_type: None,
            stats: ColumnStats::None,
            patterns: Some(vec![]),
        }
    }

    /// `data_type_consistency` for one string column of `values`.
    fn string_column_consistency(name: &str, values: Vec<String>) -> f64 {
        let data = HashMap::from([(name.to_string(), values)]);
        ConsistencyCalculator::calculate(&data, &[string_profile(name)])
            .expect("consistency metrics should be computed")
            .data_type_consistency
    }

    /// `data_type_consistency` for one column of `values` typed `data_type`.
    fn typed_column_consistency(name: &str, data_type: DataType, values: Vec<String>) -> f64 {
        let mut profile = string_profile(name);
        profile.data_type = data_type;
        let data = HashMap::from([(name.to_string(), values)]);
        ConsistencyCalculator::calculate(&data, &[profile])
            .expect("consistency metrics should be computed")
            .data_type_consistency
    }

    /// A caller of the public calculator can hand it a nested column's
    /// serialised values. They are not the column's values, so they are not
    /// checked against anything (#637).
    #[test]
    fn a_nested_column_is_not_checked_for_type_consistency() {
        let mut nested = string_profile("address");
        nested.data_type = DataType::Nested;
        let data = HashMap::from([
            (
                "address".to_string(),
                vec![
                    "{\"city\":\"RomÃ©\",\"lat\":41.9}".to_string(),
                    "[1,2]".to_string(),
                ],
            ),
            ("code".to_string(), vec!["7".to_string(), "x".to_string()]),
        ]);
        let mut code = string_profile("code");
        code.data_type = DataType::Integer;

        let metrics = ConsistencyCalculator::calculate(&data, &[nested, code])
            .expect("consistency metrics should be computed");
        assert_eq!(metrics.values_checked, 2);
        assert_eq!(metrics.data_type_consistency, 50.0);
        // The first value holds both separators and a mojibake artifact; as a
        // plain string column it would count one of each.
        assert_eq!(metrics.format_violations, 0);
        assert_eq!(metrics.encoding_issues, 0);
    }

    /// `junk` non-numeric values padded out to 1000 with integers, the shape
    /// from the report in #544.
    fn numeric_with_junk(junk: usize) -> Vec<String> {
        (0..1000 - junk)
            .map(|i| (1000 + i).to_string())
            .chain((0..junk).map(|i| format!("junk{i}")))
            .collect()
    }

    #[test]
    fn mixed_string_column_reports_the_share_of_its_dominant_class() {
        // 800 integers and 200 non-numeric values. Inference falls back to
        // String here, which used to report a perfect 100.
        assert_eq!(string_column_consistency("v", numeric_with_junk(200)), 80.0);
        assert_eq!(string_column_consistency("v", numeric_with_junk(500)), 50.0);
        // Past the halfway mark the text values are the dominant class and the
        // shrinking numeric minority is what costs the column its consistency.
        assert_eq!(string_column_consistency("v", numeric_with_junk(800)), 80.0);
    }

    #[test]
    fn a_date_column_is_validated_against_the_forms_that_typed_it() {
        // Inference types a column `Date` on forms the validation regexes do not
        // accept, so validating against the narrower set failed every value in a
        // clean column: 28 identical ISO datetimes scored 0.0 consistency, and
        // the file's overall score came out at 60.94 for perfect data.
        for (label, date) in [
            ("iso datetime", "2024-01-15T10:30:00"),
            ("fractional iso datetime", "2024-01-15T10:30:00.123"),
            ("spaced datetime", "2024-01-15 10:30:00"),
            ("dotted", "15.01.2024"),
            ("slashed datetime", "15/01/2024 10:30:00"),
            ("iso date", "2024-01-15"),
        ] {
            let values = vec![date.to_string(); 28];
            assert_eq!(
                typed_column_consistency("ts", DataType::Date, values),
                100.0,
                "a column of {label} values is typed Date but scored as malformed"
            );
        }
    }

    #[test]
    fn a_date_column_of_malformed_values_still_loses_consistency() {
        // Sharing one predicate must not turn the date branch permissive.
        let values = ["2024-01-15", "not-a-date", "2024", "2024-01-16"]
            .map(String::from)
            .to_vec();
        assert_eq!(typed_column_consistency("ts", DataType::Date, values), 50.0);
    }

    #[test]
    fn a_date_named_string_column_accepts_every_recognized_date_form() {
        // The date-named string column keeps its stricter name-driven rule, but
        // "is this a date" has to mean the same thing there too.
        let values = [
            "2024-01-15T10:30:00",
            "15.01.2024",
            "2024-01-15 10:30:00",
            "2024-01-15",
        ]
        .map(String::from)
        .to_vec();
        assert_eq!(string_column_consistency("event_date", values), 100.0);
    }

    #[test]
    fn every_inference_supported_date_form_is_its_own_class() {
        // The date forms inference recognizes are not the forms date *validation*
        // recognizes, and neither set contains the other. Classifying against
        // validation alone put ISO datetimes and dotted dates in the text class
        // beside genuine junk, so a column just under the 70% date threshold
        // reported a perfect score — the original bug, one type over.
        for (label, date) in [
            ("iso datetime", "2024-01-01T10:00:00"),
            ("spaced datetime", "2024-01-01 10:00:00"),
            ("dotted", "01.02.2024"),
            ("iso date", "2024-01-01"),
            ("lenient slash", "1/2/2024"),
        ] {
            let values: Vec<String> = std::iter::repeat_n(date.to_string(), 70)
                .chain((0..30).map(|i| format!("junk{i}")))
                .collect();
            assert_eq!(
                string_column_consistency("v", values),
                70.0,
                "{label} was not scored as a date form distinct from junk"
            );
        }
    }

    #[test]
    fn genuinely_textual_column_stays_fully_consistent() {
        let names = ["Alice", "Bob", "Charlie", "Dora"]
            .map(String::from)
            .to_vec();
        assert_eq!(string_column_consistency("name", names), 100.0);

        // The 100%-junk end of the sweep is a text column like any other.
        assert_eq!(
            string_column_consistency("v", numeric_with_junk(1000)),
            100.0
        );
    }

    #[test]
    fn whole_and_fractional_numbers_are_one_class() {
        // Splitting Integer from Float here would report 66.7% for an ordinary
        // numeric column that happens to contain whole numbers.
        let values = ["1.5", "2", "3.25", "4"].map(String::from).to_vec();
        assert_eq!(string_column_consistency("v", values), 100.0);
    }

    #[test]
    fn identifier_columns_may_mix_forms_without_penalty() {
        // `Identifier` comes from an explicit semantic hint, so a scheme that
        // mixes numeric and alphanumeric keys is intended, not a defect.
        let mut profile = string_profile("customer_id");
        profile.data_type = DataType::Identifier;
        let data = HashMap::from([(
            "customer_id".to_string(),
            ["A1", "123", "B2", "456"].map(String::from).to_vec(),
        )]);

        let metrics = ConsistencyCalculator::calculate(&data, &[profile])
            .expect("consistency metrics should be computed");

        assert_eq!(metrics.data_type_consistency, 100.0);
    }

    #[test]
    fn no_column_holding_more_than_one_class_scores_perfect() {
        // Invariant (a): a perfect consistency score means one lexical class.
        for junk in (10..=990).step_by(10) {
            let consistency = string_column_consistency("v", numeric_with_junk(junk));
            assert!(
                consistency < 100.0,
                "{junk} junk values in 1000 scored {consistency}, but the column holds two classes"
            );
        }
    }

    #[test]
    fn moving_values_into_the_minority_never_raises_consistency() {
        // Invariant (b). Each step moves ten more values out of the dominant
        // class, so this asserts a strict decrease rather than merely
        // "non-increasing": a flat sequence satisfies the invariant while
        // ignoring the values being moved, which is precisely what the old
        // every-value-conforms-to-String rule did.
        //
        // Approaching a 50/50 split from the numeric side.
        let mut previous = f64::INFINITY;
        for junk in (0..=500).step_by(10) {
            let consistency = string_column_consistency("v", numeric_with_junk(junk));
            assert!(
                consistency < previous,
                "consistency held at {previous} through {junk} junk values"
            );
            previous = consistency;
        }

        // And from the text side, where the numeric values are now the
        // minority being added to.
        let mut previous = f64::INFINITY;
        for junk in (50..=100).rev().map(|tenth| tenth * 10) {
            let consistency = string_column_consistency("v", numeric_with_junk(junk));
            assert!(
                consistency < previous,
                "consistency held at {previous} through {junk} junk values"
            );
            previous = consistency;
        }
    }

    #[test]
    fn consistency_is_continuous_across_the_inference_threshold() {
        // 19% junk still infers as Float and scores against numeric parsing;
        // 20% falls back to String and scores against the dominant class. The
        // fix is only worth having if nothing jumps at the handover.
        let mut float_profile = string_profile("v");
        float_profile.data_type = DataType::Float;
        let below = HashMap::from([("v".to_string(), numeric_with_junk(190))]);
        let below_consistency = ConsistencyCalculator::calculate(&below, &[float_profile])
            .expect("consistency metrics should be computed")
            .data_type_consistency;

        let above_consistency = string_column_consistency("v", numeric_with_junk(200));

        assert_eq!(below_consistency, 81.0);
        assert_eq!(above_consistency, 80.0);
    }

    #[test]
    fn test_encoding_issues_count_each_value_once() {
        let data = HashMap::from([(
            "name".to_string(),
            vec![
                // Both a replacement character and a mojibake artifact in
                // one value: still a single mis-decoded value.
                "Jos\u{FFFD} GarcÃ\u{AD}a".to_string(),
                "clean".to_string(),
            ],
        )]);
        let profiles = vec![string_profile("name")];

        let metrics = ConsistencyCalculator::calculate(&data, &profiles)
            .expect("consistency metrics should be computed");

        assert_eq!(metrics.encoding_issues, 1);
    }

    #[test]
    fn test_likely_date_string_column_is_not_automatically_consistent() {
        let data = HashMap::from([(
            "event_date".to_string(),
            vec![
                "2024-01-01".to_string(),
                "not-a-date".to_string(),
                "15/01/2024".to_string(),
            ],
        )]);
        let profiles = vec![string_profile("event_date")];

        let metrics = ConsistencyCalculator::calculate(&data, &profiles)
            .expect("consistency metrics should be computed");

        assert!(
            metrics.data_type_consistency < 100.0,
            "likely date columns inferred as strings should still lose consistency when values are malformed"
        );
    }

    #[test]
    fn unsigned_integer_tokens_are_consistent_with_integer_profiles() {
        let data = HashMap::from([(
            "value".to_string(),
            vec![
                "42".to_string(),
                (i64::MAX as u64 + 1).to_string(),
                u64::MAX.to_string(),
            ],
        )]);
        let mut profile = string_profile("value");
        profile.data_type = DataType::Integer;

        let metrics = ConsistencyCalculator::calculate(&data, &[profile])
            .expect("consistency metrics should be computed");

        assert_eq!(metrics.values_checked, 3);
        assert_eq!(metrics.data_type_consistency, 100.0);
    }

    #[test]
    fn mixed_date_formats_are_counted_over_every_value() {
        let iso = |day: usize| format!("2024-03-{:02}", 1 + day % 28);
        let slash = |day: usize| format!("{:02}/03/2024", 1 + day % 28);
        // The minority fills the first 50 values, so a count over that prefix
        // sees one format and reports nothing.
        let minority_first: Vec<String> = (0..300)
            .map(|index| if index < 50 { iso(index) } else { slash(index) })
            .collect();
        // One value in six in the minority form, spread through the column.
        let spread: Vec<String> = (0..300)
            .map(|index| {
                if index % 6 == 0 {
                    slash(index)
                } else {
                    iso(index)
                }
            })
            .collect();

        for (label, values) in [("minority first", minority_first), ("spread", spread)] {
            assert_eq!(
                ConsistencyCalculator::count_mixed_date_formats(&values),
                50,
                "{label}"
            );
        }
    }

    #[test]
    fn the_date_shape_admits_every_value_a_format_pattern_matches() {
        let values = [
            "2024-03-15",
            "15/03/2024",
            "15-03-2024",
            "2024/03/15",
            // `\d` is any Unicode decimal digit.
            "٢٠٢٤-٠٣-١٥",
            " 2024-03-15 ",
            "2024-03-150",
            "2024.03.15",
            "20240315",
            "",
        ];
        for value in values {
            let matched = DATE_FORMAT_REGEXES
                .iter()
                .any(|(_, regex)| regex.is_match(value.trim()));
            assert!(
                !matched || has_date_shape(value.trim()),
                "{value:?} matches a format but fails the shape check"
            );
        }
        assert!(has_date_shape("٢٠٢٤-٠٣-١٥"));
        assert!(!has_date_shape("2024-03-150"));
        assert!(!has_date_shape("20240315"));
    }

    #[test]
    fn date_column_failure_components_are_disjoint_in_both_paths() {
        let name = "date_col".to_string();
        let profile = ColumnProfile {
            data_type: DataType::Date,
            total_count: 7,
            ..string_profile(&name)
        };
        let values = [
            "2024-01-15",
            "2024-01-16",
            "2024-01-17",
            "2024-01-18",
            "31/01/2024",
            "99/99/2024",
            "bad.,\u{fffd}",
        ]
        .map(String::from)
        .to_vec();
        let tally = HashMap::from([(name.clone(), LexicalTally::from_values(&values))]);
        let data = HashMap::from([(name, values)]);
        let profiles = [profile];
        let both_paths = [
            ConsistencyCalculator::calculate_from_tallies(&tally, &profiles),
            ConsistencyCalculator::calculate_with_coverage(&data, &profiles, true).unwrap(),
        ];
        for metrics in both_paths {
            let counts: Vec<_> = metrics
                .contributions
                .iter()
                .map(|entry| (entry.component.as_str(), entry.checked, entry.failing))
                .collect();
            assert_eq!(
                counts,
                [
                    ("type_mismatch", 7, 1),
                    ("mixed_date_formats", 5, 1),
                    ("invalid_dates", 6, 1),
                ]
            );
        }
    }

    #[test]
    fn tally_consistency_matches_sample_calculator_under_ten_thousand_values() {
        let profile = |name: &str, data_type: DataType| ColumnProfile {
            name: name.to_string(),
            data_type,
            ..string_profile(name)
        };
        let columns: Vec<(ColumnProfile, Vec<String>)> = vec![
            (
                profile("int_col", DataType::Integer),
                vec!["1", "2", "bad", "", "NA", "42"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
            ),
            (
                profile("float_col", DataType::Float),
                vec!["1.5", "2", "1.234,56", "inf", "oops", "null"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
            ),
            (
                profile("date_col", DataType::Date),
                vec![
                    "2024-03-15",
                    "2024-03-16",
                    "15/03/2024",
                    "2024-03-15T12:00:00.5Z",
                    "not-a-date",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            ),
            (
                profile("bool_col", DataType::Boolean),
                vec!["true", "FALSE", "yes", "True"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
            ),
            (
                profile("mixed_text", DataType::String),
                vec![
                    "hello",
                    "world",
                    "123",
                    "10,5",
                    "10.5",
                    "Caf\u{00c3}\u{00a9}",
                    "x\u{FFFD}y",
                ]
                .into_iter()
                .map(String::from)
                .collect(),
            ),
            (
                profile("created_date", DataType::String),
                vec!["2024-01-01", "not-a-date", "also-text"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
            ),
            (
                profile("departure_time", DataType::String),
                vec!["0930", "1045", "1200", "oops"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
            ),
            (
                profile("user_id", DataType::Identifier),
                vec!["A1", "123", "B2"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
            ),
            (
                profile("date_id", DataType::Identifier),
                vec!["2024-01-01", "not-a-date"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
            ),
            (
                profile("nested_col", DataType::Nested),
                vec!["{\"a\":1}", "1,2.3", "bad\u{FFFD}"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
            ),
        ];

        let profiles: Vec<ColumnProfile> = columns.iter().map(|(p, _)| p.clone()).collect();
        let data: HashMap<String, Vec<String>> = columns
            .iter()
            .map(|(p, v)| (p.name.clone(), v.clone()))
            .collect();
        let tallies: HashMap<String, LexicalTally> = columns
            .iter()
            .map(|(p, v)| (p.name.clone(), LexicalTally::from_values(v)))
            .collect();

        let from_sample = ConsistencyCalculator::calculate(&data, &profiles).unwrap();
        let from_tallies = ConsistencyCalculator::calculate_from_tallies(&tallies, &profiles);

        assert_eq!(from_tallies.values_checked, from_sample.values_checked);
        assert_eq!(
            from_tallies.format_violations,
            from_sample.format_violations
        );
        assert_eq!(from_tallies.encoding_issues, from_sample.encoding_issues);
        assert!(
            (from_tallies.data_type_consistency - from_sample.data_type_consistency).abs() < 1e-12
        );
    }
}
