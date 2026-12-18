//! Validity dimension.
//!
//! Measures conformance to a confidently detected semantic pattern. Columns
//! without a dominant pattern are left unassessed rather than assumed valid.

use crate::analysis::inference::{LexicalTally, is_null_like_token};
use crate::quality::{ContributionCoverage, ContributionRuleValue, QualityContribution};
use crate::types::{ColumnProfile, Locale, Pattern};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Default)]
pub(crate) struct ValidityMetrics {
    pub valid_values_ratio: f64,
    pub invalid_values: usize,
    pub values_checked: usize,
    pub contributions: Vec<QualityContribution>,
}

pub(crate) struct ValidityCalculator;

impl ValidityCalculator {
    /// Whether `profile` carries a confidently detected semantic pattern that
    /// validity checks against.
    pub(crate) fn has_dominant_pattern(profile: &ColumnProfile) -> bool {
        profile
            .patterns
            .as_ref()
            .is_some_and(|patterns| patterns.iter().any(|pattern| pattern.confidence >= 0.5))
    }

    pub fn calculate(
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
    ) -> ValidityMetrics {
        let mut contributions = Vec::new();

        for profile in column_profiles {
            let Some(patterns) = profile.patterns.as_ref() else {
                continue;
            };
            let Some(pattern) = Self::dominant_pattern(patterns) else {
                continue;
            };
            let Some(values) = data.get(&profile.name) else {
                continue;
            };

            let non_null = values
                .iter()
                .filter(|value| !is_null_like_token(value.trim()))
                .count();
            if non_null == 0 {
                continue;
            }

            let valid = pattern.match_count.min(non_null);
            let failing = non_null.saturating_sub(valid);
            let (pop_non_null, sampled, population) = super::sample_coverage(data, profile);
            let past_sample =
                pop_non_null > dataprof_core::COLUMN_SAMPLE_CAPACITY || sampled < population;
            let coverage = if past_sample {
                ContributionCoverage::Sampled {
                    sample_size: sampled,
                    population,
                }
            } else {
                ContributionCoverage::Complete
            };
            contributions.push(Self::pattern_contribution(
                &profile.name,
                &pattern.name,
                non_null,
                failing,
                coverage,
            ));
        }

        Self::metrics_from_contributions(contributions)
    }

    pub(crate) fn calculate_from_tallies(
        tallies: &HashMap<String, LexicalTally>,
        column_profiles: &[ColumnProfile],
        locale: Option<Locale>,
    ) -> ValidityMetrics {
        let mut contributions = Vec::new();
        for profile in column_profiles {
            // Some([]) also means patterns were requested. A pattern below the
            // sample threshold may be dominant over all scanned values.
            if profile.patterns.is_none() {
                continue;
            }
            if let Some(tally) = tallies.get(&profile.name)
                && let Some(pattern) = Self::dominant_pattern(&tally.scan_patterns(locale))
            {
                let checked = tally.values_checked();
                if checked == 0 {
                    continue;
                }
                let valid = pattern.match_count.min(checked);
                let failing = checked.saturating_sub(valid);
                contributions.push(Self::pattern_contribution(
                    &profile.name,
                    &pattern.name,
                    checked,
                    failing,
                    ContributionCoverage::Complete,
                ));
            }
        }
        Self::metrics_from_contributions(contributions)
    }

    fn pattern_contribution(
        column: &str,
        pattern_name: &str,
        checked: usize,
        failing: usize,
        coverage: ContributionCoverage,
    ) -> QualityContribution {
        let mut rule = BTreeMap::new();
        rule.insert(
            "pattern".to_string(),
            ContributionRuleValue::Text(pattern_name.to_string()),
        );
        rule.insert(
            "min_confidence".to_string(),
            ContributionRuleValue::Float(0.5),
        );
        QualityContribution {
            column: Some(column.to_string()),
            component: "pattern_mismatch".to_string(),
            checked,
            failing,
            scored: true,
            rule,
            coverage,
        }
    }

    fn dominant_pattern(patterns: &[Pattern]) -> Option<&Pattern> {
        patterns
            .iter()
            .filter(|pattern| pattern.confidence >= 0.5)
            .max_by(|left, right| {
                left.confidence
                    .total_cmp(&right.confidence)
                    .then_with(|| left.match_count.cmp(&right.match_count))
                    .then_with(|| right.name.cmp(&left.name))
            })
    }

    fn metrics_from_contributions(contributions: Vec<QualityContribution>) -> ValidityMetrics {
        let (values_checked, invalid_values) = contributions
            .iter()
            .fold((0usize, 0usize), |(checked, failing), c| {
                (checked + c.checked, failing + c.failing)
            });
        let valid_values = values_checked.saturating_sub(invalid_values);
        let valid_values_ratio = if values_checked == 0 {
            100.0
        } else {
            valid_values as f64 / values_checked as f64 * 100.0
        };

        ValidityMetrics {
            valid_values_ratio,
            invalid_values,
            values_checked,
            contributions,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnStats, DataType, Pattern, PatternCategory};

    fn profile(patterns: Option<Vec<Pattern>>) -> ColumnProfile {
        ColumnProfile {
            name: "email".to_string(),
            data_type: DataType::String,
            null_count: 0,
            total_count: 4,
            unique_count: Some(4),
            unique_count_is_approximate: Some(false),
            fingerprint: None,
            unique_count_lower_bound: None,
            invalid_count: None,
            type_homogeneity: None,
            locale_number_count: None,
            zero_padded_count: None,
            dot_grouped_count: None,
            pattern_values_checked: None,
            native_type: None,
            stats: ColumnStats::None,
            patterns,
        }
    }

    #[test]
    fn confidently_detected_pattern_drives_validity() {
        let data = HashMap::from([(
            "email".to_string(),
            vec![
                "a@example.com".to_string(),
                "b@example.com".to_string(),
                "not-an-email".to_string(),
                "".to_string(),
            ],
        )]);
        let patterns = vec![Pattern {
            name: "Email".to_string(),
            regex: String::new(),
            match_count: 2,
            match_percentage: 66.67,
            category: PatternCategory::Contact,
            confidence: 0.9,
        }];

        let metrics = ValidityCalculator::calculate(&data, &[profile(Some(patterns))]);

        assert_eq!(metrics.values_checked, 3);
        assert_eq!(metrics.invalid_values, 1);
        assert!((metrics.valid_values_ratio - 66.666).abs() < 0.01);
    }

    #[test]
    fn scan_validity_ranks_patterns_with_the_selected_locale() {
        let mut tally = LexicalTally::from_values(&["90210", "90210"]);
        tally.merge(&LexicalTally::from_values(&["90210", "90210", "other"]));
        let tallies = HashMap::from([("email".to_string(), tally)]);
        let columns = [profile(Some(vec![]))];

        let localized =
            ValidityCalculator::calculate_from_tallies(&tallies, &columns, Some(Locale::Us));
        assert_eq!(localized.values_checked, 5);
        assert_eq!(localized.invalid_values, 1);
        assert_eq!(localized.contributions.len(), 1);
        assert_eq!(localized.contributions[0].component, "pattern_mismatch");
        assert_eq!(localized.contributions[0].checked, 5);
        assert_eq!(localized.contributions[0].failing, 1);
        assert_eq!(
            localized.contributions[0].coverage,
            ContributionCoverage::Complete
        );
        let unlocalized = ValidityCalculator::calculate_from_tallies(&tallies, &columns, None);
        assert_eq!(unlocalized.values_checked, 0);
        assert_eq!(
            ValidityCalculator::calculate_from_tallies(
                &tallies,
                &[profile(None)],
                Some(Locale::Us)
            )
            .values_checked,
            0
        );
    }

    #[test]
    fn missing_or_weak_pattern_is_not_assessed() {
        let data = HashMap::from([("email".to_string(), vec!["x".to_string()])]);
        let weak = Pattern {
            name: "Email".to_string(),
            regex: String::new(),
            match_count: 1,
            match_percentage: 10.0,
            category: PatternCategory::Contact,
            confidence: 0.2,
        };

        assert_eq!(
            ValidityCalculator::calculate(&data, &[profile(None)]).values_checked,
            0
        );
        assert_eq!(
            ValidityCalculator::calculate(&data, &[profile(Some(vec![weak]))]).values_checked,
            0
        );
    }
}
