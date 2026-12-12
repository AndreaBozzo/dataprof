//! Completeness Dimension (ISO 8000-8)
//!
//! Measures the presence of all required data elements.
//! Key metrics: missing values ratio, complete records ratio, null columns.

use crate::core::config::IsoQualityConfig;
use crate::core::errors::DataProfilerError;
use crate::quality::{ContributionCoverage, ContributionRuleValue, QualityContribution};
use crate::types::{ColumnProfile, RowCompletenessSummary};
use std::collections::{BTreeMap, HashMap};

/// Completeness metrics container
#[derive(Debug)]
pub(crate) struct CompletenessMetrics {
    pub missing_values_ratio: f64,
    pub complete_records_ratio: f64,
    pub null_columns: Vec<String>,
    pub total_cells: usize,
    pub contributions: Vec<QualityContribution>,
}

/// Calculator for completeness dimension metrics
pub(crate) struct CompletenessCalculator<'a> {
    thresholds: &'a IsoQualityConfig,
    row_completeness: Option<RowCompletenessSummary>,
}

impl<'a> CompletenessCalculator<'a> {
    pub fn new(thresholds: &'a IsoQualityConfig) -> Self {
        Self {
            thresholds,
            row_completeness: None,
        }
    }

    /// Supply an engine's exact full-stream complete-record count.
    pub fn with_row_completeness(mut self, summary: Option<RowCompletenessSummary>) -> Self {
        self.row_completeness = summary;
        self
    }

    /// Build the table-wide `incomplete_rows` contribution from the exact row
    /// tracker when available, otherwise from the per-column null lower bound.
    fn incomplete_rows_contribution(
        &self,
        column_profiles: &[ColumnProfile],
        null_cells: usize,
    ) -> Option<QualityContribution> {
        if let Some(summary) = self.row_completeness {
            if summary.rows_checked == 0 {
                return None;
            }
            return Some(QualityContribution {
                column: None,
                component: "incomplete_rows".to_string(),
                checked: summary.rows_checked,
                failing: summary.rows_checked.saturating_sub(summary.complete_rows),
                scored: false,
                rule: BTreeMap::new(),
                coverage: ContributionCoverage::Complete,
            });
        }

        let total_rows = column_profiles.first().map(|p| p.total_count).unwrap_or(0);
        if total_rows == 0 {
            return None;
        }
        let mut rule = BTreeMap::new();
        rule.insert(
            "mode".to_string(),
            ContributionRuleValue::Text("lower_bound".to_string()),
        );
        Some(QualityContribution {
            column: None,
            component: "incomplete_rows".to_string(),
            checked: total_rows,
            failing: null_cells.min(total_rows),
            scored: false,
            rule,
            coverage: ContributionCoverage::Complete,
        })
    }

    fn summarize(
        &self,
        contributions: Vec<QualityContribution>,
        column_profiles: &[ColumnProfile],
    ) -> CompletenessMetrics {
        let (total_cells, null_cells) = contributions
            .iter()
            .filter(|c| c.component == "null_cells")
            .fold((0usize, 0usize), |(checked, failing), c| {
                (checked + c.checked, failing + c.failing)
            });
        let missing_values_ratio = if total_cells == 0 {
            0.0
        } else {
            (null_cells as f64 / total_cells as f64) * 100.0
        };
        let complete_records_ratio = contributions
            .iter()
            .find(|c| c.component == "incomplete_rows")
            .map_or(100.0, |c| {
                if c.checked == 0 {
                    100.0
                } else {
                    (c.checked.saturating_sub(c.failing) as f64 / c.checked as f64) * 100.0
                }
            });
        let null_columns = self.identify_null_columns(column_profiles);

        CompletenessMetrics {
            missing_values_ratio,
            complete_records_ratio,
            null_columns,
            total_cells,
            contributions,
        }
    }

    /// Calculate completeness dimension metrics
    pub fn calculate(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        total_rows: usize,
    ) -> Result<CompletenessMetrics, DataProfilerError> {
        // Prefer ColumnProfile counters for missing_values_ratio when available,
        // because the reservoir sample does not include empty/null values.
        if !column_profiles.is_empty() {
            return self.calculate_from_profiles(column_profiles);
        }

        let mut column_names: Vec<&String> = data.keys().collect();
        column_names.sort();
        let mut contributions = Vec::new();
        for name in column_names {
            let values = &data[name];
            if values.is_empty() {
                continue;
            }
            let nulls = values
                .iter()
                .filter(|s| dataprof_core::ColumnNullMatcher::default().is_text_null(s))
                .count();
            contributions.push(QualityContribution {
                column: Some(name.clone()),
                component: "null_cells".to_string(),
                checked: values.len(),
                failing: nulls,
                scored: true,
                rule: BTreeMap::new(),
                coverage: ContributionCoverage::Complete,
            });
        }
        if total_rows > 0 {
            let mut complete_rows = 0;
            for row_idx in 0..total_rows {
                let is_complete = data.values().all(|column| {
                    column.get(row_idx).is_some_and(|v| {
                        !dataprof_core::ColumnNullMatcher::default().is_text_null(v)
                    })
                });
                if is_complete {
                    complete_rows += 1;
                }
            }
            contributions.push(QualityContribution {
                column: None,
                component: "incomplete_rows".to_string(),
                checked: total_rows,
                failing: total_rows.saturating_sub(complete_rows),
                scored: false,
                rule: BTreeMap::new(),
                coverage: ContributionCoverage::Complete,
            });
        }
        Ok(self.summarize(contributions, column_profiles))
    }

    /// Compute completeness from global [`ColumnProfile`] counters (exact for streaming).
    ///
    /// `missing_values_ratio` and `null_columns` are exact. So is
    /// `complete_records_ratio` when the engine supplied a row-level count
    /// via [`Self::with_row_completeness`]; otherwise it degrades to the
    /// lower bound documented on [`Self::incomplete_rows_contribution`].
    pub fn calculate_from_profiles(
        &self,
        column_profiles: &[ColumnProfile],
    ) -> Result<CompletenessMetrics, DataProfilerError> {
        let mut contributions = Vec::new();
        let mut null_cells = 0usize;
        for profile in column_profiles {
            if profile.total_count == 0 {
                continue;
            }
            null_cells += profile.null_count;
            contributions.push(QualityContribution {
                column: Some(profile.name.clone()),
                component: "null_cells".to_string(),
                checked: profile.total_count,
                failing: profile.null_count,
                scored: true,
                rule: BTreeMap::new(),
                coverage: ContributionCoverage::Complete,
            });
        }
        if let Some(row_contribution) =
            self.incomplete_rows_contribution(column_profiles, null_cells)
        {
            contributions.push(row_contribution);
        }
        Ok(self.summarize(contributions, column_profiles))
    }

    /// Identify columns with null percentage above ISO threshold
    /// Uses configurable max_null_percentage from ISO thresholds (default: 50%)
    fn identify_null_columns(&self, column_profiles: &[ColumnProfile]) -> Vec<String> {
        let threshold = self.thresholds.max_null_percentage / 100.0;

        column_profiles
            .iter()
            .filter(|profile| {
                if profile.total_count == 0 {
                    false
                } else {
                    (profile.null_count as f64 / profile.total_count as f64) > threshold
                }
            })
            .map(|profile| profile.name.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{
        CompletenessInput, CompletenessScenario, assert_completeness, column_data,
        expected_completeness, null_threshold, string_profile,
    };
    use super::*;
    use crate::types::RowCompletenessSummary;

    #[test]
    fn completeness_scenarios_cover_boundaries() {
        let scenarios = vec![
            CompletenessScenario {
                name: "empty input is computed but neutral",
                input: CompletenessInput::Profiles(vec![]),
                config: IsoQualityConfig::default(),
                row_completeness: None,
                expected: expected_completeness(0.0, 100.0, &[], 0),
            },
            CompletenessScenario {
                name: "perfect raw rows",
                input: CompletenessInput::Rows {
                    data: column_data(&[("a", &["x", "y"]), ("b", &["1", "2"])]),
                    total_rows: 2,
                },
                config: IsoQualityConfig::default(),
                row_completeness: None,
                expected: expected_completeness(0.0, 100.0, &[], 4),
            },
            CompletenessScenario {
                name: "exact null threshold is not a null column",
                input: CompletenessInput::Profiles(vec![string_profile("boundary", 100, 25)]),
                config: null_threshold(25.0),
                row_completeness: None,
                expected: expected_completeness(25.0, 75.0, &[], 100),
            },
            CompletenessScenario {
                name: "row count wins over the null-cell bound",
                input: CompletenessInput::Profiles(vec![
                    string_profile("partial", 100, 10),
                    string_profile("mostly_null", 100, 60),
                ]),
                config: IsoQualityConfig::default(),
                // Every `partial` null shares a row with a `mostly_null` one,
                // so 40 rows are complete where the bound would say 30.
                row_completeness: Some(RowCompletenessSummary {
                    complete_rows: 40,
                    rows_checked: 100,
                }),
                expected: expected_completeness(35.0, 40.0, &["mostly_null"], 200),
            },
            CompletenessScenario {
                name: "without a row count the bound is all that is available",
                input: CompletenessInput::Profiles(vec![
                    string_profile("partial", 100, 10),
                    string_profile("mostly_null", 100, 60),
                ]),
                config: IsoQualityConfig::default(),
                row_completeness: None,
                expected: expected_completeness(35.0, 30.0, &["mostly_null"], 200),
            },
            CompletenessScenario {
                name: "more null cells than rows bottoms the bound out at zero",
                input: CompletenessInput::Profiles(vec![
                    string_profile("a", 10, 7),
                    string_profile("b", 10, 7),
                ]),
                config: IsoQualityConfig::default(),
                row_completeness: None,
                expected: expected_completeness(70.0, 0.0, &["a", "b"], 20),
            },
        ];

        for scenario in scenarios {
            let calculator = CompletenessCalculator::new(&scenario.config)
                .with_row_completeness(scenario.row_completeness);
            let actual = match &scenario.input {
                CompletenessInput::Rows { data, total_rows } => {
                    calculator.calculate(data, &[], *total_rows)
                }
                CompletenessInput::Profiles(profiles) => {
                    calculator.calculate_from_profiles(profiles)
                }
            }
            .unwrap_or_else(|error| panic!("scenario `{}` failed: {error}", scenario.name));

            assert_completeness(scenario.name, &actual, &scenario.expected);
        }
    }
}
