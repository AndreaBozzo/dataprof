//! Uniqueness Dimension (ISO 8000-110)
//!
//! Measures duplicate detection and key uniqueness.
//! Key metrics: duplicate rows, key uniqueness, high cardinality warnings.

use super::utils::is_likely_id_column;
use crate::core::config::IsoQualityConfig;
use crate::core::errors::DataProfilerError;
use crate::quality::{
    ContributionCoverage, ContributionRuleValue, QualityContribution, RowDuplicateSummary,
};
use crate::types::ColumnProfile;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Uniqueness metrics container
#[derive(Debug)]
pub(crate) struct UniquenessMetrics {
    pub duplicate_rows: usize,
    pub key_uniqueness: Option<f64>,
    pub high_cardinality_warning: bool,
    pub rows_checked: usize,
    pub key_column: Option<String>,
    /// Non-null values of `key_column`, the units of `key_uniqueness`.
    pub key_values_checked: Option<usize>,
    pub duplicate_rows_approximate: bool,
    /// The row tracker's exact limit, when a tracker counted the rows.
    pub duplicate_rows_exact_limit: Option<usize>,
    pub contributions: Vec<QualityContribution>,
}

/// The key uniqueness component: its share, the column it describes, the
/// values it was measured over, and how many repeated values it held.
struct KeyUniqueness {
    column: Option<String>,
    values_checked: Option<usize>,
    repeated: Option<usize>,
    approximate: bool,
}

impl KeyUniqueness {
    /// No key signal: no column, so nothing was measured.
    fn none() -> Self {
        Self {
            column: None,
            values_checked: None,
            repeated: None,
            approximate: false,
        }
    }
}

/// Calculator for uniqueness dimension metrics
pub(crate) struct UniquenessCalculator<'a> {
    thresholds: &'a IsoQualityConfig,
    /// Columns the retained-value duplicate scan leaves out of each row.
    row_ignore_columns: &'a [String],
}

impl<'a> UniquenessCalculator<'a> {
    pub fn new(thresholds: &'a IsoQualityConfig) -> Self {
        Self {
            thresholds,
            row_ignore_columns: &[],
        }
    }

    pub fn with_row_ignore_columns(mut self, columns: &'a [String]) -> Self {
        self.row_ignore_columns = columns;
        self
    }

    /// Calculate uniqueness dimension metrics.
    ///
    /// `row_duplicates` carries full-stream duplicate counts from an
    /// engine's row tracker; when present it supersedes the sample-based
    /// duplicate scan (which only works on provably row-aligned samples).
    #[cfg(test)]
    pub fn calculate(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        total_rows: usize,
        identifier_columns: &[String],
        row_duplicates: Option<RowDuplicateSummary>,
    ) -> Result<UniquenessMetrics, DataProfilerError> {
        self.calculate_with_context(
            data,
            column_profiles,
            total_rows,
            identifier_columns,
            row_duplicates,
            false,
        )
    }

    /// Calculate uniqueness dimension metrics with caller provenance (`is_bifurcated`)
    /// so sample-scanned duplicate counts record sampled coverage matching
    /// `sampled_dimensions`.
    pub fn calculate_with_context(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
        total_rows: usize,
        identifier_columns: &[String],
        row_duplicates: Option<RowDuplicateSummary>,
        is_bifurcated: bool,
    ) -> Result<UniquenessMetrics, DataProfilerError> {
        let from_tracker = row_duplicates.is_some_and(|summary| summary.rows_checked > 0);
        let (dup_count, rows_scanned, duplicate_rows_approximate, duplicate_rows_exact_limit) =
            match row_duplicates {
                Some(summary) if summary.rows_checked > 0 => (
                    summary.duplicate_rows,
                    summary.rows_checked,
                    summary.approximate,
                    Some(summary.exact_limit),
                ),
                _ => {
                    let (duplicates, rows) =
                        self.count_exact_duplicate_rows(data, column_profiles)?;
                    (duplicates, rows, false, None)
                }
            };
        let key = Self::calculate_key_uniqueness(column_profiles, identifier_columns)?;
        let high_cardinality_warning =
            self.check_high_cardinality(column_profiles, identifier_columns);

        let mut contributions = Vec::new();
        if rows_scanned > 0 {
            let mut rule = BTreeMap::new();
            if let Some(limit) = duplicate_rows_exact_limit {
                rule.insert(
                    "exact_limit".to_string(),
                    ContributionRuleValue::from_usize(limit),
                );
            }
            let exact = !duplicate_rows_approximate && (from_tracker || !is_bifurcated);
            contributions.push(QualityContribution {
                column: None,
                component: "duplicate_rows".to_string(),
                checked: rows_scanned,
                failing: dup_count,
                scored: true,
                rule,
                coverage: if exact {
                    ContributionCoverage::Complete
                } else {
                    ContributionCoverage::Sampled {
                        sample_size: rows_scanned,
                        population: total_rows.max(rows_scanned),
                    }
                },
            });
        }
        if let (Some(key_col), Some(values), Some(repeated)) =
            (key.column.as_ref(), key.values_checked, key.repeated)
            && values > 0
        {
            let mut rule = BTreeMap::new();
            rule.insert(
                "key_source".to_string(),
                ContributionRuleValue::Text("declared".to_string()),
            );
            contributions.push(QualityContribution {
                column: Some(key_col.clone()),
                component: "key_duplicates".to_string(),
                checked: values,
                failing: repeated,
                scored: true,
                rule,
                coverage: if key.approximate {
                    ContributionCoverage::Sampled {
                        sample_size: values,
                        population: values,
                    }
                } else {
                    ContributionCoverage::Complete
                },
            });
        }

        let (rows_checked, duplicate_rows) = contributions
            .iter()
            .find(|c| c.component == "duplicate_rows")
            .map_or((0, 0), |c| (c.checked, c.failing));
        let key_uniqueness = contributions
            .iter()
            .find(|c| c.component == "key_duplicates")
            .map(|c| (c.checked.saturating_sub(c.failing) as f64 / c.checked as f64) * 100.0);

        Ok(UniquenessMetrics {
            duplicate_rows,
            key_uniqueness,
            high_cardinality_warning,
            rows_checked,
            key_column: key.column,
            key_values_checked: key.values_checked,
            duplicate_rows_approximate,
            duplicate_rows_exact_limit,
            contributions,
        })
    }

    /// Count exact duplicate rows; returns `(duplicates, rows_scanned)`.
    ///
    /// The per-column sample arrays are only row-aligned when every column
    /// kept every value: null-like values never enter the reservoir, and
    /// past its capacity each column is evicted independently. Comparing
    /// misaligned columns fabricates duplicates out of unrelated values, so
    /// when alignment cannot be proven (unequal lengths, or lengths that
    /// don't match the known row count) this returns `(0, 0)` — "not
    /// assessed" — rather than a plausible-looking wrong count. Ignored
    /// columns take no part: neither their values nor their lengths count, and
    /// with no column left to compare the rows are not assessed either.
    fn count_exact_duplicate_rows(
        &self,
        data: &HashMap<String, Vec<String>>,
        column_profiles: &[ColumnProfile],
    ) -> Result<(usize, usize), DataProfilerError> {
        let compared: Vec<&Vec<String>> = data
            .iter()
            .filter(|(name, _)| !self.row_ignore_columns.contains(name))
            .map(|(_, values)| values)
            .collect();
        let Some(total_rows) = compared.first().map(|values| values.len()) else {
            return Ok((0, 0));
        };

        let aligned_lengths = compared.iter().all(|column| column.len() == total_rows);
        let matches_known_row_count = match column_profiles.first() {
            Some(profile) => profile.total_count == total_rows,
            None => true,
        };
        if !aligned_lengths || !matches_known_row_count {
            return Ok((0, 0));
        }

        let mut row_signatures = HashSet::new();
        let mut duplicates = 0;

        for row_idx in 0..total_rows {
            let row_signature: Vec<&String> =
                compared.iter().map(|column| &column[row_idx]).collect();

            if !row_signatures.insert(row_signature) {
                duplicates += 1;
            }
        }

        Ok((duplicates, total_rows))
    }

    /// Calculate key uniqueness percentage, the column it describes and the
    /// key values it was measured over.
    ///
    /// Returns no column when no key column was declared or its unique
    /// count is unavailable — the caller treats that as "no key signal"
    /// rather than "perfect key". A key column with no non-null value is
    /// named, with 0 values checked: identified, but nothing to measure.
    fn calculate_key_uniqueness(
        column_profiles: &[ColumnProfile],
        identifier_columns: &[String],
    ) -> Result<KeyUniqueness, DataProfilerError> {
        // Only a declared key, the first `identifier_columns` entry the
        // source has. A name cannot tell a table's key from a foreign key, so
        // guessing from names let column order pick the key (#1065).
        let key_column = identifier_columns.iter().find_map(|name| {
            column_profiles
                .iter()
                .find(|profile| profile.name == name.as_str())
        });

        let Some(key_col) = key_column else {
            // No key column found: no key signal
            return Ok(KeyUniqueness::none());
        };
        let Some(unique_count) = key_col.unique_count else {
            // unique_count unavailable: no evidence either way
            return Ok(KeyUniqueness::none());
        };
        // The units are the key's non-null values, as `unique_count` counts
        // them: a null is completeness's finding, not a repeated key (#1005).
        // A key holding no value has no uniqueness to measure.
        let values = key_col.total_count.saturating_sub(key_col.null_count);
        let repeated = (values > 0).then(|| values.saturating_sub(unique_count));
        Ok(KeyUniqueness {
            column: Some(key_col.name.clone()),
            values_checked: Some(values),
            repeated,
            approximate: key_col.unique_count_is_approximate == Some(true),
        })
    }

    /// Check for high cardinality warning over each column's non-null values.
    ///
    /// Flags when any non-identifier column has a distinct-value ratio
    /// (`unique_count / (total_count - null_count)`) strictly above
    /// `high_cardinality_threshold` (default: 95%). Columns with no distinct
    /// count or no non-null values do not trigger the warning.
    fn check_high_cardinality(
        &self,
        column_profiles: &[ColumnProfile],
        identifier_columns: &[String],
    ) -> bool {
        let threshold = self.thresholds.high_cardinality_threshold / 100.0;

        column_profiles.iter().any(|profile| {
            let Some(cardinality_ratio) = profile.uniqueness_ratio() else {
                return false;
            };
            // Flag if a column exceeds threshold (excluding obvious ID columns)
            let is_identifier =
                identifier_columns.contains(&profile.name) || is_likely_id_column(&profile.name);
            cardinality_ratio > threshold && !is_identifier
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DataType;

    fn profile(name: &str, total: usize, unique: Option<usize>) -> ColumnProfile {
        let mut profile = ColumnProfile::new(name, DataType::String, total, 0);
        profile.unique_count = unique;
        profile.unique_count_is_approximate = unique.map(|_| false);
        profile.patterns = Some(vec![]);
        profile
    }

    fn column(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    fn cardinality_column(total: usize, unique: usize) -> Vec<String> {
        (0..total).map(|i| (i % unique).to_string()).collect()
    }

    #[test]
    fn test_uniqueness_case_table() {
        struct Case {
            name: &'static str,
            data: HashMap<String, Vec<String>>,
            profiles: Vec<ColumnProfile>,
            total_rows: usize,
            duplicate_rows: usize,
            rows_checked: usize,
            /// `identifier_columns`, the only source of a key.
            declared: &'static [&'static str],
            key_uniqueness: Option<f64>,
            key_column: Option<&'static str>,
            high_cardinality_warning: bool,
        }

        let cases = [
            Case {
                name: "all rows distinct",
                data: HashMap::from([("city".to_string(), column(&["a", "b", "c"]))]),
                profiles: vec![profile("city", 3, Some(3))],
                total_rows: 3,
                duplicate_rows: 0,
                rows_checked: 3,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                high_cardinality_warning: true, // 3/3 unique, non-id column
            },
            Case {
                name: "one exact duplicate row",
                data: HashMap::from([("city".to_string(), column(&["a", "b", "a"]))]),
                profiles: vec![profile("city", 3, Some(2))],
                total_rows: 3,
                duplicate_rows: 1,
                rows_checked: 3,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                high_cardinality_warning: false,
            },
            Case {
                name: "all rows identical",
                data: HashMap::from([("city".to_string(), column(&["a", "a", "a", "a"]))]),
                profiles: vec![profile("city", 4, Some(1))],
                total_rows: 4,
                duplicate_rows: 3,
                rows_checked: 4,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                high_cardinality_warning: false,
            },
            Case {
                name: "fully unique identifier column",
                data: HashMap::from([("user_id".to_string(), column(&["1", "2", "3"]))]),
                profiles: vec![profile("user_id", 3, Some(3))],
                total_rows: 3,
                duplicate_rows: 0,
                rows_checked: 3,
                declared: &["user_id"],
                key_uniqueness: Some(100.0),
                key_column: Some("user_id"),
                high_cardinality_warning: false, // id columns are excluded
            },
            Case {
                name: "partially unique identifier column",
                data: HashMap::from([("user_id".to_string(), column(&["1", "2", "2", "3"]))]),
                profiles: vec![profile("user_id", 4, Some(3))],
                total_rows: 4,
                duplicate_rows: 1,
                rows_checked: 4,
                declared: &["user_id"],
                key_uniqueness: Some(75.0),
                key_column: Some("user_id"),
                high_cardinality_warning: false,
            },
            Case {
                // A name cannot tell a table's key from a foreign key (#1065).
                name: "undeclared identifier-like column is no key",
                data: HashMap::from([("user_id".to_string(), column(&["1", "2", "2", "3"]))]),
                profiles: vec![profile("user_id", 4, Some(3))],
                total_rows: 4,
                duplicate_rows: 1,
                rows_checked: 4,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                high_cardinality_warning: false,
            },
            Case {
                name: "high cardinality just below threshold",
                data: HashMap::from([("note".to_string(), cardinality_column(100, 94))]),
                profiles: vec![profile("note", 100, Some(94))],
                total_rows: 100,
                duplicate_rows: 6,
                rows_checked: 100,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                high_cardinality_warning: false,
            },
            Case {
                name: "high cardinality at threshold (not above)",
                data: HashMap::from([("note".to_string(), cardinality_column(100, 95))]),
                profiles: vec![profile("note", 100, Some(95))],
                total_rows: 100,
                duplicate_rows: 5,
                rows_checked: 100,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                // 95/100 == threshold exactly; the check requires strictly above
                high_cardinality_warning: false,
            },
            Case {
                name: "high cardinality above threshold",
                data: HashMap::from([("note".to_string(), cardinality_column(100, 96))]),
                profiles: vec![profile("note", 100, Some(96))],
                total_rows: 100,
                duplicate_rows: 4,
                rows_checked: 100,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                high_cardinality_warning: true,
            },
            Case {
                name: "empty input",
                data: HashMap::new(),
                profiles: vec![],
                total_rows: 0,
                duplicate_rows: 0,
                rows_checked: 0,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                high_cardinality_warning: false,
            },
            Case {
                name: "single row",
                data: HashMap::from([("city".to_string(), column(&["a"]))]),
                profiles: vec![profile("city", 1, Some(1))],
                total_rows: 1,
                duplicate_rows: 0,
                rows_checked: 1,
                declared: &[],
                key_uniqueness: None,
                key_column: None,
                high_cardinality_warning: true, // 1/1 unique, non-id column
            },
        ];

        let thresholds = IsoQualityConfig::default();
        let calculator = UniquenessCalculator::new(&thresholds);

        for case in cases {
            let metrics = calculator
                .calculate(
                    &case.data,
                    &case.profiles,
                    case.total_rows,
                    &case
                        .declared
                        .iter()
                        .map(|name| name.to_string())
                        .collect::<Vec<_>>(),
                    None,
                )
                .unwrap_or_else(|e| panic!("{}: calculation failed: {e}", case.name));

            assert_eq!(
                metrics.duplicate_rows, case.duplicate_rows,
                "{}: duplicate_rows",
                case.name
            );
            assert_eq!(
                metrics.rows_checked, case.rows_checked,
                "{}: rows_checked",
                case.name
            );
            match (metrics.key_uniqueness, case.key_uniqueness) {
                (Some(got), Some(want)) => assert!(
                    (got - want).abs() < 0.01,
                    "{}: key_uniqueness {got} != {want}",
                    case.name
                ),
                (got, want) => assert_eq!(got, want, "{}: key_uniqueness", case.name),
            }
            assert_eq!(
                metrics.key_column.as_deref(),
                case.key_column,
                "{}: key_column",
                case.name
            );
            assert_eq!(
                metrics.high_cardinality_warning, case.high_cardinality_warning,
                "{}: high_cardinality_warning",
                case.name
            );
            assert!(
                !metrics.duplicate_rows_approximate,
                "{}: sample-scan duplicates are never approximate",
                case.name
            );
        }
    }

    #[test]
    fn test_row_duplicate_summary_supersedes_sample_scan() {
        let thresholds = IsoQualityConfig::default();
        let calculator = UniquenessCalculator::new(&thresholds);
        // Misaligned sample (2 vs 3 values): the scan alone would refuse it.
        let data = HashMap::from([
            ("a".to_string(), column(&["x", "y"])),
            ("b".to_string(), column(&["1", "2", "3"])),
        ]);
        let profiles = vec![profile("a", 1000, Some(2)), profile("b", 1000, Some(3))];

        let without = calculator
            .calculate(&data, &profiles, 1000, &[], None)
            .expect("scan-only path");
        assert_eq!(without.rows_checked, 0, "misaligned sample must not scan");

        let summary = RowDuplicateSummary {
            duplicate_rows: 40,
            rows_checked: 1000,
            approximate: true,
            exact_limit: crate::EXACT_CARDINALITY_THRESHOLD,
            max_duplicate_rows: 40,
        };
        let with = calculator
            .calculate(&data, &profiles, 1000, &[], Some(summary))
            .expect("summary path");
        assert_eq!(with.duplicate_rows, 40);
        assert_eq!(with.rows_checked, 1000);
        assert!(with.duplicate_rows_approximate);
    }

    #[test]
    fn test_misaligned_sample_lengths_are_not_scanned() {
        let thresholds = IsoQualityConfig::default();
        let calculator = UniquenessCalculator::new(&thresholds);
        let data = HashMap::from([
            ("a".to_string(), column(&["x", "x", "x"])),
            ("b".to_string(), column(&["1", "1"])),
        ]);
        let profiles = vec![profile("a", 3, Some(1)), profile("b", 3, Some(1))];

        let metrics = calculator
            .calculate(&data, &profiles, 3, &[], None)
            .expect("metrics");
        assert_eq!(metrics.duplicate_rows, 0);
        assert_eq!(metrics.rows_checked, 0);
    }

    /// An ignored column adds nothing to a row, and its missing values do not
    /// misalign the others (#1710).
    #[test]
    fn ignored_columns_take_no_part_in_the_retained_duplicate_scan() {
        let thresholds = IsoQualityConfig::default();
        let load = ["load".to_string()];
        let both = ["id".to_string(), "load".to_string()];
        let id = column(&["1", "1", "2"]);
        for (name, load_values, ignored, expected) in [
            ("compared", column(&["a", "b", "c"]), &[][..], (0, 3)),
            ("ignored", column(&["a", "b", "c"]), &load[..], (1, 3)),
            (
                "ignored, with a null",
                column(&["a", "b"]),
                &load[..],
                (1, 3),
            ),
            ("nothing left", column(&["a", "b", "c"]), &both[..], (0, 0)),
        ] {
            let data = HashMap::from([
                ("id".to_string(), id.clone()),
                ("load".to_string(), load_values),
            ]);
            let profiles = [profile("id", 3, Some(2)), profile("load", 3, Some(3))];
            let metrics = UniquenessCalculator::new(&thresholds)
                .with_row_ignore_columns(ignored)
                .calculate(&data, &profiles, 3, &[], None)
                .unwrap();
            assert_eq!(
                (metrics.duplicate_rows, metrics.rows_checked),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn no_key_gives_none_and_declared_key_gives_its_share() {
        let thresholds = IsoQualityConfig::default();
        let calculator = UniquenessCalculator::new(&thresholds);
        let data = HashMap::from([("id".to_string(), column(&["1", "2", "2", "3"]))]);
        let profiles = vec![profile("id", 4, Some(3))];

        let no_key = calculator
            .calculate(&data, &profiles, 4, &[], None)
            .expect("no key");
        assert_eq!(no_key.key_column, None);
        assert_eq!(no_key.key_uniqueness, None);

        let declared = calculator
            .calculate(&data, &profiles, 4, &["id".to_string()], None)
            .expect("declared key");
        assert_eq!(declared.key_column.as_deref(), Some("id"));
        assert_eq!(declared.key_uniqueness, Some(75.0));

        let mut all_null_profile = profile("id", 4, Some(0));
        all_null_profile.null_count = 4;
        let all_null = calculator
            .calculate(
                &HashMap::new(),
                &[all_null_profile],
                4,
                &["id".to_string()],
                None,
            )
            .expect("all-null declared key");
        assert_eq!(all_null.key_column.as_deref(), Some("id"));
        assert_eq!(all_null.key_values_checked, Some(0));
        assert_eq!(all_null.key_uniqueness, None);
    }

    #[test]
    fn high_cardinality_warning_counts_over_non_null_values() {
        let thresholds = IsoQualityConfig::default();
        let calculator = UniquenessCalculator::new(&thresholds);

        let make = |total: usize, nulls: usize, unique: Option<usize>| {
            let mut p = profile("note", total, unique);
            p.null_count = nulls;
            p
        };

        // 100 distinct non-null values + 100 nulls -> ratio 1.0 > 0.95 -> warning.
        let half_null_distinct = calculator
            .calculate(
                &HashMap::new(),
                &[make(200, 100, Some(100))],
                200,
                &[],
                None,
            )
            .unwrap();
        assert!(half_null_distinct.high_cardinality_warning);

        // 200 nulls -> no ratio -> no warning.
        let all_null = calculator
            .calculate(&HashMap::new(), &[make(200, 200, Some(0))], 200, &[], None)
            .unwrap();
        assert!(!all_null.high_cardinality_warning);

        // 95 distinct out of 100 non-nulls (+ 100 nulls) -> exactly 0.95 (not >) -> no warning.
        let at_threshold = calculator
            .calculate(&HashMap::new(), &[make(200, 100, Some(95))], 200, &[], None)
            .unwrap();
        assert!(!at_threshold.high_cardinality_warning);

        // 96 distinct out of 100 non-nulls (+ 100 nulls) -> 0.96 > 0.95 -> warning.
        let above_threshold = calculator
            .calculate(&HashMap::new(), &[make(200, 100, Some(96))], 200, &[], None)
            .unwrap();
        assert!(above_threshold.high_cardinality_warning);
    }
}
