//! Whether two reports hold the same content, and the rule that limits how
//! long it may stay the same ([`QualityPolicy::max_unchanged_days`], #1546).

use super::{
    BaselineReading, Check, CheckCode, CheckStatus, Expectation, MetricValue, NotEvaluated,
    QualityPolicy, columns_by_name, fingerprint_gap, not_evaluated_change,
    pair_fingerprint_changed, unenumerated_columns,
};
use crate::report_delta::{ReportDelta, ReportSide, Sides};

/// What two reports settle about the content they describe.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ContentChange {
    /// The same bytes, or the same rows and column values.
    Unchanged,
    /// A row count, column set or column value that differs.
    Changed,
    /// Nothing recorded differs, and something that could was not compared.
    Undecided {
        reason: NotEvaluated,
        /// The column whose values could not be compared, when one is why.
        column: Option<String>,
    },
}

/// Compare the content behind the two sides `delta` was computed from.
///
/// An equal `content_sha256` settles it alone: the bytes are the same,
/// whatever each run read of them. A different one settles nothing, since
/// the same rows can be written again as different bytes. A column can
/// prove a change, but only whole rows can establish equality (#1636).
pub(crate) fn content_change(delta: &ReportDelta, sides: &Sides<&ReportSide>) -> ContentChange {
    if let (Some(a), Some(b)) = (sides.a.content_sha256(), sides.b.content_sha256())
        && a == b
    {
        return ContentChange::Unchanged;
    }
    let undecided = |reason, column| ContentChange::Undecided { reason, column };
    if sides.a.unchanged_ignore_columns != sides.b.unchanged_ignore_columns {
        return undecided(
            NotEvaluated::SettingChanged {
                setting: "unchanged_ignore_columns".to_string(),
            },
            None,
        );
    }
    let (a, b) = (&delta.reports.a, &delta.reports.b);
    let gap = b.evidence.gap().or(a.evidence.gap());
    let rows_differ = gap.is_none()
        && a.rows_processed
            .zip(b.rows_processed)
            .is_some_and(|(a, b)| a != b);
    let (hidden_a, hidden_b) = (unenumerated_columns(sides.a), unenumerated_columns(sides.b));
    // A column on one side only is a change when the other side lists every
    // column its source has.
    let columns_differ = (!delta.schema.added.is_empty() && hidden_a.is_none())
        || (!delta.schema.removed.is_empty() && hidden_b.is_none());
    if rows_differ || columns_differ {
        return ContentChange::Changed;
    }
    let ignored = &sides.b.unchanged_ignore_columns;
    let is_ignored = |name: &str| {
        ignored
            .binary_search_by(|column| column.as_str().cmp(name))
            .is_ok()
    };
    let columns = Sides {
        a: columns_by_name(sides.a),
        b: columns_by_name(sides.b),
    };
    let mut missing = None;
    for column in &delta.columns {
        let name = column.name.as_str();
        if is_ignored(name) {
            continue;
        }
        if let (Some(a), Some(b)) = (columns.a.get(name), columns.b.get(name)) {
            match pair_fingerprint_changed(delta, sides, name, name, a, b) {
                Some(true) => return ContentChange::Changed,
                Some(false) => (),
                None => {
                    missing.get_or_insert((name, a, b));
                }
            }
        }
    }
    if let Some(gap) = gap {
        return undecided(NotEvaluated::EvidenceIncomplete { gap }, None);
    }
    if let Some(reason) = hidden_b.or(hidden_a) {
        return undecided(reason, None);
    }
    if let Some((name, a, b)) = missing {
        return undecided(
            fingerprint_gap(delta, sides, name, name, a, b),
            Some(name.to_string()),
        );
    }
    let (Some(left), Some(right)) = (&sides.a.row_fingerprint, &sides.b.row_fingerprint) else {
        let missing = |side: &ReportSide| {
            side.row_fingerprint
                .is_none()
                .then_some("the report did not record a whole-row fingerprint")
        };
        return undecided(
            NotEvaluated::FingerprintUnavailable {
                baseline_cause: missing(sides.a),
                current_cause: missing(sides.b),
            },
            None,
        );
    };
    let left_def = delta
        .metric_semantics
        .a
        .as_ref()
        .and_then(|s| s.row_fingerprint);
    let right_def = delta
        .metric_semantics
        .b
        .as_ref()
        .and_then(|s| s.row_fingerprint);
    if left_def.is_none() || left_def != right_def {
        return undecided(
            NotEvaluated::DefinitionNotComparable {
                definition: "row_fingerprint".into(),
            },
            None,
        );
    }
    if left == right {
        ContentChange::Unchanged
    } else {
        ContentChange::Changed
    }
}

/// The day the baseline's history vouches for, when the content is unchanged.
///
/// A baseline that ignored a column says nothing about that column before its
/// own scan. If the current report compares the column again, the history
/// starts at the baseline's last day, where equal bytes prove the content.
pub(crate) fn unchanged_since(sides: &Sides<&ReportSide>) -> Option<chrono::NaiveDate> {
    let seen = sides.a.content_seen?;
    let covered = sides
        .a
        .unchanged_ignore_columns
        .iter()
        .all(|name| sides.b.unchanged_ignore_columns.contains(name));
    Some(if covered { seen.first } else { seen.last })
}

impl QualityPolicy {
    /// The check behind [`Self::max_unchanged_days`].
    pub(super) fn unchanged_days_check(
        &self,
        delta: &ReportDelta,
        sides: &Sides<&ReportSide>,
        max_days: u32,
    ) -> Check {
        let change = content_change(delta, sides);
        let first_seen = unchanged_since(sides);
        let days = sides.b.content_seen.and_then(|seen| match change {
            ContentChange::Changed => Some(seen.days_unchanged()),
            ContentChange::Unchanged => {
                first_seen.map(|first| seen.carried_from(first).days_unchanged())
            }
            ContentChange::Undecided { .. } => None,
        });
        let mut check = Check {
            code: CheckCode::MaxUnchangedDays,
            column: None,
            baseline_column: None,
            group: None,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: unchanged_days_expectation(max_days),
            observed: days.map(MetricValue::Days),
            scope: self.scope,
            evidence: delta.reports.b.evidence,
            bounds: None,
            baseline: Some(BaselineReading {
                observed: first_seen.map(MetricValue::Date),
                evidence: delta.reports.a.evidence,
                change: None,
                bounds: None,
            }),
            status: CheckStatus::Passed,
            message: String::new(),
        };
        if let ContentChange::Undecided { reason, column } = change {
            return undecided_check(check, reason, column.as_deref());
        }
        let Some(days) = days else {
            let (reason, message) = if sides.b.content_seen.is_none() {
                (
                    NotEvaluated::SettingUnrecorded {
                        setting: "content_seen".to_string(),
                    },
                    "the report did not record when its content was seen",
                )
            } else {
                (
                    NotEvaluated::NotInBaseline,
                    "the content is the same as the baseline's, which did not record when it \
                     was first seen",
                )
            };
            check.status = CheckStatus::NotEvaluated(reason);
            check.message = message.to_string();
            return check;
        };
        let (status, message) = if days > i64::from(max_days) {
            (
                CheckStatus::Failed,
                "the content has stayed the same for longer than allowed",
            )
        } else if change == ContentChange::Changed {
            (
                CheckStatus::Passed,
                "the content differs from the baseline's",
            )
        } else {
            (
                CheckStatus::Passed,
                "the content is the same as the baseline's, within the days allowed",
            )
        };
        check.status = status;
        check.message = message.to_string();
        check
    }
}

pub(super) fn unchanged_days_expectation(max_days: u32) -> Expectation {
    Expectation::AtMost {
        value: MetricValue::Days(i64::from(max_days)),
    }
}

fn undecided_check(mut check: Check, reason: NotEvaluated, column: Option<&str>) -> Check {
    if let Some(column) = column {
        let mut check = not_evaluated_change(check, reason, "this column's fingerprint");
        check.message = format!("column `{column}`: {}", check.message);
        return check;
    }
    check.message = match &reason {
        NotEvaluated::SettingChanged { setting } if setting == "unchanged_ignore_columns" => {
            "the two reports ignored different columns in the whole-row comparison"
        }
        NotEvaluated::FingerprintUnavailable { .. } => {
            "the column values match, but at least one report lacks a whole-row fingerprint"
        }
        NotEvaluated::DefinitionNotComparable { .. } => {
            "the reports do not record the same whole-row fingerprint definition"
        }
        NotEvaluated::EvidenceIncomplete { .. } => {
            "nothing read differs from the baseline, and part of the source was not read on at \
             least one side"
        }
        NotEvaluated::ColumnNotProfiled => {
            "nothing profiled differs from the baseline, and at least one report profiled a \
             selection of columns"
        }
        _ => {
            "nothing profiled differs from the baseline, and at least one report did not record \
             which columns it profiled"
        }
    }
    .to_string();
    check.status = CheckStatus::NotEvaluated(reason);
    check
}
