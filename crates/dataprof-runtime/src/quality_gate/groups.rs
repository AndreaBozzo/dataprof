//! Rules about the groups of a grouped profile (#1154).
//!
//! A rule inside [`GroupPolicy`] is a rule of [`QualityPolicy`] applied to each
//! group in turn: the group becomes a report of its own rows, and the same
//! check decides it. Only what is about the list of groups itself lives here.

use super::{
    AllowedValues, BaselineReading, Check, CheckCode, CheckStatus, Evidence, Expectation,
    MetricValue, NO_BASELINE, NotEvaluated, PolicyError, PolicyScope, QualityPolicy,
    date_order_settled, null_tokens_gap, scan_evidence,
};
use crate::profile_report::ProfileReport;
use crate::report_delta::{
    GroupKey, KeyGap, ReportDelta, ReportSide, is_date_key, key_gap, same_grouping,
};
use dataprof_core::{NativeType, ProfileGroups, SlashDateOrder};

/// Rules for the groups of a report profiled with `group_by`, set with
/// [`QualityPolicy::groups`] (#1154).
///
/// ```
/// use dataprof_runtime::{GroupPolicy, QualityPolicy};
///
/// let policy = QualityPolicy::new().groups(
///     GroupPolicy::new(QualityPolicy::new().min_rows(100).max_date_age("date", 3))
///         .require(["EMEA", "APAC"])
///         .forbid_removed(),
/// );
/// assert!(policy.validate().is_ok());
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct GroupPolicy {
    pub(super) rules: QualityPolicy,
    require: Vec<RequiredKey>,
    forbid_removed: bool,
}

/// A group the policy names.
#[derive(Debug, Clone)]
struct RequiredKey {
    /// `None` is the group of rows with a null key.
    key: Option<AllowedValues>,
    /// The key as the policy writes it, once per spelling. A null token matches
    /// a cell as written, and `key` holds canonical values (`TRUE` is `true`).
    /// A boolean has none, because text tokens never match one.
    written: Vec<String>,
}

impl GroupPolicy {
    /// Apply every rule of `rules` to each group. Its scope and timeliness
    /// clock are those of the policy that holds the groups.
    ///
    /// A rule about the whole table is refused by
    /// [`QualityPolicy::validate`]: quality and dimension scores, duplicate
    /// rows, key groups, column sets, findings, unchanged content and the date
    /// lag, which a report carries for the table alone.
    pub fn new(rules: QualityPolicy) -> Self {
        Self {
            rules,
            ..Self::default()
        }
    }

    /// Fail when the source holds no row of a named group. A key is read as
    /// the grouping column's cells are: `"1.0"` names the group `1`.
    pub fn require<I, S>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for key in keys {
            let mut value = AllowedValues::default();
            value.insert_text(key.as_ref());
            self = self.require_key(Some(value), Some(key.as_ref().to_string()));
        }
        self
    }

    /// [`require`](Self::require) the group of rows with a null key.
    pub fn require_null(self) -> Self {
        self.require_key(None, None)
    }

    pub(crate) fn require_key(
        mut self,
        key: Option<AllowedValues>,
        written: Option<String>,
    ) -> Self {
        match self.require.iter_mut().find(|named| named.key == key) {
            Some(named) => named.written.extend(written),
            None => self.require.push(RequiredKey {
                key,
                written: written.into_iter().collect(),
            }),
        }
        self
    }

    /// Fail when a group the baseline lists is no longer in the source. Needs
    /// [`QualityPolicy::evaluate_against`].
    pub fn forbid_removed(mut self) -> Self {
        self.forbid_removed = true;
        self
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rules.is_empty() && self.require.is_empty() && !self.forbid_removed
    }

    pub(super) fn has_change_rules(&self) -> bool {
        self.forbid_removed || self.rules.has_change_rules()
    }

    pub(super) fn validate(&self) -> Result<(), PolicyError> {
        if let Some(rule) = self.table_rule() {
            return Err(PolicyError::NotAGroupRule { rule });
        }
        if self.rules.is_empty() {
            return Ok(());
        }
        self.rules.validate()
    }

    /// The first rule that has nothing to read in a group.
    pub(crate) fn table_rule(&self) -> Option<&'static str> {
        let rules = &self.rules;
        [
            (rules.min_quality_score.is_some(), "min_quality_score"),
            (
                !rules.min_dimension_scores.is_empty(),
                "min_dimension_scores",
            ),
            (rules.max_duplicate_rows.is_some(), "max_duplicate_rows"),
            (
                !rules.unique_keys.is_empty(),
                "a column group in unique_columns",
            ),
            (!rules.require_metrics.is_empty(), "require_metrics"),
            (
                rules.max_quality_score_drop.is_some(),
                "max_quality_score_drop",
            ),
            (
                !rules.max_dimension_score_drops.is_empty(),
                "max_dimension_score_drops",
            ),
            (
                !rules.max_date_lag_increase.is_empty(),
                "max_date_lag_increase",
            ),
            (rules.max_unchanged_days.is_some(), "max_unchanged_days"),
            (!rules.require_columns.is_empty(), "require_columns"),
            (rules.exact_columns.is_some(), "exact_columns"),
            (rules.forbid_removed_columns, "forbid_removed_columns"),
            (rules.forbid_added_columns, "forbid_added_columns"),
            (!rules.forbid_findings.is_empty(), "forbid_findings"),
            (rules.groups.is_some(), "groups"),
        ]
        .into_iter()
        .find_map(|(stated, rule)| stated.then_some(rule))
    }
}

/// What the rules about change compare the groups with.
#[derive(Clone, Copy)]
pub(super) enum GroupBaseline<'a> {
    /// The policy states no rule about change.
    NotAsked,
    /// The caller allowed the missing baseline.
    Missing,
    Side(&'a ReportSide),
}

pub(super) fn groups_unavailable_message(state: &str) -> String {
    match state {
        "not_requested" => "the report was not profiled with group_by".to_string(),
        "exceeded" => "the grouping column holds more groups than group_limit, so none is listed. \
                       Profile again with a higher group_limit."
            .to_string(),
        "withheld" => "the grouping column matched a sensitive pattern, so its groups are not \
                       listed"
            .to_string(),
        other => format!("the report lists no groups ({other})"),
    }
}

/// Why the baseline has no group to compare with, `None` when it lists them.
fn baseline_gap(baseline: &ReportSide, current: &[String]) -> Option<String> {
    let Some(groups) = baseline.groups() else {
        return Some("the baseline was not profiled with group_by".to_string());
    };
    if !same_grouping(groups.columns(), current) {
        return Some("the baseline is grouped by another column".to_string());
    }
    match groups.state() {
        "complete" => None,
        "exceeded" => Some(
            "the baseline holds more groups than its group_limit, so it lists none. Profile the \
             baseline again with a higher group_limit."
                .to_string(),
        ),
        _ => Some(
            "the baseline's grouping column matched a sensitive pattern, so its groups are not \
             listed"
                .to_string(),
        ),
    }
}

impl QualityPolicy {
    /// Apply rules to the groups of a report profiled with `group_by`
    /// (#1154).
    ///
    /// Each rule gives one check per group, which [`Check::group`] names. A
    /// group the scan or the group cap may have left out is not evidence of
    /// anything: it leaves the verdict inconclusive, and never counts as a
    /// group with no rows.
    pub fn groups(mut self, groups: GroupPolicy) -> Self {
        self.groups = Some(Box::new(groups));
        self
    }

    pub(super) fn group_checks(
        &self,
        report: &ProfileReport,
        baseline: GroupBaseline<'_>,
    ) -> Vec<Check> {
        let Some(policy) = self.groups.as_deref().filter(|groups| !groups.is_empty()) else {
            return Vec::new();
        };
        let scan = scan_evidence(&report.execution);
        let (items, order, columns) = match &report.groups {
            Some(ProfileGroups::Complete {
                items,
                slash_date_order,
                columns,
                ..
            }) => (items.as_slice(), *slash_date_order, columns.as_slice()),
            unlisted => {
                return self.unlisted_group_checks(
                    policy,
                    scan,
                    unlisted
                        .as_ref()
                        .map_or("not_requested", |groups| ProfileGroups::state_name(groups)),
                    baseline,
                );
            }
        };

        let mut checks = Vec::new();
        if !policy.rules.is_empty() {
            let mut check = self.group_check(CheckCode::GroupsListed, None, scan);
            check.expected = Expectation::Analyzed;
            check.observed = Some(MetricValue::Count(items.len()));
            check.message = "the rules were applied to every group of the source".to_string();
            if let Some(gap) = self.full_source_gap(scan) {
                check.status = CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                check.message = "the rules were applied to every group read, and the rows that \
                                 were not read may hold another group"
                    .to_string();
            }
            checks.push(check);
        }

        let decimal = columns.first().is_some_and(|name| {
            report
                .column_profiles
                .iter()
                .find(|profile| &profile.name == name)
                .and_then(|profile| profile.native_type.as_ref())
                .is_some_and(NativeType::declares_decimal)
        });
        let null_group = items.iter().any(|item| item.key.first() == Some(&None));
        for RequiredKey { key, written } in &policy.require {
            let found = items.iter().find(|item| match (key, item.key.first()) {
                (Some(key), Some(Some(value))) => key.contains(value, order, decimal),
                (None, Some(None)) => true,
                _ => false,
            });
            let wanted = required_key(key.as_ref(), order, decimal);
            let mut check = self.require_group_check(wanted, found.is_some(), order, scan);
            if check.status == CheckStatus::Failed
                && null_group
                && reads_as_null(report, columns, written)
            {
                check.message = NULL_KEY.to_string();
            }
            checks.push(check);
        }

        let side = match baseline {
            GroupBaseline::Side(side) if policy.has_change_rules() => Some(side),
            _ => None,
        };
        let baseline_unlisted = side.and_then(|side| baseline_gap(side, columns));
        let current = side.map(|_| ReportSide::from_report(report));
        if policy.forbid_removed {
            match (side, &current, &baseline_unlisted) {
                (Some(side), Some(_), Some(message)) => {
                    checks.push(self.baseline_unlisted_check(
                        CheckCode::ForbidRemovedGroup,
                        Expectation::Present,
                        scan,
                        side,
                        message,
                    ));
                }
                (Some(side), Some(current), None) => {
                    checks.extend(self.removed_group_checks(side, current, scan));
                }
                _ => checks.push(self.no_baseline_check(scan)),
            }
        }
        if policy.rules.is_empty() {
            return checks;
        }

        let rules = QualityPolicy {
            scope: self.scope,
            timeliness_clock: self.timeliness_clock,
            ..policy.rules.clone()
        };
        let change_rules = rules.has_change_rules();
        if change_rules && let (Some(side), Some(message)) = (side, &baseline_unlisted) {
            // Said once: every group is in the same position.
            checks.push(self.baseline_unlisted_check(
                CheckCode::GroupsListed,
                Expectation::Analyzed,
                scan,
                side,
                message,
            ));
        }
        // One report, whose columns and row count become each group's in turn.
        let mut view = ProfileReport {
            column_profiles: Vec::new(),
            groups: None,
            row_fingerprint: None,
            date_lag_days: None,
            ..report.clone()
        };
        // The recorded limits are the table's. A group may have a smaller one,
        // so no message may name them as its own.
        if let Some(settings) = &mut view.analysis_settings {
            settings.unique_count_exact_limits.clear();
        }
        for item in items {
            view.column_profiles = item.column_profiles.clone();
            view.execution.rows_processed = item.rows;
            let mut of_group = rules.absolute_checks(&view);
            if let Some(gap) = self.full_source_gap(scan)
                && !date_order_settled(order)
                && is_date_key(&item.key)
            {
                // Another row can move this group's rows to other keys, so no
                // count or bound read here holds for the group it names.
                for check in &mut of_group {
                    if !matches!(check.status, CheckStatus::NotEvaluated(_)) {
                        check.status =
                            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                        check.message = UNSETTLED_KEY.to_string();
                        check.unexpected_values = None;
                        check.violation_count = None;
                    }
                }
            }
            if change_rules {
                match (baseline, side, &current) {
                    (GroupBaseline::Missing, _, _) => rules.record_undecided_changes(
                        &mut of_group,
                        scan,
                        &CheckStatus::NotApplicable,
                        NO_BASELINE,
                    ),
                    (_, Some(side), Some(current)) if baseline_unlisted.is_none() => {
                        self.group_change_checks(
                            &rules,
                            &view,
                            &item.key,
                            (side, current),
                            scan,
                            &mut of_group,
                        );
                    }
                    _ => {}
                }
            }
            checks.extend(of_group.into_iter().map(|check| Check {
                group: Some(item.key.clone()),
                ..check
            }));
        }
        checks
    }

    /// The rules about change for one group, against the baseline's group with
    /// the same key.
    fn group_change_checks(
        &self,
        rules: &QualityPolicy,
        view: &ProfileReport,
        key: &GroupKey,
        (baseline, current): (&ReportSide, &ReportSide),
        scan: Evidence,
        checks: &mut Vec<Check>,
    ) {
        let undecided = if let Some((reason, message)) = self.unmatched_key(key, baseline, current)
        {
            (CheckStatus::NotEvaluated(reason), message)
        } else if let (Some(before), Some(now)) = (baseline.group(key), current.group(key)) {
            let (before, now) = (baseline.group_view(before), current.group_view(now));
            let delta = ReportDelta::between_sides(&before, &now);
            checks.extend(rules.change_checks(view, &before, &now, &delta));
            return;
        } else if let Some(gap) = self.full_source_gap(baseline.scan_evidence()) {
            (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                "the baseline did not read its full source, and the rows it did not read may \
                 hold this group",
            )
        } else {
            (
                CheckStatus::NotApplicable,
                "this group is new since the baseline",
            )
        };
        rules.record_undecided_changes(checks, scan, &undecided.0, undecided.1);
    }

    fn removed_group_checks(
        &self,
        baseline: &ReportSide,
        current: &ReportSide,
        scan: Evidence,
    ) -> Vec<Check> {
        let listed = baseline.groups().map_or(&[][..], |groups| groups.items());
        if listed.is_empty() {
            let mut check = self.group_check(CheckCode::ForbidRemovedGroup, None, scan);
            check.baseline = Some(baseline_evidence(baseline));
            check.message = "the baseline has no groups, so none was removed".to_string();
            return vec![check];
        }
        listed
            .iter()
            .map(|group| {
                let mut check =
                    self.group_check(CheckCode::ForbidRemovedGroup, Some(group.key.clone()), scan);
                check.baseline = Some(baseline_evidence(baseline));
                (check.status, check.message) = if let Some((reason, message)) =
                    self.unmatched_key(&group.key, baseline, current)
                {
                    (CheckStatus::NotEvaluated(reason), message.to_string())
                } else if current.group(&group.key).is_some() {
                    (
                        CheckStatus::Passed,
                        "the group the baseline lists is still in the source".to_string(),
                    )
                } else if let Some(gap) = self.full_source_gap(scan) {
                    (
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                        "a group the baseline lists is not in the rows read, and the rows \
                             that were not read may hold it"
                            .to_string(),
                    )
                } else {
                    (
                        CheckStatus::Failed,
                        "a group the baseline lists has no rows in the source".to_string(),
                    )
                };
                check
            })
            .collect()
    }

    fn require_group_check(
        &self,
        key: GroupKey,
        found: bool,
        order: Option<SlashDateOrder>,
        scan: Evidence,
    ) -> Check {
        let is_date = is_date_key(&key);
        let mut check = self.group_check(CheckCode::RequireGroup, Some(key), scan);
        (check.status, check.message) = match self.full_source_gap(scan) {
            Some(gap) if is_date && !date_order_settled(order) => (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                UNSETTLED_KEY.to_string(),
            ),
            _ if found => (
                CheckStatus::Passed,
                "the required group is in the source".to_string(),
            ),
            Some(gap) => (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                "the required group is not in the rows read, and the rows that were not read may \
                 hold it"
                    .to_string(),
            ),
            None => (
                CheckStatus::Failed,
                "the required group has no rows in the source".to_string(),
            ),
        };
        check
    }

    /// Every rule about groups on a report that lists none.
    fn unlisted_group_checks(
        &self,
        policy: &GroupPolicy,
        scan: Evidence,
        state: &str,
        baseline: GroupBaseline<'_>,
    ) -> Vec<Check> {
        let undecided = |code, key, expected| {
            let mut check = self.group_check(code, key, scan);
            check.expected = expected;
            check.status = CheckStatus::NotEvaluated(NotEvaluated::GroupsUnavailable {
                state: state.to_string(),
            });
            check.message = groups_unavailable_message(state);
            check
        };
        let mut checks = Vec::new();
        if !policy.rules.is_empty() {
            checks.push(undecided(
                CheckCode::GroupsListed,
                None,
                Expectation::Analyzed,
            ));
        }
        checks.extend(policy.require.iter().map(|key| {
            undecided(
                CheckCode::RequireGroup,
                Some(required_key(key.key.as_ref(), None, false)),
                Expectation::Present,
            )
        }));
        if policy.forbid_removed {
            checks.push(match baseline {
                GroupBaseline::Side(side) => {
                    let mut check =
                        undecided(CheckCode::ForbidRemovedGroup, None, Expectation::Present);
                    check.baseline = Some(baseline_evidence(side));
                    check
                }
                _ => self.no_baseline_check(scan),
            });
        }
        checks
    }

    fn no_baseline_check(&self, scan: Evidence) -> Check {
        let mut check = self.group_check(CheckCode::ForbidRemovedGroup, None, scan);
        check.status = CheckStatus::NotApplicable;
        check.message = NO_BASELINE.to_string();
        check
    }

    fn baseline_unlisted_check(
        &self,
        code: CheckCode,
        expected: Expectation,
        scan: Evidence,
        baseline: &ReportSide,
        message: &str,
    ) -> Check {
        let mut check = self.group_check(code, None, scan);
        check.expected = expected;
        check.baseline = Some(baseline_evidence(baseline));
        check.status = CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline);
        check.message = message.to_string();
        check
    }

    /// A passed check about the list of groups, for the caller to decide.
    fn group_check(&self, code: CheckCode, group: Option<GroupKey>, scan: Evidence) -> Check {
        Check {
            code,
            column: None,
            baseline_column: None,
            group,
            dimension: None,
            finding: None,
            findings: Vec::new(),
            key: None,
            unexpected_values: None,
            violation_count: None,
            expected: Expectation::Present,
            observed: None,
            scope: self.scope,
            evidence: scan,
            bounds: None,
            baseline: None,
            status: CheckStatus::Passed,
            message: String::new(),
        }
    }

    /// The part of the source a full-source rule cannot speak for.
    fn full_source_gap(&self, evidence: Evidence) -> Option<super::EvidenceGap> {
        (self.scope == PolicyScope::FullSource)
            .then(|| evidence.gap())
            .flatten()
    }

    /// Why a key cannot be looked up in the other report.
    fn unmatched_key(
        &self,
        key: &GroupKey,
        baseline: &ReportSide,
        current: &ReportSide,
    ) -> Option<(NotEvaluated, &'static str)> {
        match key_gap(key, baseline, current)? {
            KeyGap::SlashOrders => Some((
                NotEvaluated::SlashOrderConflict,
                "the two reports read the grouping column's ambiguous slash dates in opposite \
                 orders, so this date cannot be matched",
            )),
            KeyGap::NullRules => Some((
                null_tokens_gap(),
                "the two reports read different values of the grouping column as null, so their \
                 groups cannot be matched",
            )),
            KeyGap::Unsettled(gap) if self.scope == PolicyScope::FullSource => {
                Some((NotEvaluated::EvidenceIncomplete { gap }, UNSETTLED_KEY))
            }
            KeyGap::Unsettled(_) => None,
        }
    }
}

const UNSETTLED_KEY: &str = "the values that were not read may change the day and month order the \
                             grouping column's slash dates are read in";

const NULL_KEY: &str = "the report reads this key as null, so any rows that hold it are in the \
                        group with the null key. To make it a group of its own, profile with \
                        null_values that leave it out for the grouping column";

/// Whether the null vocabulary the report records turns this key into a null
/// (`NA`, unless `null_values` says otherwise), so no group can carry it.
fn reads_as_null(report: &ProfileReport, columns: &[String], written: &[String]) -> bool {
    let Some(column) = columns.first() else {
        return false;
    };
    report
        .metric_semantics
        .as_ref()
        .and_then(|semantics| semantics.null_tokens.as_ref())
        .map(|tokens| tokens.rule_for_column(column))
        .is_some_and(|rule| written.iter().any(|text| rule.is_text_null(text)))
}

/// The key a required group has in this report.
fn required_key(
    key: Option<&AllowedValues>,
    order: Option<SlashDateOrder>,
    decimal: bool,
) -> GroupKey {
    vec![key.and_then(|key| key.read_in(order, decimal).first().cloned())]
}

fn baseline_evidence(baseline: &ReportSide) -> BaselineReading {
    BaselineReading {
        observed: None,
        evidence: baseline.scan_evidence(),
        change: None,
        bounds: None,
    }
}
