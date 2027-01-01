//! Rules about the groups of a grouped profile (#1154).
//!
//! A rule inside [`GroupPolicy`] is a rule of [`QualityPolicy`] applied to each
//! group in turn: the group becomes a report of its own rows, and the same
//! check decides it. Only what is about the list of groups itself lives here.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    AllowedValues, BaselineReading, Check, CheckCode, CheckStatus, Evidence, Expectation,
    MetricValue, NO_BASELINE, NotEvaluated, PolicyError, PolicyScope, QualityPolicy,
    date_order_settled, null_tokens_gap, scan_evidence,
};
use crate::profile_report::ProfileReport;
use crate::report_delta::{
    GroupKey, GroupsSide, KeyGap, ReportDelta, ReportSide, is_date_key, keeps_every_digit, key_gap,
    same_grouping,
};
use dataprof_core::{NativeType, ProfileGroups, SlashDateOrder};

/// Rules for the groups of a report profiled with `group_by`, set with
/// [`QualityPolicy::groups`] (#1154, #1698).
///
/// ```
/// use dataprof_runtime::{GroupPolicy, QualityPolicy};
///
/// let policy = QualityPolicy::new().groups(
///     GroupPolicy::new(QualityPolicy::new().min_rows(100).max_date_age("date", 3))
///         .require(["EMEA", "APAC"])
///         .exclude(["2019"])
///         .override_group("west", QualityPolicy::new().max_date_age("date", 21))
///         .forbid_removed(),
/// );
/// assert!(policy.validate().is_ok());
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct GroupPolicy {
    pub(super) rules: QualityPolicy,
    require: Vec<NamedKey>,
    exclude: Vec<NamedKey>,
    overrides: Vec<GroupOverride>,
    forbid_removed: bool,
}

/// A group the policy names.
#[derive(Debug, Clone)]
struct NamedKey {
    /// `None` is the group of rows with a null key.
    key: Option<AllowedValues>,
    /// The key as the policy writes it, once per spelling. A null token matches
    /// a cell as written, and `key` holds canonical values (`TRUE` is `true`).
    /// A boolean has none, because text tokens never match one.
    written: Vec<String>,
}

impl NamedKey {
    fn display_key(&self) -> String {
        if let Some(first) = self.written.first() {
            format!("`{first}`")
        } else if let Some(allowed) = &self.key {
            allowed
                .read_in(None, false)
                .first()
                .map_or_else(|| "null".to_string(), |value| format!("`{value}`"))
        } else {
            "null".to_string()
        }
    }

    fn matches(
        &self,
        group: &[Option<String>],
        order: Option<SlashDateOrder>,
        decimal: bool,
    ) -> bool {
        match (&self.key, group.first()) {
            (Some(key), Some(Some(value))) => key.contains(value, order, decimal),
            (None, Some(None)) => true,
            _ => false,
        }
    }

    fn resolved_key(&self, order: Option<SlashDateOrder>, decimal: bool) -> GroupKey {
        required_key(self.key.as_ref(), order, decimal)
    }
}

/// Separate or additional rules for one named group (#1698).
#[derive(Debug, Clone)]
struct GroupOverride {
    target: NamedKey,
    rules: QualityPolicy,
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
            None => self.require.push(NamedKey {
                key,
                written: written.into_iter().collect(),
            }),
        }
        self
    }

    /// Leave named groups out of the per-group rules and `forbid_removed`
    /// (#1698). A key is read as the grouping column's cells are: `"1.0"` names
    /// the group `1`. Each excluded group stays visible in the result as
    /// [`CheckStatus::NotApplicable`]. [`require`](Self::require) still holds
    /// for an excluded group.
    pub fn exclude<I, S>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for key in keys {
            let mut value = AllowedValues::default();
            value.insert_text(key.as_ref());
            self = self.exclude_key(Some(value), Some(key.as_ref().to_string()));
        }
        self
    }

    /// [`exclude`](Self::exclude) the group of rows with a null key (#1698).
    pub fn exclude_null(self) -> Self {
        self.exclude_key(None, None)
    }

    pub(crate) fn exclude_key(
        mut self,
        key: Option<AllowedValues>,
        written: Option<String>,
    ) -> Self {
        match self.exclude.iter_mut().find(|named| named.key == key) {
            Some(named) => named.written.extend(written),
            None => self.exclude.push(NamedKey {
                key,
                written: written.into_iter().collect(),
            }),
        }
        self
    }

    /// Apply different or additional rules to one named group (#1698), merged
    /// per rule and per column on top of the shared rules. A key is read as the
    /// grouping column's cells are: `"1.0"` names the group `1`.
    pub fn override_group(self, key: impl AsRef<str>, rules: QualityPolicy) -> Self {
        let mut value = AllowedValues::default();
        value.insert_text(key.as_ref());
        self.override_key(Some(value), Some(key.as_ref().to_string()), rules)
    }

    /// [`override_group`](Self::override_group) for the group of rows with a
    /// null key (#1698).
    pub fn override_null(self, rules: QualityPolicy) -> Self {
        self.override_key(None, None, rules)
    }

    pub(crate) fn override_key(
        mut self,
        key: Option<AllowedValues>,
        written: Option<String>,
        rules: QualityPolicy,
    ) -> Self {
        self.overrides.push(GroupOverride {
            target: NamedKey {
                key,
                written: written.into_iter().collect(),
            },
            rules,
        });
        self
    }

    /// Fail when a group the baseline lists is no longer in the source. Needs
    /// [`QualityPolicy::evaluate_against`].
    pub fn forbid_removed(mut self) -> Self {
        self.forbid_removed = true;
        self
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rules.is_empty()
            && self.require.is_empty()
            && !self.forbid_removed
            && self.exclude.is_empty()
            && self.overrides.is_empty()
    }

    pub(super) fn has_change_rules(&self) -> bool {
        self.forbid_removed
            || self.rules.has_change_rules()
            || self
                .overrides
                .iter()
                .any(|entry| entry.rules.has_change_rules())
    }

    pub(super) fn value_counts_requirements(&self) -> BTreeMap<String, usize> {
        let mut limits = self.rules.value_counts_requirements();
        for entry in &self.overrides {
            for (column, needed) in entry.rules.value_counts_requirements() {
                let limit = limits.entry(column).or_insert(needed);
                *limit = needed.max(*limit);
            }
        }
        limits
    }

    pub(super) fn value_bounds_requirements(&self) -> BTreeMap<String, dataprof_core::ValueBounds> {
        // A profile can count one threshold per side. Keep a shared limit
        // first, then an override limit only if all overrides stating it agree.
        fn agreed<'a>(
            limits: impl Iterator<Item = &'a BTreeMap<String, f64>>,
        ) -> BTreeMap<&'a str, Option<f64>> {
            let mut values = BTreeMap::new();
            for (name, &value) in limits.flatten() {
                let prior = values.entry(name.as_str()).or_insert(Some(value));
                if *prior != Some(value) {
                    *prior = None;
                }
            }
            values
        }

        let mut bounds = self.rules.value_bounds_requirements();
        for (name, min) in agreed(self.overrides.iter().map(|entry| &entry.rules.min_value)) {
            if let Some(min) = min {
                bounds
                    .entry(name.to_owned())
                    .or_default()
                    .0
                    .get_or_insert(min);
            }
        }
        for (name, max) in agreed(self.overrides.iter().map(|entry| &entry.rules.max_value)) {
            if let Some(max) = max {
                bounds
                    .entry(name.to_owned())
                    .or_default()
                    .1
                    .get_or_insert(max);
            }
        }
        // Opposite bounds from different groups can cross. Keep only the
        // shared rules for that column and let the gate use extrema elsewhere.
        bounds.retain(|name, slot| {
            if matches!(*slot, (Some(min), Some(max)) if min > max) {
                *slot = (
                    self.rules.min_value.get(name).copied(),
                    self.rules.max_value.get(name).copied(),
                );
            }
            *slot != (None, None)
        });
        bounds
    }

    // Record every match, including conflicts, so a key cannot later
    // be reported as missing.
    fn item_action(
        &self,
        key: &GroupKey,
        order: Option<SlashDateOrder>,
        decimal: bool,
        exclude_matched: &mut [bool],
        override_matched: &mut [bool],
    ) -> ItemAction {
        let mut matched_exclude = false;
        for (index, excluded) in self.exclude.iter().enumerate() {
            if excluded.matches(key, order, decimal) {
                exclude_matched[index] = true;
                matched_exclude = true;
            }
        }
        let mut first_override = None;
        let mut multiple_overrides = false;
        for (index, entry) in self.overrides.iter().enumerate() {
            if entry.target.matches(key, order, decimal) {
                override_matched[index] = true;
                if first_override.is_some() {
                    multiple_overrides = true;
                } else {
                    first_override = Some(index);
                }
            }
        }
        if multiple_overrides {
            ItemAction::Conflict(ConflictKind::MultipleOverrides)
        } else if matched_exclude && first_override.is_some() {
            ItemAction::Conflict(ConflictKind::ExcludeAndOverride)
        } else if matched_exclude {
            ItemAction::Excluded
        } else if let Some(index) = first_override {
            ItemAction::Override(index)
        } else {
            ItemAction::Shared
        }
    }

    pub(crate) fn validate(&self) -> Result<(), PolicyError> {
        if let Some(rule) = self.table_rule() {
            return Err(PolicyError::NotAGroupRule { rule });
        }
        if !self.rules.is_empty() {
            self.rules.validate()?;
        }
        if !self.exclude.is_empty() && self.rules.is_empty() && !self.forbid_removed {
            return Err(PolicyError::ExcludeWithoutGroupRules);
        }
        for (index, entry) in self.overrides.iter().enumerate() {
            if let Some(rule) = Self::table_rule_of(&entry.rules) {
                return Err(PolicyError::NotAGroupRule { rule });
            }
            if entry.rules.is_empty() {
                return Err(PolicyError::EmptyGroupOverride {
                    key: entry.target.display_key(),
                });
            }
            if self.overrides[..index]
                .iter()
                .any(|previous| previous.target.key == entry.target.key)
            {
                return Err(PolicyError::DuplicateGroupOverride {
                    key: entry.target.display_key(),
                });
            }
            if self
                .exclude
                .iter()
                .any(|excluded| excluded.key == entry.target.key)
            {
                return Err(PolicyError::GroupKeyConflict {
                    key: entry.target.display_key(),
                });
            }
            entry.rules.validate()?;
            self.rules.merge_override(&entry.rules).validate()?;
        }
        Ok(())
    }

    /// The first rule that has nothing to read in a group.
    pub(crate) fn table_rule(&self) -> Option<&'static str> {
        Self::table_rule_of(&self.rules)
    }

    /// The first rule in `rules` that has nothing to read in a group.
    pub(crate) fn table_rule_of(rules: &QualityPolicy) -> Option<&'static str> {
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
            (
                !rules.forbid_date_format_changes.is_empty(),
                "forbid_date_format_changes",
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConflictKind {
    MultipleOverrides,
    ExcludeAndOverride,
}

impl ConflictKind {
    fn message(self) -> &'static str {
        match self {
            Self::MultipleOverrides => {
                "more than one entry in overrides names this group under this report's key \
                 reading, so none was applied"
            }
            Self::ExcludeAndOverride => {
                "this group matches both exclude and overrides under this report's key reading, \
                 so neither was applied"
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ItemAction {
    Shared,
    Excluded,
    Override(usize),
    Conflict(ConflictKind),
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

        let decimal = columns.first().is_some_and(|name| {
            report
                .column_profiles
                .iter()
                .find(|profile| &profile.name == name)
                .and_then(|profile| profile.native_type.as_ref())
                .is_some_and(NativeType::declares_decimal)
        }) || items.iter().any(|item| keeps_every_digit(&item.key));
        let side = match baseline {
            GroupBaseline::Side(side) if policy.has_change_rules() => Some(side),
            _ => None,
        };
        let baseline_unlisted = side.and_then(|side| baseline_gap(side, columns));
        // A report without slash dates gives no order to read a name in. The
        // other report's order then keeps a name on one group in both.
        let baseline_order = side
            .filter(|_| baseline_unlisted.is_none())
            .and_then(|side| side.groups())
            .and_then(GroupsSide::slash_date_order);
        let name_order = order.or(baseline_order);
        let mut exclude_matched = vec![false; policy.exclude.len()];
        let mut override_matched = vec![false; policy.overrides.len()];
        let item_actions: Vec<_> = items
            .iter()
            .map(|item| {
                policy.item_action(
                    &item.key,
                    name_order,
                    decimal,
                    &mut exclude_matched,
                    &mut override_matched,
                )
            })
            .collect();

        let mut checks = Vec::new();
        if !policy.rules.is_empty() {
            let mut check = self.group_check(CheckCode::GroupsListed, None, scan);
            check.expected = Expectation::Analyzed;
            check.observed = Some(MetricValue::Count(items.len()));
            let skipped = item_actions
                .iter()
                .any(|action| matches!(action, ItemAction::Excluded | ItemAction::Conflict(_)));
            check.message = match (self.full_source_gap(scan), skipped) {
                (Some(gap), _) => {
                    check.status =
                        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                    if skipped {
                        "the rows that were not read may hold another group"
                    } else {
                        "the rules were applied to every group read, and the rows that \
                         were not read may hold another group"
                    }
                }
                (None, false) if scan.gap().is_none() => {
                    "the rules were applied to every group of the source"
                }
                (None, _) => "the report lists every group in the rows read",
            }
            .to_string();
            checks.push(check);
        }

        let null_group = items.iter().any(|item| item.key.first() == Some(&None));
        // Two spellings can name one group under this report's date order.
        let mut required: Vec<(GroupKey, bool, bool)> = Vec::new();
        for named in &policy.require {
            // A long number can match a group by its exact digits, which the
            // resolved key rounds: name the group it matched.
            let listed = items
                .iter()
                .find(|item| named.matches(&item.key, name_order, decimal));
            let found = listed.is_some();
            let wanted = listed.map_or_else(
                || named.resolved_key(name_order, decimal),
                |item| item.key.clone(),
            );
            let as_null = null_group && reads_as_null(report, columns, &named.written);
            match required.iter_mut().find(|(key, _, _)| *key == wanted) {
                Some((_, _, any_null)) => *any_null |= as_null,
                None => required.push((wanted, found, as_null)),
            }
        }
        for (wanted, found, as_null) in required {
            let mut check = self.require_group_check(wanted, found, order, scan);
            if check.status == CheckStatus::Failed && as_null {
                check.message = NULL_KEY.to_string();
            }
            checks.push(check);
        }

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
                    checks.extend(self.removed_group_checks(
                        side,
                        current,
                        scan,
                        policy,
                        baseline_order.or(order),
                    ));
                }
                _ => checks.push(self.no_baseline_check(scan)),
            }
        }
        if policy.rules.is_empty() && policy.exclude.is_empty() && policy.overrides.is_empty() {
            return checks;
        }

        let shared_rules = QualityPolicy {
            scope: self.scope,
            timeliness_clock: self.timeliness_clock,
            ..policy.rules.clone()
        };
        let merged_overrides: Vec<QualityPolicy> = policy
            .overrides
            .iter()
            .map(|entry| QualityPolicy {
                scope: self.scope,
                timeliness_clock: self.timeliness_clock,
                ..policy.rules.merge_override(&entry.rules)
            })
            .collect();
        let any_item_change_rules = shared_rules.has_change_rules()
            || merged_overrides.iter().any(QualityPolicy::has_change_rules);
        if any_item_change_rules && let (Some(side), Some(message)) = (side, &baseline_unlisted) {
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
        for (item, action) in items.iter().zip(item_actions) {
            match action {
                ItemAction::Excluded => {
                    let mut check =
                        self.group_check(CheckCode::ExcludeGroup, Some(item.key.clone()), scan);
                    check.expected = Expectation::Analyzed;
                    if let Some(gap) = self.full_source_gap(scan)
                        && !date_order_settled(order)
                        && is_date_key(&item.key)
                    {
                        check.status =
                            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap });
                        check.message = UNSETTLED_KEY.to_string();
                    } else {
                        check.status = CheckStatus::NotApplicable;
                        check.message = "the policy leaves this group out of its rules".to_string();
                    }
                    checks.push(check);
                }
                ItemAction::Conflict(kind) => {
                    checks.push(self.group_conflict_check(item.key.clone(), kind, scan));
                }
                ItemAction::Shared if policy.rules.is_empty() => {}
                ItemAction::Shared | ItemAction::Override(_) => {
                    let rules = match action {
                        ItemAction::Override(index) => &merged_overrides[index],
                        _ => &shared_rules,
                    };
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
                                    CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                                        gap,
                                    });
                                check.message = UNSETTLED_KEY.to_string();
                                check.unexpected_values = None;
                                check.violation_count = None;
                            }
                        }
                    }
                    if rules.has_change_rules() {
                        match (baseline, side, &current) {
                            (GroupBaseline::Missing, _, _) => rules.record_undecided_changes(
                                &mut of_group,
                                scan,
                                &CheckStatus::NotApplicable,
                                NO_BASELINE,
                            ),
                            (_, Some(side), Some(current)) if baseline_unlisted.is_none() => {
                                self.group_change_checks(
                                    rules,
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
            }
        }

        // Resolve missing names in policy order. Consuming each key once
        // coalesces spellings that agree only under this report's date order.
        let mut overrides = Vec::new();
        let mut counts = BTreeMap::<_, usize>::new();
        for (entry, matched) in policy.overrides.iter().zip(override_matched) {
            if !matched {
                let key = entry.target.resolved_key(name_order, decimal);
                *counts.entry(key.clone()).or_insert(0) += 1;
                overrides.push((&entry.target, key));
            }
        }
        let mut exclusions = BTreeSet::new();
        for (excluded, matched) in policy.exclude.iter().zip(exclude_matched) {
            if matched {
                continue;
            }
            let resolved = excluded.resolved_key(name_order, decimal);
            if !exclusions.insert(resolved.clone()) || counts.contains_key(&resolved) {
                continue;
            }
            let mut check = self.group_check(CheckCode::ExcludeGroup, Some(resolved), scan);
            check.expected = Expectation::Analyzed;
            check.status = CheckStatus::NotApplicable;
            check.message = if null_group && reads_as_null(report, columns, &excluded.written) {
                format!("no group in the rows read has this key; {NULL_KEY}")
            } else {
                // Partial scans read this too, so it does not speak for the source.
                "no group in the rows read has this key".to_string()
            };
            checks.push(check);
        }

        for (target, resolved) in overrides {
            let Some(count) = counts.remove(&resolved) else {
                continue;
            };
            let conflict = if count > 1 {
                Some(ConflictKind::MultipleOverrides)
            } else if exclusions.contains(&resolved) {
                Some(ConflictKind::ExcludeAndOverride)
            } else {
                None
            };
            if let Some(kind) = conflict {
                checks.push(self.group_conflict_check(resolved, kind, scan));
                continue;
            }
            let mut check = self.override_missing_check(resolved, order, scan);
            if check.status == CheckStatus::Failed
                && null_group
                && reads_as_null(report, columns, &target.written)
            {
                check.message = NULL_KEY.to_string();
            }
            checks.push(check);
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

    /// `order` is the one the baseline's keys were read in: the names in the
    /// policy are matched with those keys.
    fn removed_group_checks(
        &self,
        baseline: &ReportSide,
        current: &ReportSide,
        scan: Evidence,
        policy: &GroupPolicy,
        order: Option<SlashDateOrder>,
    ) -> Vec<Check> {
        let decimal = baseline.groups_by_decimal();
        let listed = baseline.groups().map_or(&[][..], |groups| groups.items());
        if listed.is_empty() {
            let mut check = self.group_check(CheckCode::ForbidRemovedGroup, None, scan);
            check.baseline = Some(baseline_evidence(baseline));
            check.message = "the baseline has no groups, so none was removed".to_string();
            return vec![check];
        }
        listed
            .iter()
            .filter_map(|group| {
                let mut check =
                    self.group_check(CheckCode::ForbidRemovedGroup, Some(group.key.clone()), scan);
                check.baseline = Some(baseline_evidence(baseline));
                let excluded = policy
                    .exclude
                    .iter()
                    .any(|entry| entry.matches(&group.key, order, decimal));
                // The baseline may have read a date key as another day than the
                // one excluded, so only the other keys are known to be excluded
                // before the two readings are compared.
                if (!excluded || is_date_key(&group.key))
                    && let Some((reason, message)) =
                        self.unmatched_key(&group.key, baseline, current)
                {
                    check.status = CheckStatus::NotEvaluated(reason);
                    check.message = message.to_string();
                    return Some(check);
                }
                if excluded {
                    let overridden = policy
                        .overrides
                        .iter()
                        .any(|entry| entry.target.matches(&group.key, order, decimal));
                    if overridden {
                        check.status = CheckStatus::NotEvaluated(NotEvaluated::GroupKeyConflict);
                        check.message = ConflictKind::ExcludeAndOverride.message().to_string();
                        return Some(check);
                    }
                    return None;
                }
                (check.status, check.message) = if current.group(&group.key).is_some() {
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
                Some(check)
            })
            .collect()
    }

    fn group_conflict_check(&self, key: GroupKey, kind: ConflictKind, scan: Evidence) -> Check {
        let mut check = self.group_check(CheckCode::OverrideGroup, Some(key), scan);
        check.status = CheckStatus::NotEvaluated(NotEvaluated::GroupKeyConflict);
        check.message = kind.message().to_string();
        check
    }

    fn override_missing_check(
        &self,
        key: GroupKey,
        order: Option<SlashDateOrder>,
        scan: Evidence,
    ) -> Check {
        let is_date = is_date_key(&key);
        let mut check = self.group_check(CheckCode::OverrideGroup, Some(key), scan);
        (check.status, check.message) = match self.full_source_gap(scan) {
            Some(gap) if is_date && !date_order_settled(order) => (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                UNSETTLED_KEY.to_string(),
            ),
            Some(gap) => (
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap }),
                "the group named in overrides is not in the rows read, and the rows that were not \
                 read may hold it"
                    .to_string(),
            ),
            None => (
                CheckStatus::Failed,
                "the group named in overrides has no rows in the source".to_string(),
            ),
        };
        check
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
        checks.extend(policy.exclude.iter().map(|key| {
            undecided(
                CheckCode::ExcludeGroup,
                Some(key.resolved_key(None, false)),
                Expectation::Analyzed,
            )
        }));
        checks.extend(policy.overrides.iter().map(|entry| {
            undecided(
                CheckCode::OverrideGroup,
                Some(entry.target.resolved_key(None, false)),
                Expectation::Present,
            )
        }));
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
