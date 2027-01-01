//! Groups of a grouped profile, paired by key across two reports (#1154).

use dataprof_core::{NativeType, ProfileGroups, SlashDateOrder};

use super::{ColumnChange, ColumnSide, ReportDelta, ReportSide, Sides};
use crate::flat_summary::FlatGroups;
use crate::quality_gate::{
    Evidence, EvidenceGap, date_order_settled, reads_as_date, slash_readings_conflict,
};

/// The key of one group: one value per grouping column, `None` for the rows
/// with a null in it.
pub(crate) type GroupKey = Vec<Option<String>>;

/// What a side recorded about its groups.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum GroupsSide {
    Listed {
        columns: Vec<String>,
        slash_date_order: Option<SlashDateOrder>,
        items: Vec<GroupSide>,
    },
    /// The groups were asked for and none is listed, for this recorded state.
    Unlisted { columns: Vec<String>, state: String },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GroupSide {
    pub(crate) key: GroupKey,
    pub(crate) rows: usize,
    columns: Vec<ColumnSide>,
}

impl GroupsSide {
    pub(super) fn from_report(
        groups: &ProfileGroups,
        side: impl Fn(&[dataprof_core::ColumnProfile]) -> Vec<ColumnSide>,
    ) -> Self {
        match groups {
            ProfileGroups::Complete {
                columns,
                items,
                slash_date_order,
                ..
            } => Self::Listed {
                columns: columns.clone(),
                slash_date_order: *slash_date_order,
                items: items
                    .iter()
                    .map(|item| GroupSide {
                        key: item.key.clone(),
                        rows: item.rows,
                        columns: side(&item.column_profiles),
                    })
                    .collect(),
            },
            other => Self::Unlisted {
                columns: other.columns().to_vec(),
                state: other.state_name().to_string(),
            },
        }
    }

    pub(super) fn from_flat(
        groups: &FlatGroups,
        side: impl Fn(&[crate::flat_summary::FlatColumn]) -> Vec<ColumnSide>,
    ) -> Self {
        match groups {
            FlatGroups::Complete {
                columns,
                items,
                slash_date_order,
                ..
            } => Self::Listed {
                columns: columns.clone(),
                slash_date_order: *slash_date_order,
                items: items
                    .iter()
                    .map(|item| GroupSide {
                        key: item.key.clone(),
                        rows: item.rows,
                        columns: side(&item.column_profiles),
                    })
                    .collect(),
            },
            FlatGroups::Exceeded { columns, .. } => Self::Unlisted {
                columns: columns.clone(),
                state: "exceeded".to_string(),
            },
            FlatGroups::Withheld { columns, .. } => Self::Unlisted {
                columns: columns.clone(),
                state: "withheld".to_string(),
            },
        }
    }

    pub(crate) fn columns(&self) -> &[String] {
        match self {
            Self::Listed { columns, .. } | Self::Unlisted { columns, .. } => columns,
        }
    }

    pub(crate) fn state(&self) -> &str {
        match self {
            Self::Listed { .. } => "complete",
            Self::Unlisted { state, .. } => state,
        }
    }

    pub(crate) fn items(&self) -> &[GroupSide] {
        match self {
            Self::Listed { items, .. } => items,
            Self::Unlisted { .. } => &[],
        }
    }

    pub(crate) fn slash_date_order(&self) -> Option<SlashDateOrder> {
        match self {
            Self::Listed {
                slash_date_order, ..
            } => *slash_date_order,
            Self::Unlisted { .. } => None,
        }
    }
}

/// Whether two grouping columns are the same one. A header can gain or lose
/// surrounding whitespace, as in the column pairing of the gate.
pub(crate) fn same_grouping(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.trim() == b.trim())
}

/// Why a group's key cannot be looked up in the other report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyGap {
    /// The two reports read ambiguous slash dates in opposite orders.
    SlashOrders,
    /// The two reports read different spellings of the grouping column as
    /// null, so one row can carry a null key in one and a value in the other.
    NullRules,
    /// Rows a side did not read may change the order its dates are read in.
    Unsettled(EvidenceGap),
}

/// Whether a key holds more digits than a float keeps. A pandas `object` column
/// of decimals lists such keys without declaring a decimal type.
pub(crate) fn keeps_every_digit(key: &GroupKey) -> bool {
    use dataprof_metrics::stats::canonical_value;
    key.iter().flatten().any(|value| {
        canonical_value::canonicalize_present_text(value)
            != canonical_value::canonicalize_exact_text(value)
    })
}

/// Whether a key is a date or timestamp as a whole: `2026-01-01 copy` is text,
/// which no day and month order changes.
pub(crate) fn is_date_key(key: &GroupKey) -> bool {
    key.iter().flatten().any(|value| {
        reads_as_date(value)
            && match value.as_bytes()[10..] {
                [] => true,
                [b'T' | b' ', hour, ..] => hour.is_ascii_digit(),
                _ => false,
            }
    })
}

/// Why `key` cannot be paired between the two sides, `None` when it can. Apart
/// from the null rules, only a date key has a reading that depends on the rest
/// of its column.
pub(crate) fn key_gap(key: &GroupKey, a: &ReportSide, b: &ReportSide) -> Option<KeyGap> {
    // Unrecorded rules are not known to be the same, as for a column's rules.
    let null_rule = |side: &ReportSide| {
        let columns = side.groups()?.columns();
        let tokens = side.null_tokens()?;
        Some(
            columns
                .iter()
                .map(|name| tokens.rule_for_column(name).clone())
                .collect::<Vec<_>>(),
        )
    };
    let same_nulls = null_rule(a).is_some_and(|rules| null_rule(b) == Some(rules));
    if !same_nulls {
        return Some(KeyGap::NullRules);
    }
    if !is_date_key(key) {
        return None;
    }
    let order = |side: &ReportSide| side.groups().and_then(GroupsSide::slash_date_order);
    if slash_readings_conflict(order(a), order(b)) {
        return Some(KeyGap::SlashOrders);
    }
    [a, b].into_iter().find_map(|side| {
        let gap = side.reference.evidence.gap()?;
        (!date_order_settled(order(side))).then_some(KeyGap::Unsettled(gap))
    })
}

/// One group both reports list.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct GroupChange {
    /// The group's key: one value per grouping column, `None` for a null.
    pub key: Vec<Option<String>>,
    /// The rows of the group on each side.
    pub rows: Sides<usize>,
    /// The group's columns, as [`ReportDelta::columns`] lists the table's.
    #[serde(serialize_with = "super::serialize_columns")]
    pub columns: Vec<ColumnChange>,
}

/// How the groups of two grouped profiles differ (#1154).
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct GroupsDelta {
    /// The grouping columns of each side, `None` on a side profiled without
    /// `group_by`.
    pub columns: Sides<Option<Vec<String>>>,
    /// `groups.state` of each side, `None` on a side profiled without
    /// `group_by`.
    pub state: Sides<Option<String>>,
    /// Groups of `b` that `a`'s source does not hold.
    pub added: Vec<Vec<Option<String>>>,
    /// Groups of `a` that `b`'s source does not hold.
    pub removed: Vec<Vec<Option<String>>>,
    /// Groups the side did not observe and the other side lists: the side read
    /// part of its source, lists no groups, or its keys cannot be matched, as
    /// under other null rules or another day and month order.
    /// They are neither added nor removed.
    pub not_observed: Sides<Vec<Vec<Option<String>>>>,
    /// Groups on both sides, in key order.
    pub common: Vec<GroupChange>,
}

impl GroupsDelta {
    /// `None` when neither side was profiled with `group_by`.
    pub(super) fn between(a: &ReportSide, b: &ReportSide) -> Option<Self> {
        let (left, right) = (a.groups(), b.groups());
        if left.is_none() && right.is_none() {
            return None;
        }
        let mut delta = Self {
            columns: Sides {
                a: left.map(|groups| groups.columns().to_vec()),
                b: right.map(|groups| groups.columns().to_vec()),
            },
            state: Sides {
                a: left.map(|groups| groups.state().to_string()),
                b: right.map(|groups| groups.state().to_string()),
            },
            added: Vec::new(),
            removed: Vec::new(),
            not_observed: Sides {
                a: Vec::new(),
                b: Vec::new(),
            },
            common: Vec::new(),
        };
        let (Some(left), Some(right)) = (left, right) else {
            return Some(delta);
        };
        if !same_grouping(left.columns(), right.columns()) {
            return Some(delta);
        }
        let listed = |groups: &GroupsSide| matches!(groups, GroupsSide::Listed { .. });
        let whole = |side: &ReportSide, groups: &GroupsSide| {
            listed(groups) && side.reference.evidence.is_complete()
        };
        for group in left.items() {
            if key_gap(&group.key, a, b).is_some() {
                delta.not_observed.b.push(group.key.clone());
            } else if let Some(other) = b.group(&group.key) {
                let columns =
                    ReportDelta::between_sides(&a.group_view(group), &b.group_view(other)).columns;
                delta.common.push(GroupChange {
                    key: group.key.clone(),
                    rows: Sides {
                        a: group.rows,
                        b: other.rows,
                    },
                    columns,
                });
            } else if whole(b, right) {
                delta.removed.push(group.key.clone());
            } else {
                delta.not_observed.b.push(group.key.clone());
            }
        }
        for group in right.items() {
            if key_gap(&group.key, a, b).is_some() {
                delta.not_observed.a.push(group.key.clone());
            } else if a.group(&group.key).is_none() {
                if whole(a, left) {
                    delta.added.push(group.key.clone());
                } else {
                    delta.not_observed.a.push(group.key.clone());
                }
            }
        }
        Some(delta)
    }
}

impl ReportSide {
    pub(crate) fn groups(&self) -> Option<&GroupsSide> {
        self.groups.as_deref()
    }

    /// Whether the keys keep every digit: the grouping column declares a
    /// decimal, or a key shows it.
    pub(crate) fn groups_by_decimal(&self) -> bool {
        let Some(name) = self.groups().and_then(|groups| groups.columns().first()) else {
            return false;
        };
        self.columns
            .iter()
            .find(|column| &column.name == name)
            .and_then(|column| column.native_type.as_ref())
            .is_some_and(NativeType::declares_decimal)
            || self.groups().is_some_and(|groups| {
                groups
                    .items()
                    .iter()
                    .any(|item| keeps_every_digit(&item.key))
            })
    }

    /// Whether the scan covered the whole source.
    pub(crate) fn scan_evidence(&self) -> Evidence {
        self.reference.evidence
    }

    /// The group with this key, when the side lists it.
    pub(crate) fn group(&self, key: &GroupKey) -> Option<&GroupSide> {
        self.groups()?.items().iter().find(|item| &item.key == key)
    }

    /// The side as a report of one group's rows alone, for the comparisons
    /// that read columns and the row count.
    pub(crate) fn group_view(&self, group: &GroupSide) -> Self {
        let mut view = self.clone();
        view.groups = None;
        view.columns = group.columns.clone();
        view.reference.rows_processed = Some(group.rows);
        view
    }
}
