//! Sum canonical whole rows without depending on column order or discovery
//! time. A null contributes zero, including implicit padding for late keys.
use crate::ColumnState;
use std::collections::{HashMap, HashSet};
use twox_hash::XxHash3_128;

fn hash(value: u128) -> u128 {
    XxHash3_128::oneshot(&value.to_le_bytes())
}

#[doc(hidden)]
#[derive(Debug, Clone, Default)]
pub struct RowCells {
    sum: u128,
    alternatives: Vec<(u128, u128)>,
}

impl RowCells {
    fn push(&mut self, name: u128, cell: u128, alternate: Option<u128>) {
        let keyed = hash(name.wrapping_add(cell));
        self.sum = self.sum.wrapping_add(keyed);
        if let Some(other) = alternate {
            self.alternatives
                .push((name, hash(name.wrapping_add(other)).wrapping_sub(keyed)));
        }
    }

    /// Add the cells of the same row's other columns, hashed apart.
    pub fn absorb(&mut self, other: Self) {
        self.sum = self.sum.wrapping_add(other.sum);
        self.alternatives.extend(other.alternatives);
    }

    pub fn observe(&mut self, column: &ColumnState) {
        let fp = &column.fingerprint;
        self.push(
            XxHash3_128::oneshot(column.plan.name.as_bytes()),
            fp.last_hash,
            fp.alternate,
        );
    }
}

impl ColumnState {
    /// Capture just the present cell hashes for the next Arrow array.
    #[doc(hidden)]
    pub fn begin_row_hashes(&mut self) {
        self.fingerprint.batch = Some(Vec::new());
    }

    #[cfg(feature = "arrow")]
    #[doc(hidden)]
    pub fn finish_row_hashes(&mut self, array: &dyn arrow_array::Array, rows: &mut [RowCells]) {
        let name = XxHash3_128::oneshot(self.plan.name.as_bytes());
        let mut cells = self
            .fingerprint
            .batch
            .take()
            .expect("began array")
            .into_iter();
        let nulls = array.logical_nulls();
        for (index, row) in rows.iter_mut().enumerate() {
            if nulls.as_ref().is_none_or(|mask| mask.is_valid(index)) {
                let Some((cell, alternate)) = cells.next() else {
                    self.fingerprint.withhold();
                    return;
                };
                row.push(name, cell, alternate);
            }
        }
        if cells.next().is_some() {
            self.fingerprint.withhold();
        }
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, Default)]
pub struct RowFingerprint {
    sum: u128,
    // A later row (even in a different partition) can decide slash order.
    // Group rows by the columns that need that decision, never retain rows.
    pending: HashMap<Vec<u128>, Vec<u128>>,
    unavailable: bool,
}

impl RowFingerprint {
    pub fn observe(&mut self, row: &mut RowCells) {
        if row.alternatives.is_empty() {
            self.sum = self.sum.wrapping_add(hash(row.sum));
        } else if !self.unavailable {
            row.alternatives.sort_unstable();
            // Bound the alternatives even for a very wide, sparse date table.
            if row.alternatives.len() > 8 || self.pending.len() > 256 {
                self.unavailable = true;
            } else {
                let names = row.alternatives.iter().map(|&(name, _)| name).collect();
                let sums = self
                    .pending
                    .entry(names)
                    .or_insert_with(|| vec![0; 1 << row.alternatives.len()]);
                for (mask, sum) in sums.iter_mut().enumerate() {
                    let mut value = row.sum;
                    for (bit, (_, delta)) in row.alternatives.iter().enumerate() {
                        if mask & (1 << bit) != 0 {
                            value = value.wrapping_add(*delta);
                        }
                    }
                    *sum = sum.wrapping_add(hash(value));
                }
            }
        }
        row.sum = 0;
        row.alternatives.clear();
    }

    pub fn merge(&mut self, other: Self) {
        self.sum = self.sum.wrapping_add(other.sum);
        self.unavailable |= other.unavailable;
        for (names, sums) in other.pending {
            let target = self
                .pending
                .entry(names)
                .or_insert_with(|| vec![0; sums.len()]);
            for (total, part) in target.iter_mut().zip(sums) {
                *total = total.wrapping_add(part);
            }
        }
    }

    pub fn finish<'a>(mut self, columns: impl Iterator<Item = &'a ColumnState>) -> Option<String> {
        let columns: Vec<&ColumnState> = columns.collect();
        // A row is whole only when every cell in it was hashed: a column whose
        // own fingerprint is withheld leaves the rows without its cells.
        if self.unavailable
            || self.pending.len() > 256
            || columns.iter().any(|c| c.fingerprint.is_withheld())
        {
            return None;
        }
        if !self.pending.is_empty() {
            let month_first: HashSet<_> = columns
                .iter()
                .filter(|c| c.fingerprint.month_first)
                .map(|c| XxHash3_128::oneshot(c.plan.name.as_bytes()))
                .collect();
            for (names, sums) in self.pending {
                let mask = names.iter().enumerate().fold(0, |bits, (i, name)| {
                    bits | (usize::from(month_first.contains(name)) << i)
                });
                self.sum = self.sum.wrapping_add(sums[mask]);
            }
        }
        Some(format!("{:032x}", self.sum))
    }
}
