//! Issue #989 step P8a: an aggregate's statement, written from its stages.

use super::super::grouped::{RangeAggOp, ScalarSteps};
use super::grouped::SideSql;
use super::names::TableName;

/// One aggregate over one leaf.
pub struct FoldSql<'a> {
    /// The leaf's read, its series named by `series_ids`.
    pub side: SideSql<'a>,
    /// The table sent beside the statement: the leaf's series, each with its
    /// number and group.
    pub lists: TableName,
    pub op: RangeAggOp,
    pub steps: &'a ScalarSteps,
    pub hist_samples_table: &'a str,
    /// Read at a level: the histogram counts of its scope.
    pub hist_parts: Option<&'a str>,
}

/// The statement: leaf, numbers applied to its value, fold, send.
pub fn fold_statement(_fold: &FoldSql<'_>) -> String {
    String::new()
}
