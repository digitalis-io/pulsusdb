//! One part of a bill: from its Parquet file to the lines that are stored,
//! and everything that is wrong with it.
//!
//! | module | its one decision |
//! |---|---|
//! | [`columns`] | where a column of the file goes, and which types it may have |
//! | [`check`] | the faults a part can have, and how many are named |
//! | `cell` | the value of one cell |
//! | [`line`] | what is made from one line: its digest, its resource, the sums |
//! | [`encode`] | a line as the `INSERT` sends it |
//! | `footer` | whether a file has what its footer says it has |
//! | `lengths` | what the lengths before a page's texts come to |
//! | `pages` | how much of a file is in memory at a time |
//! | [`reader`] | the way through the file, and where one insert ends |

mod cell;
pub mod check;
pub mod columns;
pub mod encode;
mod footer;
mod lengths;
pub mod line;
mod pages;
pub mod reader;

#[cfg(test)]
mod testing;
