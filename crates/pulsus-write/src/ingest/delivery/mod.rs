//! A part of a bill on its way from the request to ClickHouse, and the check
//! and the publication of the whole bill once it is committed (docs/architecture.md §3.7).
//!
//! | module | its one decision |
//! |---|---|
//! | [`places`] | whose parts may be under way |
//! | `spool` | how a body becomes a file |
//! | [`receive`] | the way of one part, from its first byte to its row |
//! | `store` | the inserts of its lines, beside the thread that reads them |
//! | [`checking`] | when a committed bill is checked, and how many at a time |
//! | `publishing` | the way of a checked bill to its publication |

pub mod checking;
pub mod places;
mod publishing;
pub mod receive;
#[cfg(test)]
mod scripted;
mod spool;
mod store;

pub use checking::{Checks, Committed};
pub use receive::{ArrivingPart, Destination, Intake, Limits};
