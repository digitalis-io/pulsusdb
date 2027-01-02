//! A part of a delivery on its way from the request to ClickHouse, and the
//! check and the publication of the whole once it is committed
//! (docs/architecture.md §3.7). What is delivered, its kind knows alone
//! ([`pulsus_delivery::kind::DataKind`]).
//!
//! | module | its one decision |
//! |---|---|
//! | [`places`] | whose parts may be under way |
//! | `spool` | how a body becomes a file |
//! | [`receive`] | the way of one part, from its first byte to its row |
//! | `store` | the inserts of its lines, beside the thread that reads them |
//! | [`checking`] | when a committed delivery is checked, and how many at a time |
//! | `publishing` | the way of a checked delivery to its publication |
//! | [`removing`] | when old lines are removed |

pub mod checking;
pub mod places;
mod publishing;
pub mod receive;
pub mod removing;
#[cfg(test)]
mod scripted;
mod spool;
mod store;

pub use checking::{Checks, Committed};
pub use publishing::{Decision, Try};
pub use receive::{ArrivingPart, Destination, Intake, Limits};
