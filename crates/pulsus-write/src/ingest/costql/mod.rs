//! A part of a bill on its way from the request to ClickHouse, and the check
//! of the whole bill once it is committed (docs/architecture.md §3.7).
//!
//! | module | its one decision |
//! |---|---|
//! | [`places`] | whose parts may be under way |
//! | `spool` | how a body becomes a file |
//! | [`receive`] | the way of one part, from its first byte to its row |
//! | `store` | the inserts of its lines, beside the thread that reads them |
//! | [`checking`] | when a committed bill is checked, and how many at a time |

pub mod checking;
pub mod places;
pub mod receive;
mod spool;
mod store;

pub use checking::{Checks, Committed};
pub use receive::{ArrivingPart, Destination, Intake, Limits};
