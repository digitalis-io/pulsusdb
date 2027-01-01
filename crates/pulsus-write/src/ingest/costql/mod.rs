//! A part of a bill on its way from the request to ClickHouse
//! (docs/architecture.md §3.7).
//!
//! | module | its one decision |
//! |---|---|
//! | [`places`] | whose parts may be under way |
//! | `spool` | how a body becomes a file |
//! | [`receive`] | the way of one part, from its first byte to its row |
//! | `store` | the inserts of its lines, beside the thread that reads them |

pub mod places;
pub mod receive;
mod spool;
mod store;

pub use receive::{ArrivingPart, Destination, Intake, Limits};
