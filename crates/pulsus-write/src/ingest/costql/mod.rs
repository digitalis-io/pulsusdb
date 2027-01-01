//! A part of a bill on its way from the request to ClickHouse
//! (docs/architecture.md §3.7).
//!
//! | module | its one decision |
//! |---|---|
//! | [`places`] | whose parts may be under way |
//! | [`receive`] | the way of one part, from its first byte to its row |

pub mod places;
pub mod receive;

pub use receive::{ArrivingPart, Destination, Intake, Limits};
