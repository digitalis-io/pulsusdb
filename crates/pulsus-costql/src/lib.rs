//! CostQL's storage side: a bill source, its manifests, its bills, and what
//! the FOCUS specification says of their columns (issue #1043). How a bill is
//! delivered is `pulsus_delivery`'s; what differs for bills is said by
//! [`kind`].
//!
//! | module | its one decision |
//! |---|---|
//! | [`kind`] | what a bill is, as a kind of data that is delivered |
//! | [`focus`] | which columns a dataset has in a version |
//! | [`source`] | what a registration and a manifest may say |
//! | [`coverage`] | how far a source is complete, and which sources a figure can have |
//! | [`bill`] | what a create has to say for Cost and Usage, and when a whole bill is as declared |
//! | [`totals`] | how sums are added up, stored and shown |
//! | [`part`] | what a part of a bill holds, and what is wrong with it |
//! | [`publication`] | what a bill's publication holds, and which bill may follow another |
//! | [`catalogue`] | the statements over the lines, and which of them a report reads |
//! | `log` | the lines that a bill writes to the log |
//! | [`query`] | what a cost name asked through PromQL answers |
//! | [`errors`] | why a cost query is refused, and how that is answered |

pub mod bill;
pub mod catalogue;
pub mod coverage;
pub mod errors;
pub mod focus;
pub mod kind;
mod log;
pub mod part;
pub mod publication;
pub mod query;
pub mod source;
pub mod totals;

#[cfg(test)]
mod delivery_tests;

// The builder of bill lines is the live suites' too, and names this crate.
#[cfg(test)]
extern crate self as pulsus_costql;
#[cfg(test)]
#[path = "../tests/support/bill_lines.rs"]
mod bill_lines;
