//! CostQL's storage side: a bill source, its manifests, and what the FOCUS
//! specification says of their columns (issue #1043).
//!
//! | module | its one decision |
//! |---|---|
//! | [`focus`] | which columns a dataset has in a version |
//! | [`fields`] | how a body is held against the list of its fields |
//! | [`source`] | what a registration and a manifest may say |
//! | [`catalogue`] | the claimed rows, and the statements over them |
//! | [`answer`] | what a registration is answered |
//! | [`delivery`] | what becomes of a delivery: its create, its parts, its state |
//! | [`bill`] | what a create has to say for Cost and Usage |
//! | [`part`] | what a part of a bill holds, and what is wrong with it |
//! | [`errors`] | the code, the HTTP status and the `errorType` of a refusal |

#[path = "../../pulsus-delivery/src/register.rs"]
pub mod answer;
pub mod bill;
pub mod catalogue;
#[path = "../../pulsus-delivery/src/create.rs"]
pub mod delivery;
#[path = "../../pulsus-delivery/src/errors.rs"]
pub mod errors;
#[path = "../../pulsus-delivery/src/part.rs"]
pub mod faults_and_inserts;
#[path = "../../pulsus-delivery/src/fields.rs"]
pub mod fields;
pub mod focus;
pub mod part;
pub mod source;
#[path = "../../pulsus-delivery/src/sources.rs"]
pub mod sources;

// The builder of bill lines is the live suites' too, and names this crate.
#[cfg(test)]
extern crate self as pulsus_costql;
#[cfg(test)]
#[path = "../tests/support/bill_lines.rs"]
mod bill_lines;
