//! CostQL's storage side: a bill source, its manifests, and what the FOCUS
//! specification says of their columns (issue #1043).
//!
//! | module | its one decision |
//! |---|---|
//! | [`focus`] | which columns a dataset has in a version |
//! | [`source`] | what a registration and a manifest may say |
//! | [`catalogue`] | the claimed rows, and the statements over them |
//! | [`answer`] | what a registration is answered |
//! | [`errors`] | the code, the HTTP status and the `errorType` of a refusal |

pub mod answer;
pub mod catalogue;
pub mod errors;
pub mod focus;
pub mod source;
