//! CarbonQL's storage side: a source of emissions, its manifests, its
//! deliveries of one account's month, and what a row of them may say (issue
//! #1146). How a month is delivered is `pulsus_delivery`'s; what differs for
//! emissions is said by [`kind`].
//!
//! | module | its one decision |
//! |---|---|
//! | [`kind`] | what emissions are, as a kind of data that is delivered |
//! | [`manifest`] | what a registration and a manifest may say |
//! | [`terms`] | what a create has to say, and the sequence it gets |
//! | [`version`] | how a method version is read |
//! | [`record`] | the fields of a row, their rules and their columns |
//! | [`amounts`] | kilograms, and which total an amount is part of |
//! | [`query`] | a question, its statements and its answer |
//! | [`row_key`] | the order of the rows, and a row's ID |
//! | [`reader`] | the way through a part |
//! | `encode` | a row as the insert sends it |
//! | `checks` | the names of the faults |
//! | [`outcomes`] | what can become of a read, and the order of reads |
//! | [`reading`] | what a sender says of a read that made no delivery, and whether it is stored |
//! | [`publication`] | what a month's publication holds, and which delivery may follow another |
//! | [`log`] | the lines that a delivery writes to the log |

pub mod amounts;
mod checks;
mod encode;
pub mod kind;
pub mod log;
pub mod manifest;
pub mod outcomes;
pub mod publication;
pub mod query;
pub mod reader;
pub mod reading;
pub mod record;
pub mod row_key;
pub mod terms;
pub mod version;

#[cfg(test)]
mod testing;
