//! What the languages that are asked through PromQL share (issue #1147).
//! A language gives its names and labels as rows, and no function here asks
//! which one it is.
//!
//! | module | its one decision |
//! |---|---|
//! | [`answer`] | what an answer consists of |
//! | [`error`] | the code, the status and the text of a refusal |
//! | [`form`] | which plan is a question, and what is refused |
//! | [`lists`] | what a dashboard's picker asks of a name, and for what time |
//! | [`matches`] | whether a value passes a filter |
//! | [`period`] | whether a month counts in a range of time |
//! | [`registry`] | what a name and a label is |
//! | [`statement`] | what is sent to ClickHouse: a text and its parameters |

pub mod answer;
pub mod error;
pub mod form;
pub mod lists;
pub mod matches;
pub mod period;
pub mod registry;
pub mod statement;
