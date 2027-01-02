//! What the languages that are asked through PromQL share (issue #1147).
//! A language gives its names and labels as rows, and no function here asks
//! which one it is.
//!
//! | module | its one decision |
//! |---|---|
//! | [`answer`] | what an answer consists of |
//! | [`error`] | the code, the status and the text of a refusal |
//! | [`form`] | which plan is a question, and what is refused |
//! | [`matches`] | whether a value passes a filter |
//! | [`period`] | whether a month counts in a range of time |
//! | [`privacy`] | what is personal in a text, and what stands in its place |
//! | [`registry`] | what a name and a label is |
//! | [`statement`] | what is sent to ClickHouse: a text and its parameters |

pub mod answer;
pub mod error;
pub mod form;
pub mod matches;
pub mod period;
pub mod privacy;
pub mod registry;
pub mod statement;
