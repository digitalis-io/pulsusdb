//! Small tables whose every row is written once under a key and stands for
//! good (issue #1043). It knows no query language and no kind of data.
//!
//! | module | its one decision |
//! |---|---|
//! | [`claim`] | which of several writers of one key wins, and when its row may be read |
//! | [`canonical`] | when two bodies have the same content |

pub mod canonical;
pub mod claim;
