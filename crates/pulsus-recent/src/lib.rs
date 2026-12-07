//! Issue #917: samples this server committed to ClickHouse in the last
//! 15 minutes, held in memory, so an instant query whose whole window lies
//! there is answered with no statement.
//!
//! [`promql`] holds the metric samples. The store holds no labels: the
//! label cache resolves a selector to series ids, and the store answers
//! the samples of those ids.

pub mod buckets;
pub mod members;
pub mod peer;
pub mod promql;
pub mod stream;
pub mod wire;
