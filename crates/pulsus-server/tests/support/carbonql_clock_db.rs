//! Issue #1147: the database of the questions whose answers depend on the
//! day, `src/prom_api/carbonql_clock_tests.rs`, which includes this file
//! through `#[path]`. Named here, in the test tree, where the database-name
//! guards read every composer call.

pub static CLOCK: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_carbonql_clock_it");
