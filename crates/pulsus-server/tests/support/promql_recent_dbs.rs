//! Issue #917: the databases of the memory route's in-process suite,
//! `src/prom_api/promql_recent_tests.rs`, which includes this file through
//! `#[path]`. Composed here, in the test tree, where the database-name
//! guards read every composer call.

#![allow(dead_code)]

pub static S0A: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0a");
pub static S0B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0b");
pub static S0C: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0c");
pub static S0D: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0d");
pub static S0E: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0e");
pub static S0F: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0f");
pub static S9B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s9b");
pub static S13C: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13c");
pub static S13E: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13e");
pub static S17: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s17");
pub static S18: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s18");
pub static S19: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s19");
pub static S20: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s20");
