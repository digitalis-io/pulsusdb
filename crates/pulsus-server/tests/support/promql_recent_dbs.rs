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
pub static S0PA: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0pa");
pub static S0PB: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0pb");
pub static S0PD: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0pd");
pub static S0PE: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0pe");
pub static S0PF: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0pf");
pub static S7B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s7b");
pub static S13B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13b");
pub static S13D: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13d");
pub static S13F: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13f");
pub static S21: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s21");
pub static S22: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s22");
pub static S23: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s23");
pub static S25B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s25b");
pub static S26: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s26");
pub static S27: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s27");
pub static S13G: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13g");
pub static STMT: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_stmt");
pub static S28: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s28");
pub static S28B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s28b");
pub static S29: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s29");
pub static S30: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s30");
pub static S31: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s31");
pub static S0RA: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0ra");
pub static S0RB: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0rb");
pub static S0RD: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0rd");
pub static S0RE: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0re");
pub static S0RPA: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0rpa");
pub static S0RPB: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0rpb");
pub static S0RPD: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0rpd");
pub static S0RPE: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s0rpe");
pub static S10: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s10");
pub static S7R: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s7r");
pub static S8R: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s8r");
pub static S12R: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s12r");
pub static S13R: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13r");
pub static S16R: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s16r");
pub static S17R: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s17r");
pub static S18R: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s18r");
pub static S13RL: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13rl");
pub static S11: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s11");
pub static S11B: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s11b");
pub static TR1: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_tr1");
pub static S13RX: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_s13rx");
pub static RXFULL: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_rxfull");
pub static RXBIG: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_rxbig");
pub static RCOMB: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_rcomb");
pub static RXONCE: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_rxonce");
pub static RXCOV: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_recent_it_rxcov");
