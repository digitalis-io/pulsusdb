//! The check of a committed bill, beside the request that found it due.

use std::sync::Arc;

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::ChClient;
use pulsus_costql::delivery::catalogue::{Attempt, HeldPart};
use pulsus_costql::delivery::{Delivery, ImportId};

/// The checks that one PulsusDB is running.
#[derive(Debug, Default)]
pub struct Checks;

/// An import, as the request that shows it has read it.
pub struct Committed {
    pub tenant: String,
    pub id: ImportId,
    pub attempt: Attempt,
    pub delivery: Delivery,
    /// Those it holds, by number.
    pub parts: Vec<HeldPart>,
}

impl Checks {
    /// Starts the check of `import` if it is due, and does not wait for it.
    pub fn carry_on(self: &Arc<Self>, _: ChClient, _: CatalogueTables, _: Committed) {}
}
