//! The lines that no report can read any more: which batches they are, and
//! their removal. Every row about deliveries, imports and publications stays.

use clickhouse::Row;
use pulsus_catalogue::claim::{CatalogueTables, Statement};
use serde::{Deserialize, Serialize};

use crate::catalogue::Uuid;
use crate::kind::DataKind;

/// A kind whose old lines are removed.
pub trait Removable: DataKind {
    /// The column of its publications that tells one scope from another.
    const SCOPE: &'static str;
}

/// One batch of lines that is stored. They are in the order of these fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct StoredBatch {
    pub tenant_id: String,
    pub source_id: String,
    pub batch_id: Uuid,
}

/// The stored batches that one statement looks at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    /// The last batch of the page before.
    pub after: StoredBatch,
    pub length: u64,
}

fn no_statement() -> Statement {
    Statement {
        tables: String::new(),
        sql: String::new(),
        parameters: Vec::new(),
    }
}

/// Whether a removal still runs, and why it does not end.
pub fn unfinished_removals<Kind: Removable>(_tables: &CatalogueTables) -> Statement {
    no_statement()
}

/// What is to become of each batch of `page` at `now`, in Unix milliseconds.
pub fn judged_batches<Kind: Removable>(
    _tables: &CatalogueTables,
    _now: i64,
    _page: &Page,
) -> Statement {
    no_statement()
}

/// How many batches `page` has, and its last one.
pub fn end_of_page<Kind: Removable>(_tables: &CatalogueTables, _page: &Page) -> Statement {
    no_statement()
}

/// The removals of the lines of `batches`.
pub fn remove_lines<Kind: Removable>(
    _tables: &CatalogueTables,
    _batches: &[StoredBatch],
) -> Vec<Statement> {
    vec![Statement {
        parameters: vec![("removed", String::new())],
        ..no_statement()
    }]
}
