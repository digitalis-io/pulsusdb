//! The publications: a claimed row for each epoch of a tenant, and the
//! statements over them.

use clickhouse::Row;
use pulsus_catalogue::claim::{
    CatalogueRow, CatalogueTables, ClaimError, Copies, Counted, KeyColumn, Statement, TENANT,
    confirmed, confirmed_when,
};
use pulsus_clickhouse::{ChClient, ChError};
use serde::{Deserialize, Serialize};

use super::catalogue::{NEWEST, Uuid};
use super::publish::Dates;

/// One publication, as `cost_publications` holds it: the whole bill of a
/// scope from its epoch on.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct PublicationRow {
    pub tenant_id: String,
    pub epoch: u64,
    pub source_id: String,
    pub dataset: String,
    pub scope: Vec<String>,
    pub scope_key: u128,
    pub sequence: Vec<u64>,
    pub mapping_version: u64,
    /// The import's.
    pub identity: String,
    pub attempt: u32,
    /// Those of all its parts, in their order.
    pub batches: Vec<Uuid>,
    pub row_count: u64,
    /// The four dates of [`Dates`], widened by those of the scope's
    /// publications before it.
    pub charged_from: u32,
    pub charged_until: u32,
    pub billed_from: u32,
    pub billed_until: u32,
    /// When the import was created, in Unix milliseconds.
    pub arrived_at: i64,
    /// Unix milliseconds; never before that of an earlier epoch.
    pub published_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for PublicationRow {
    type Standing = (String, u32, Vec<u64>, i64);

    const TABLE: &'static str = "cost_publications";
    const KEY: &'static [KeyColumn] = &[
        TENANT,
        KeyColumn {
            column: "epoch",
            parameter: "epoch",
            kind: "UInt64",
        },
    ];
    const STANDING: &'static str = "identity, attempt, sequence, published_at";

    fn key_values(&self) -> Vec<String> {
        vec![self.tenant_id.clone(), self.epoch.to_string()]
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Self::Standing, claim_id: u128) -> Self {
        let (identity, attempt, sequence, published_at) = standing;
        PublicationRow {
            identity,
            attempt,
            sequence,
            published_at,
            claim_id,
            ..self
        }
    }

    fn token(&self) -> String {
        format!("{}/epoch/{}", self.tenant_id, self.epoch)
    }
}

/// The newest epoch of a tenant, and those of one of its scopes.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct NewestEpoch {
    /// 0 before the tenant's first publication.
    pub epoch: u64,
    /// Unix milliseconds.
    pub newest_published_at: i64,
    /// The newest first.
    pub scope_epochs: Vec<u64>,
    claims: u64,
    holders: u64,
    servers: u64,
}

impl NewestEpoch {
    /// An epoch that the one server there is holds.
    #[cfg(test)]
    pub(super) fn confirmed(epoch: u64, newest_published_at: i64) -> NewestEpoch {
        NewestEpoch {
            epoch,
            newest_published_at,
            scope_epochs: Vec::new(),
            claims: 1,
            holders: 1,
            servers: 1,
        }
    }
}

impl Counted for NewestEpoch {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [Copies::new(self.claims, self.holders)].into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        self.epoch >= earlier.epoch
    }
}

/// A tenant's epochs begin at 1, each the newest plus 1, so a server that
/// holds as many rows as its newest epoch lacks none: only such a one counts
/// as a holder. More rows than that are two of one epoch.
const NEWEST_EPOCH: &str = "\
SELECT max(newest) AS epoch, max(latest) AS newest_published_at, arrayReverseSort(groupUniqArrayArray(of_scope)) AS scope_epochs,
       toUInt64(multiIf(epoch = 0, 0, max(held) > epoch, 2, 1)) AS claims, countEqual(groupArray(held), epoch) AS holders, {servers} AS servers
FROM (SELECT hostName() AS host, max(epoch) AS newest, max(published_at) AS latest, count() AS held,
             groupArrayIf(epoch, scope_key = {scope_key:UInt128}) AS of_scope
      FROM {all_servers:cost_publications}
      WHERE tenant_id = {tenant:String}
      GROUP BY host)";

pub(crate) fn newest_epoch_statement(
    tables: &CatalogueTables,
    tenant: &str,
    scope_key: u128,
) -> Statement {
    Statement {
        tables: PublicationRow::TABLE,
        sql: tables.render(NEWEST_EPOCH),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            ("scope_key", scope_key.to_string()),
        ],
    }
}

/// Told once every server that answers holds all epochs up to it. Read again
/// until it is at least `seen`, an epoch that is known to be taken.
pub async fn newest_epoch(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    scope_key: u128,
    seen: u64,
) -> Result<NewestEpoch, ClaimError> {
    let statement = newest_epoch_statement(tables, tenant, scope_key);
    let shows_it = |newest: &[NewestEpoch]| newest.iter().any(|newest| newest.epoch >= seen);
    let newest = confirmed_when(client, tables, &statement, shows_it).await?;
    newest.into_iter().next().ok_or_else(|| {
        ClaimError::Server(ChError::Decode("the statement answered no row".to_owned()))
    })
}

/// One publication of a scope: what the next one is compared with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publication {
    pub epoch: u64,
    pub identity: String,
    pub attempt: u32,
    pub mapping_version: u64,
    pub sequence: Vec<u64>,
    /// When its import was created, in Unix milliseconds.
    pub arrived_at: i64,
    pub dates: Dates,
}

impl Publication {
    /// Whether it is that of this import.
    pub fn is_of(&self, identity: &str, attempt: u32) -> bool {
        self.identity == identity && self.attempt == attempt
    }
}

/// What [`SCOPE_PUBLICATIONS`] answers of a publication: its import's
/// identity and attempt, its manifest's version, its sequence, its arrival and
/// its four dates.
type PublicationRead = (String, u32, u64, Vec<u64>, i64, u32, u32, u32, u32);

#[derive(Debug, Row, Serialize, Deserialize)]
struct ScopePublication {
    epoch: u64,
    publication: PublicationRead,
    claims: u64,
    holders: u64,
    servers: u64,
}

impl ScopePublication {
    fn publication(self) -> Publication {
        let (identity, attempt, mapping_version, sequence, arrived_at, ..) = self.publication;
        let (.., charged_from, charged_until, billed_from, billed_until) = self.publication;
        Publication {
            epoch: self.epoch,
            identity,
            attempt,
            mapping_version,
            sequence,
            arrived_at,
            dates: Dates {
                charged_from,
                charged_until,
                billed_from,
                billed_until,
            },
        }
    }
}

impl Counted for ScopePublication {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [Copies::new(self.claims, self.holders)].into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        self.epoch == earlier.epoch
    }
}

const SCOPE_PUBLICATIONS: &str = "\
SELECT epoch, any((identity, attempt, mapping_version, sequence, arrived_at, charged_from, charged_until, billed_from, billed_until)) AS publication,
       uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_publications}
WHERE tenant_id = {tenant:String} AND scope_key = {scope_key:UInt128}
GROUP BY epoch
ORDER BY epoch DESC";

pub(crate) fn scope_publications_statement(
    tables: &CatalogueTables,
    tenant: &str,
    scope_key: u128,
) -> Statement {
    Statement {
        tables: PublicationRow::TABLE,
        sql: tables.render(SCOPE_PUBLICATIONS),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            ("scope_key", scope_key.to_string()),
        ],
    }
}

/// Every publication of one scope, the newest first. Read again until it
/// shows each epoch of `seen`, which are known to be the scope's.
pub async fn scope_publications(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    scope_key: u128,
    seen: &[u64],
) -> Result<Vec<Publication>, ClaimError> {
    let statement = scope_publications_statement(tables, tenant, scope_key);
    let shows_them = |publications: &[ScopePublication]| {
        let shows = |epoch: &u64| publications.iter().any(|shown| shown.epoch == *epoch);
        seen.iter().all(shows)
    };
    let publications = confirmed_when(client, tables, &statement, shows_them).await?;
    let publications = publications.into_iter();
    Ok(publications.map(ScopePublication::publication).collect())
}

/// The last publication of one source.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct SourcePublication {
    pub source_id: String,
    last_epoch: u64,
    /// Unix milliseconds.
    pub last_publication_at: i64,
    /// The source's newest import, as [`super::catalogue::NewestImport`] has
    /// it.
    place: (i64, String, u32),
    /// The epoch of that import's publication; 0 when it has none.
    published_epoch: u64,
    /// The identity and the attempt of the source's newest import, when that
    /// has a publication; an empty text and 0 when it has none.
    pub published_import: (String, u32),
    publication_claims: u64,
    publication_holders: u64,
    servers: u64,
}

impl Counted for SourcePublication {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [Copies::new(
            self.publication_claims,
            self.publication_holders,
        )]
        .into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        self.source_id == earlier.source_id
            && self.last_epoch >= earlier.last_epoch
            && (&self.place, self.published_epoch) >= (&earlier.place, earlier.published_epoch)
    }
}

const SOURCE_PUBLICATIONS: &str = "\
WITH {newest},
     last AS (SELECT max(epoch) AS last_epoch FROM {all_servers:cost_publications} WHERE tenant_id = {tenant:String} GROUP BY source_id)
SELECT source_id, last_epoch, last_publication_at, place, published_epoch, published_import, publication_claims, publication_holders, {servers} AS servers
FROM (SELECT source_id, max(epoch) AS last_epoch, max(published) AS last_publication_at,
             maxIf(epoch, is_newest) AS published_epoch, anyIf(import, is_newest) AS published_import,
             max(claims) AS publication_claims, min(holders) AS publication_holders
      FROM (SELECT source_id, epoch, any(published_at) AS published, any((identity, attempt)) AS import, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders,
                   max((identity, attempt) GLOBAL IN (SELECT place.2, place.3 FROM newest)) AS is_newest
            FROM {all_servers:cost_publications}
            WHERE tenant_id = {tenant:String}
              AND (epoch GLOBAL IN (SELECT last_epoch FROM last) OR (identity, attempt) GLOBAL IN (SELECT place.2, place.3 FROM newest))
            GROUP BY source_id, epoch)
      GROUP BY source_id) AS publications
LEFT JOIN newest USING (source_id)
ORDER BY source_id";

pub(crate) fn source_publications_statement(tables: &CatalogueTables, tenant: &str) -> Statement {
    Statement {
        tables: "cost_imports, cost_publications",
        sql: tables.render(&SOURCE_PUBLICATIONS.replace("{newest}", NEWEST)),
        parameters: vec![(TENANT.parameter, tenant.to_owned())],
    }
}

/// The last publication of each of the tenant's sources that has one.
pub async fn source_publications(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
) -> Result<Vec<SourcePublication>, ClaimError> {
    let statement = source_publications_statement(tables, tenant);
    confirmed(client, tables, &statement).await
}

#[cfg(test)]
mod tests {
    use pulsus_catalogue::claim::Readings;

    use super::*;

    /// Whether `later` is told after `first`, which one server of three held
    /// that then went away.
    fn is_told<Answer: Counted>(first: Answer, later: Vec<Answer>) -> bool {
        let mut readings = Readings::new(2);
        assert!(readings.take(vec![first], |_| true).is_none());
        readings.take(later, |_| true).is_some()
    }

    /// The newest epoch is 12: what [`NEWEST_EPOCH`] says when the servers
    /// hold so many of the tenant's rows each.
    #[test]
    fn an_unbroken_row_of_epochs() {
        let answer = |epoch, claims, holders, servers| NewestEpoch {
            epoch,
            newest_published_at: 0,
            scope_epochs: Vec::new(),
            claims,
            holders,
            servers,
        };
        for (case, answer, is_told) in [
            ("three servers with all twelve", answer(12, 1, 3, 3), true),
            ("one of them with eleven rows", answer(12, 1, 2, 3), false),
            ("one alone with eleven rows", answer(12, 1, 0, 1), false),
            ("thirteen rows", answer(12, 2, 0, 1), false),
            ("no publication", answer(0, 0, 0, 1), true),
        ] {
            let told = Readings::new(0).take(vec![answer], |_| true);
            assert_eq!(told.is_some(), is_told, "{case}");
        }
    }

    #[test]
    fn a_publication_that_was_seen_is_not_forgotten() {
        let newest = |epoch, holders, servers| NewestEpoch {
            epoch,
            newest_published_at: 0,
            scope_epochs: Vec::new(),
            claims: 1,
            holders,
            servers,
        };
        for (later, expected) in [(11, false), (12, true), (13, true)] {
            let told = is_told(newest(12, 1, 3), vec![newest(later, 2, 2)]);
            assert_eq!(told, expected, "epoch {later}");
        }
        assert!(!is_told(newest(1, 1, 3), vec![]), "no epoch");

        let of_scope = |epoch, holders, servers| ScopePublication {
            epoch,
            publication: Default::default(),
            claims: 1,
            holders,
            servers,
        };
        for (later, expected) in [(&[11][..], false), (&[12, 11], true), (&[13, 11], false)] {
            let later = later.iter().map(|epoch| of_scope(*epoch, 2, 2)).collect();
            let case = format!("{later:?}");
            assert_eq!(is_told(of_scope(12, 1, 3), later), expected, "{case}");
        }

        // The source's last epoch, its newest import by the time of its
        // create, and the epoch of that one.
        let of_source =
            |(last_epoch, created_at, published_epoch): (u64, i64, u64), holders, servers| {
                let published_import = match published_epoch {
                    0 => Default::default(),
                    _ => (created_at.to_string(), 1),
                };
                SourcePublication {
                    source_id: "gcp-main".to_owned(),
                    last_epoch,
                    last_publication_at: last_epoch as i64,
                    place: (created_at, created_at.to_string(), 1),
                    published_epoch,
                    published_import,
                    publication_claims: 1,
                    publication_holders: holders,
                    servers,
                }
            };
        for (later, expected) in [
            ((12, 5, 12), true),
            ((13, 5, 12), true),
            ((11, 5, 11), false),
            ((12, 5, 0), false),
            // An import created since is the newest, and not published yet.
            ((12, 6, 0), true),
            ((13, 6, 13), true),
            ((11, 6, 0), false),
            ((12, 4, 0), false),
        ] {
            let told = is_told(of_source((12, 5, 12), 1, 3), vec![of_source(later, 2, 2)]);
            assert_eq!(told, expected, "{later:?}");
        }
    }
}
