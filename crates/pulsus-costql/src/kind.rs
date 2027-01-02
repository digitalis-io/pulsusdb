//! Bills of Cost and Usage, as a kind of data that is delivered.

use std::fs::File;
use std::time::Duration;

use pulsus_catalogue::claim::{CatalogueTables, Statement};
use pulsus_delivery::answer::Registered;
use pulsus_delivery::catalogue::{StoredFault, Uuid};
use pulsus_delivery::create::{Delivery, Terms, key_of};
use pulsus_delivery::fields::{Field, Object, Refusal, SentFields};
use pulsus_delivery::kind::{
    DataKind, ExpectedPart, SameScope, SourceManifest, SourceRegistration,
};
use pulsus_delivery::log::Event;
use pulsus_delivery::part::{LineSink, PartRead, SinkError};
use pulsus_delivery::publish::{Contender, Epoch, KeptOut, Ready};
use pulsus_delivery::removal::Removable;
use serde_json::{Value, json};

use crate::bill::{self, BillTerms, ShownSums};
use crate::part::encode::{LINE_TABLE, line_columns};
use crate::part::reader::{Plan, read_part};
use crate::publication::{self, LinesHeld, Publication, PublicationRow};
use crate::source::{Manifest, Registration};
use crate::totals::TotalsRow;
use crate::{catalogue, log};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CostQl;

impl SourceRegistration for Registration {
    fn source_id(&self) -> &str {
        &self.source_id
    }

    fn sha256(&self) -> &str {
        &self.sha256
    }

    fn fields(&self) -> &SentFields {
        &self.fields
    }
}

impl SourceManifest for Manifest {
    fn mapping_version(&self) -> u64 {
        self.mapping_version
    }

    fn sha256(&self) -> &str {
        &self.sha256
    }

    fn fields(&self) -> &SentFields {
        &self.fields
    }
}

impl DataKind for CostQl {
    const LANGUAGE: &'static str = "cost";
    const NAME: &'static str = "CostQL";

    const ROWS_TABLE: &'static str = LINE_TABLE;

    fn row_columns() -> Vec<&'static str> {
        line_columns()
    }

    const MOST_ROWS_PER_PART: u64 = 1_000_000;
    const MOST_PART_BYTES: u64 = pulsus_config::DELIVERY_PART_MAX_BYTES;
    const OPEN_FOR: Duration = DAY.saturating_mul(60);

    type Registration = Registration;
    type Manifest = Manifest;

    fn registration(body: &[u8]) -> Result<Registration, Refusal> {
        Registration::parse(body)
    }

    fn manifest(body: &[u8]) -> Result<Manifest, Refusal> {
        Manifest::parse(body)
    }

    fn keeps_meaning_of(manifest: &Manifest, newest: &Manifest) -> Result<(), Refusal> {
        manifest.keeps_meaning_of(newest)
    }

    type Own = BillTerms;

    fn fields() -> &'static [Field] {
        bill::FIELDS
    }

    fn terms(body: &Object) -> Terms<BillTerms> {
        bill::terms(body)
    }

    fn against(
        delivery: &Delivery<CostQl>,
        registration: &Registration,
        manifest: &Manifest,
        _: i64,
    ) -> Result<(), Refusal> {
        bill::against(delivery, registration, manifest)
    }

    fn same_delivery(_: &Delivery<CostQl>, _: &Delivery<CostQl>) -> bool {
        true
    }

    fn identifies(own: &BillTerms) -> Value {
        json!(own.dataset)
    }

    /// The billing accounts whose lines the source may send.
    fn registered(registration: &Registration, _: &Manifest) -> Vec<String> {
        registration.account_scope.clone()
    }

    type Plan = Plan;
    type Summary = Vec<TotalsRow>;

    fn plan(part: ExpectedPart, _: &Delivery<CostQl>, manifest: Manifest) -> Plan {
        Plan {
            tenant: part.tenant,
            source_id: part.source_id,
            batch_id: part.batch_id,
            focus_version: manifest.focus_version,
            unsupplied: manifest.unsupplied,
            resource_id: manifest.resource_id,
            conditions: manifest.conditions,
            account_scope: part.registered,
            first_row: part.first_row,
            row_count: part.row_count,
            stores_lines: part.stores_lines,
        }
    }

    fn read_part(
        file: File,
        plan: &Plan,
        sink: &mut impl LineSink,
    ) -> Result<PartRead<Vec<TotalsRow>>, SinkError> {
        let read = read_part(file, plan, sink)?;
        Ok(PartRead {
            row_count: read.row_count,
            summary: read.totals.rows(),
            faults: read.faults,
        })
    }

    fn verdict(
        delivery: &Delivery<CostQl>,
        _: &[String],
        summaries: &[&Vec<TotalsRow>],
    ) -> Vec<StoredFault> {
        bill::differences(&delivery.own.control_totals, &bill::sums_of(summaries))
    }

    type Shown = ShownSums;

    fn shown(summaries: Option<&[&Vec<TotalsRow>]>) -> ShownSums {
        ShownSums::of(summaries)
    }

    fn scope_key(source_id: &str, delivery: &Delivery<CostQl>, _: &[String]) -> u128 {
        key_of(&json!([source_id, delivery.own.dataset, delivery.scope]))
    }

    type Held = LinesHeld;

    fn held(
        tables: &CatalogueTables,
        tenant: &str,
        source_id: &str,
        _: &Delivery<CostQl>,
        batches: &[Uuid],
    ) -> Statement {
        catalogue::lines_held_statement(tables, tenant, source_id, batches)
    }

    type PublicationRow = PublicationRow;
    type Publication = Publication;

    fn publication(
        bill: &Ready<'_, CostQl>,
        source: &Registered<CostQl>,
        earlier: &[Publication],
        epoch: Epoch,
    ) -> PublicationRow {
        publication::row(bill, source, earlier, epoch)
    }

    /// The scope key names all that a bill's scope is.
    fn same_scope(_: &Publication, _: &str, _: &Delivery<CostQl>) -> SameScope {
        SameScope::Delivery
    }

    const OWN_REFUSALS: &'static [&'static str] = &[];

    fn may_publish(
        newest_version: Option<u64>,
        earlier: &[Publication],
        bill: &Contender<'_, CostQl>,
    ) -> Result<(), KeptOut> {
        publication::may_publish(newest_version, earlier.first(), &bill.candidate())?;
        Ok(())
    }

    fn log(event: Event<'_>) {
        log::write(event);
    }
}

impl Removable for CostQl {
    const SCOPE: &'static str = catalogue::SCOPE;
}
