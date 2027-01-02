//! Emissions, as a kind of data that is delivered: one account's month at a
//! time.

use std::fs::File;
use std::time::Duration;

use pulsus_catalogue::claim::{CatalogueTables, Statement};
use pulsus_delivery::answer::Registered;
use pulsus_delivery::catalogue::{StoredFault, Uuid};
use pulsus_delivery::create::{Delivery, Terms};
use pulsus_delivery::fields::{Field, Object, Refusal, SentFields};
use pulsus_delivery::kind::{
    DataKind, ExpectedPart, SameScope, SourceManifest, SourceRegistration,
};
use pulsus_delivery::log::Event;
use pulsus_delivery::part::{LineSink, PartRead, SinkError};
use pulsus_delivery::publish::{Contender, Epoch, KeptOut, Ready};
use serde_json::{Value, json};

use crate::encode::{ROWS_TABLE, row_columns};
use crate::log;
use crate::manifest::{Manifest, Registration};
use crate::publication::{self, OTHER_SOURCE, Publication, PublicationRow, RowsHeld, scope_key_of};
use crate::reader::{Plan, Summary, between_parts, read_part};
use crate::terms::{self, EmissionTerms, account, month_name};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CarbonQl;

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

impl DataKind for CarbonQl {
    const LANGUAGE: &'static str = "carbon";
    const NAME: &'static str = "CarbonQL";

    const ROWS_TABLE: &'static str = ROWS_TABLE;

    fn row_columns() -> Vec<&'static str> {
        row_columns()
    }

    const MOST_ROWS_PER_PART: u64 = 100_000;
    const MOST_PART_BYTES: u64 = 256 << 20;
    const OPEN_FOR: Duration = Duration::from_secs(24 * 60 * 60);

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

    type Own = EmissionTerms;

    fn fields() -> &'static [Field] {
        terms::FIELDS
    }

    fn terms(body: &Object) -> Terms<EmissionTerms> {
        terms::terms(body)
    }

    fn against(
        delivery: &Delivery<CarbonQl>,
        _: &Registration,
        _: &Manifest,
        now: i64,
    ) -> Result<(), Refusal> {
        terms::against(delivery, now)
    }

    /// The content hash alone does not tell two months without rows apart.
    fn same_delivery(held: &Delivery<CarbonQl>, sent: &Delivery<CarbonQl>) -> bool {
        held.scope == sent.scope
            && held.sequence == sent.sequence
            && Self::identifies(&held.own) == Self::identifies(&sent.own)
    }

    /// With the text of the method version: `17` and `v17` are one in the
    /// sequence, and the rows have the one that was sent.
    fn identifies(own: &EmissionTerms) -> Value {
        json!([CarbonQl::LANGUAGE, own.method_version])
    }

    /// The provider, and then the fields of the rows' key.
    fn registered(_: &Registration, manifest: &Manifest) -> Vec<String> {
        let provider = std::iter::once(&manifest.provider);
        provider.chain(&manifest.row_key).cloned().collect()
    }

    type Plan = Plan;
    type Summary = Summary;

    fn plan(part: ExpectedPart, delivery: &Delivery<CarbonQl>, manifest: Manifest) -> Plan {
        Plan {
            tenant: part.tenant,
            batch_id: part.batch_id,
            provider: manifest.provider,
            account: account(delivery).to_owned(),
            month_name: month_name(delivery).to_owned(),
            month: delivery.own.month,
            method_version: delivery.own.method_version.clone(),
            row_key: manifest.row_key,
            publishes: manifest.publishes,
            first_row: part.first_row,
            row_count: part.row_count,
            stores_lines: part.stores_lines,
        }
    }

    fn read_part(
        file: File,
        plan: &Plan,
        sink: &mut impl LineSink,
    ) -> Result<PartRead<Summary>, SinkError> {
        read_part(file, plan, sink)
    }

    fn verdict(
        delivery: &Delivery<CarbonQl>,
        registered: &[String],
        parts: &[&Summary],
    ) -> Vec<StoredFault> {
        between_parts(delivery, registered.get(1..).unwrap_or_default(), parts)
    }

    type Shown = ();

    fn shown(_: Option<&[&Summary]>) {}

    /// Of the account, not of its month: who has the account is asked of all
    /// its publications.
    fn scope_key(_: &str, delivery: &Delivery<CarbonQl>, registered: &[String]) -> u128 {
        scope_key_of(registered.first(), account(delivery))
    }

    type Held = RowsHeld;

    fn held(
        tables: &CatalogueTables,
        tenant: &str,
        _: &str,
        delivery: &Delivery<CarbonQl>,
        batches: &[Uuid],
    ) -> Statement {
        publication::rows_held_statement(tables, tenant, delivery, batches)
    }

    type PublicationRow = PublicationRow;
    type Publication = Publication;

    fn publication(
        month: &Ready<'_, CarbonQl>,
        source: &Registered<CarbonQl>,
        _: &[Publication],
        epoch: Epoch,
    ) -> PublicationRow {
        publication::row(month, source, epoch)
    }

    fn same_scope(
        publication: &Publication,
        source_id: &str,
        delivery: &Delivery<CarbonQl>,
    ) -> SameScope {
        publication::same_scope(publication, source_id, &delivery.scope)
    }

    const OWN_REFUSALS: &'static [&'static str] = &[OTHER_SOURCE];

    fn may_publish(
        newest_version: Option<u64>,
        earlier: &[Publication],
        import: &Contender<'_, CarbonQl>,
    ) -> Result<(), KeptOut> {
        publication::may_publish(newest_version, earlier, import)
    }

    fn log(event: Event<'_>) {
        log::write(event);
    }
}
