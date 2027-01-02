//! What is logged of emissions on its way. Each target is written out: it is
//! the name by which a line is found, wherever the code stands that has it
//! written.

use pulsus_delivery::log::{Event, Work};

use crate::reading::ReadRecord;

/// A record of a read was stored: of which month, and neither of which account
/// nor why.
pub fn recorded(tenant: &str, source_id: &str, record: &ReadRecord, epoch: Option<u64>) {
    tracing::info!(
        target: "pulsusdb::carbonql_api::reads",
        %tenant,
        source_id,
        month = record.scope.get(1).map_or("", String::as_str),
        outcome = record.outcome.name,
        epoch,
        "a read of emissions is recorded"
    );
}

pub(crate) fn write(event: Event<'_>) {
    match event {
        Event::PartArrived {
            import,
            part,
            batch,
            lines,
            bytes,
            took_ms,
            faults,
        } => tracing::info!(
            target: "pulsus_write::ingest::carbonql::receive",
            %import,
            part,
            %batch,
            lines,
            bytes,
            took_ms,
            faults,
            "a part of emissions has arrived"
        ),
        Event::PartNotWritten(failure) => tracing::warn!(
            target: "pulsus_write::ingest::carbonql::spool",
            %failure,
            "a part of emissions could not be written to disk"
        ),
        Event::TwoRows { table, key } => tracing::error!(
            target: "pulsusdb::carbonql_api::request",
            table,
            key,
            "two carbon registrations stand under one key"
        ),
        Event::Checked {
            work,
            validate_only,
            outcome,
            faults,
        } => {
            let Work {
                tenant,
                source_id,
                import,
                parts,
                lines,
                took_ms,
            } = work;
            tracing::info!(
                target: "pulsus_write::ingest::carbonql::checking",
                %tenant,
                %source_id,
                import_id = %import,
                validate_only,
                parts,
                lines,
                took_ms,
                %outcome,
                faults,
                "emissions have been checked"
            );
        }
        Event::NotChecked { work, reason } => {
            let Work {
                tenant,
                source_id,
                import,
                parts,
                lines,
                took_ms,
            } = work;
            tracing::warn!(
                target: "pulsus_write::ingest::carbonql::checking",
                %tenant,
                %source_id,
                import_id = %import,
                parts,
                lines,
                took_ms,
                %reason,
                "the check of emissions ended without a verdict"
            );
        }
        Event::PublishTried {
            work,
            epoch,
            lost_epochs,
            outcome,
        } => tracing::info!(
            target: "pulsus_write::ingest::carbonql::publishing",
            tenant = %work.tenant,
            source_id = %work.source_id,
            import_id = %work.import,
            epoch,
            batches = work.parts,
            lines = work.lines,
            milliseconds = work.took_ms,
            lost_epochs,
            outcome = %outcome.unwrap_or("other emissions of the tenant are being published"),
            "a try to publish emissions has ended"
        ),
        Event::KeptOut {
            import,
            source_id,
            kept_out,
        } => {
            // For another reason, the import's answer says all there is.
            if let Some(owning_source) = &kept_out.by_source {
                tracing::warn!(
                    target: "pulsusdb::carbonql_api::imports",
                    import_id = %import,
                    source_id,
                    owning_source,
                    "the account of a delivery is another source's"
                );
            }
        }
        Event::EpochsMissing { tenant } => tracing::warn!(
            target: "pulsus_write::ingest::carbonql::publishing",
            "carbon publication: not every server has all epochs of tenant {tenant} up to its newest"
        ),
        Event::EpochLost { tenant, epoch } => tracing::warn!(
            target: "pulsus_write::ingest::carbonql::publishing",
            "carbon publication: epoch {epoch} of tenant {tenant} is taken and no server shows its \
             row"
        ),
    }
}
