//! What is logged of a bill on its way. Each target is written out: it is
//! the name by which a line is found, wherever the code stands that has it
//! written.

use pulsus_delivery::log::{Event, Work};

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
            target: "pulsus_write::ingest::costql::receive",
            %import,
            part,
            %batch,
            lines,
            bytes,
            took_ms,
            faults,
            "a part of a bill has arrived"
        ),
        Event::PartNotWritten(failure) => tracing::warn!(
            target: "pulsus_write::ingest::costql::spool",
            %failure,
            "a part of a bill could not be written to disk"
        ),
        Event::TwoRows { table, key } => tracing::error!(
            target: "pulsusdb::costql_api::request",
            table,
            key,
            "two cost registrations stand under one key"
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
                target: "pulsus_write::ingest::costql::checking",
                %tenant,
                %source_id,
                import_id = %import,
                validate_only,
                parts,
                lines,
                took_ms,
                %outcome,
                faults,
                "a bill has been checked"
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
                target: "pulsus_write::ingest::costql::checking",
                %tenant,
                %source_id,
                import_id = %import,
                parts,
                lines,
                took_ms,
                %reason,
                "the check of a bill ended without a verdict"
            );
        }
        Event::PublishTried {
            work,
            epoch,
            lost_epochs,
            outcome,
        } => tracing::info!(
            target: "pulsus_write::ingest::costql::publishing",
            tenant = %work.tenant,
            source_id = %work.source_id,
            import_id = %work.import,
            epoch,
            batches = work.parts,
            lines = work.lines,
            milliseconds = work.took_ms,
            lost_epochs,
            outcome = %outcome.unwrap_or("other bills of the tenant are being published"),
            "a try to publish a bill has ended"
        ),
        // What keeps a bill out, its import's answer says.
        Event::KeptOut { .. } => {}
        Event::EpochsMissing { tenant } => tracing::warn!(
            target: "pulsus_write::ingest::costql::publishing",
            "cost publication: not every server has all epochs of tenant {tenant} up to its newest"
        ),
        Event::EpochLost { tenant, epoch } => tracing::warn!(
            target: "pulsus_write::ingest::costql::publishing",
            "cost publication: epoch {epoch} of tenant {tenant} is taken and no server shows its \
             row"
        ),
    }
}
