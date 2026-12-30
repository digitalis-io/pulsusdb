//! Issue #999: how a statement names the request's resolved stream set.
//! The one owner of the decision; every statement over the set is built
//! through [`over_streams`] or [`try_over_streams`].

use clickhouse::query::ExternalTable;
use pulsus_model::Fingerprint;

use super::sql_literals;
use crate::logql::sql::{STREAM_TABLE, StreamSet};

/// Above this many streams the set travels as the table [`STREAM_TABLE`].
/// Measured on the dev cluster (plan #999 §4.2): the listed text costs
/// more ClickHouse CPU than the table from about 300 streams up, and the
/// table is not cheaper below.
pub(crate) const STREAM_TABLE_MIN: usize = 512;

/// The columns of [`STREAM_TABLE`].
pub(crate) const STREAM_TABLE_STRUCTURE: &str = "fingerprint UInt128";

/// One statement over the resolved stream set, and the table it carries.
pub(crate) struct Statement {
    pub sql: String,
    pub(crate) table: Option<ExternalTable>,
}

/// [`try_over_streams`] for a renderer that cannot refuse.
pub(crate) fn over_streams(
    fingerprints: &[Fingerprint],
    render: impl Fn(StreamSet<'_>) -> String,
) -> Statement {
    match try_over_streams(fingerprints, |set| {
        Ok::<_, std::convert::Infallible>(render(set))
    }) {
        Ok(stmt) => stmt,
        Err(never) => match never {},
    }
}

/// More than [`STREAM_TABLE_MIN`] streams, and a text that fits beside a
/// table ([`pulsus_clickhouse::fits_with_tables`]): the text names
/// [`STREAM_TABLE`] and the set rides beside it. Otherwise the text lists
/// the set, as before.
pub(crate) fn try_over_streams<E>(
    fingerprints: &[Fingerprint],
    render: impl Fn(StreamSet<'_>) -> Result<String, E>,
) -> Result<Statement, E> {
    let lits = sql_literals(fingerprints);
    if fingerprints.len() > STREAM_TABLE_MIN {
        let sql = render(StreamSet::Table)?;
        if pulsus_clickhouse::fits_with_tables(&sql) {
            let data = bytes::Bytes::from(pulsus_model::FpSet(&lits).row_binary());
            return Ok(Statement {
                sql,
                table: Some(ExternalTable {
                    name: STREAM_TABLE.to_string(),
                    structure: STREAM_TABLE_STRUCTURE,
                    format: "RowBinary",
                    data,
                }),
            });
        }
    }
    Ok(Statement {
        sql: render(StreamSet::Listed(&lits))?,
        table: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fps(count: usize) -> Vec<Fingerprint> {
        // Half above 2^64, so a byte-order or width slip shows.
        (0..count as u128)
            .map(|i| Fingerprint::from_raw(if i % 2 == 0 { (1u128 << 100) + i } else { i }))
            .collect()
    }

    fn render(set: StreamSet<'_>) -> String {
        format!("x IN ({set})")
    }

    /// T2: 511 and 512 streams are listed; 513 travel as the table.
    #[test]
    fn a_set_above_512_streams_travels_as_the_table() {
        for count in [511usize, 512] {
            let statement = over_streams(&fps(count), render);
            assert!(statement.table.is_none(), "{count}: no table");
            assert!(
                statement
                    .sql
                    .starts_with("x IN ('1267650600228229401496703205376', '1', "),
                "{count}"
            );
            assert_eq!(
                statement.sql.matches(", ").count(),
                count - 1,
                "{count}: every stream listed"
            );
        }
        let statement = over_streams(&fps(513), render);
        assert_eq!(statement.sql, "x IN (SELECT fingerprint FROM _streams)");
        let table = statement.table.expect("513: a table");
        assert_eq!(table.name, "_streams");
        assert_eq!(table.structure, "fingerprint UInt128");
        assert_eq!(table.format, "RowBinary");
        assert_eq!(table.data.len(), 513 * 16);
        // Row 0 is 2^100, row 1 is 1, row 512 is 2^100 + 512: little-endian, in order.
        let mut want0 = [0u8; 16];
        want0[12] = 0x10;
        assert_eq!(&table.data[0..16], &want0);
        let mut want1 = [0u8; 16];
        want1[0] = 1;
        assert_eq!(&table.data[16..32], &want1);
        let mut want512 = [0u8; 16];
        want512[0] = 0x00;
        want512[1] = 0x02;
        want512[12] = 0x10;
        assert_eq!(&table.data[512 * 16..513 * 16], &want512);
    }

    /// T3: a table text of 131,072 bytes is sent with the table; one byte
    /// more is listed. The padding is `?`, which the send path doubles and
    /// the driver undoes, so the driver's own check agrees at the edge.
    #[test]
    fn a_table_text_over_the_form_field_cap_is_listed() {
        for (pad, has_table) in [(131_072usize, true), (131_073, false)] {
            let statement = over_streams(&fps(513), |set| match set {
                StreamSet::Table => {
                    let head = format!("x IN ({set})");
                    format!("{head}{}", "?".repeat(pad - head.len()))
                }
                StreamSet::Listed(_) => format!("x IN ({set})"),
            });
            assert_eq!(statement.table.is_some(), has_table, "text of {pad} bytes");
            match statement.table {
                Some(table) => {
                    let escaped = super::super::escape_query_placeholders(&statement.sql);
                    let (finished, params) = clickhouse::Client::default()
                        .with_url("http://localhost")
                        .query(&escaped)
                        .preview_fetch_with_tables::<crate::logql::rows::StreamRow>(&[table])
                        .expect("the driver accepts what over_streams chose");
                    assert_eq!(finished.len(), pad, "the driver measures the same text");
                    // The two request parameters the table adds, and no other.
                    let table_params: Vec<(String, String)> = params
                        .into_iter()
                        .filter(|(key, _)| key.starts_with("_streams"))
                        .collect();
                    assert_eq!(
                        table_params,
                        vec![
                            (
                                "_streams_structure".to_string(),
                                "fingerprint UInt128".to_string()
                            ),
                            ("_streams_format".to_string(), "RowBinary".to_string()),
                        ]
                    );
                }
                None => assert!(statement.sql.contains("'1', "), "listed text"),
            }
        }
    }
}
