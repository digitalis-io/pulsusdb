use bytes::Bytes;
use hyper::body::Body;
use hyper::{
    Method, Request,
    header::{CONTENT_LENGTH, CONTENT_TYPE},
};
use serde::Serialize;
use std::fmt::Display;
use tracing::Instrument;
use url::Url;

use crate::{
    Client,
    error::{Error, Result},
    formats,
    headers::with_request_headers,
    request_body::RequestBody,
    response::Response,
    row::{Row, RowOwned, RowRead},
    sql::{Bind, SqlBuilder, ser},
};

pub use crate::cursors::{BytesCursor, RowCursor};
use crate::headers::with_authentication;
use crate::settings;

/// PulsusDB patch §8 (`PATCHES.md`): one named external table sent beside
/// a read's SQL, as a multipart file part, with its `<name>_structure` and
/// `<name>_format` URL parameters.
#[derive(Clone, Debug)]
pub struct ExternalTable {
    pub name: String,
    pub structure: &'static str,
    pub format: &'static str,
    pub data: bytes::Bytes,
}

/// PulsusDB patch §8: the longest finished query a request with tables
/// carries: the server's default `http_max_field_value_size`.
pub const EXTERNAL_TABLES_QUERY_MAX: usize = 131_072;

/// PulsusDB patch §8: whether a finished query fits a request with tables.
/// The one comparison with [`EXTERNAL_TABLES_QUERY_MAX`]: a caller asks it
/// when it chooses tables, and [`check_tables`] before it sends them.
pub fn fits_with_external_tables(query: &str) -> bool {
    query.len() <= EXTERNAL_TABLES_QUERY_MAX
}

/// PulsusDB patch §8: the typed source of the [`Error::InvalidParams`] a
/// too-long query with tables returns, carrying the finished length.
#[derive(Debug, thiserror::Error)]
#[error("query of {0} bytes with external tables")]
pub struct QueryTooLongForTables(pub usize);

/// PulsusDB patch §8: what a read carries beside its SQL: [`NoTables`]
/// (zero-sized) or a `Vec<ExternalTable>`.
pub trait Tables {
    fn as_slice(&self) -> &[ExternalTable];
    fn into_vec(self) -> Vec<ExternalTable>;
}

/// PulsusDB patch §8: a read with no external tables.
pub struct NoTables;

impl Tables for NoTables {
    fn as_slice(&self) -> &[ExternalTable] {
        &[]
    }

    fn into_vec(self) -> Vec<ExternalTable> {
        Vec::new()
    }
}

impl Tables for Vec<ExternalTable> {
    fn as_slice(&self) -> &[ExternalTable] {
        self
    }

    fn into_vec(self) -> Vec<ExternalTable> {
        self
    }
}

#[must_use]
#[derive(Clone)]
pub struct Query {
    client: Client,
    sql: SqlBuilder,
}

impl Query {
    pub(crate) fn new(client: &Client, template: &str) -> Self {
        Self {
            client: client.clone(),
            sql: SqlBuilder::new(template),
        }
    }

    /// Display SQL query as string.
    pub fn sql_display(&self) -> &impl Display {
        &self.sql
    }

    /// Binds `value` to the next `?` in the query.
    ///
    /// The `value`, which must either implement [`Serialize`] or be an
    /// [`Identifier`], will be appropriately escaped.
    ///
    /// All possible errors will be returned as [`Error::InvalidParams`]
    /// during query execution (`execute()`, `fetch()`, etc.).
    ///
    /// WARNING: This means that the query must not have any extra `?`, even if
    /// they are in a string literal! Use `??` to have plain `?` in query.
    ///
    /// [`Serialize`]: serde::Serialize
    /// [`Identifier`]: crate::sql::Identifier
    #[track_caller]
    pub fn bind(mut self, value: impl Bind) -> Self {
        self.sql.bind_arg(value);
        self
    }

    /// Executes the query.
    pub async fn execute(self) -> Result<()> {
        // Enter the span for the `self.do_execute()` call
        let span = self.make_span(None);

        async {
            let mut response = self
                .do_execute(None, NoTables)
                .inspect_err(|e| e.record_in_current_span("error executing query"))?;

            response
                .finish()
                .await
                .inspect_err(|e| e.record_in_current_span("response error"))
        }
        .instrument(span)
        .await
    }

    /// Executes the query, returning a [`RowCursor`] to obtain results.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn example() -> clickhouse::error::Result<()> {
    /// #[derive(clickhouse::Row, serde::Deserialize)]
    /// struct MyRow<'a> {
    ///     no: u32,
    ///     name: &'a str,
    /// }
    ///
    /// let mut cursor = clickhouse::Client::default()
    ///     .query("SELECT ?fields FROM some WHERE no BETWEEN 0 AND 1")
    ///     .fetch::<MyRow<'_>>()?;
    ///
    /// while let Some(MyRow { name, no }) = cursor.next().await? {
    ///     println!("{name}: {no}");
    /// }
    /// # Ok(()) }
    /// ```
    pub fn fetch<T: Row>(self) -> Result<RowCursor<T>> {
        self.fetch_tables(NoTables)
    }

    /// PulsusDB patch §8 (`PATCHES.md`): [`Self::fetch`] with `tables`
    /// sent beside the SQL, each as a named external table. The one fetch
    /// body: [`NoTables`] sends today's request.
    pub fn fetch_tables<T: Row, C: Tables>(mut self, tables: C) -> Result<RowCursor<T>> {
        let validation = self.client.get_validation();
        let format = response_format(&self.client);

        let span = self.make_span(Some(format)).entered();

        self.sql.bind_fields::<T>();

        let response = self
            .do_execute(Some(format), tables)
            .inspect_err(|e| e.record_in_current_span("error executing fetch"))?;

        Ok(RowCursor::new(response, validation, span.exit()))
    }

    /// Executes the query and returns just a single row.
    ///
    /// Note that `T` must be owned.
    pub async fn fetch_one<T>(self) -> Result<T>
    where
        T: RowOwned + RowRead,
    {
        match self.fetch::<T>()?.next().await {
            Ok(Some(row)) => Ok(row),
            Ok(None) => Err(Error::RowNotFound),
            Err(err) => Err(err),
        }
    }

    /// Executes the query and returns at most one row.
    ///
    /// Note that `T` must be owned.
    pub async fn fetch_optional<T>(self) -> Result<Option<T>>
    where
        T: RowOwned + RowRead,
    {
        self.fetch::<T>()?.next().await
    }

    /// Executes the query and returns all the generated results,
    /// collected into a Vec.
    ///
    /// Note that `T` must be owned.
    pub async fn fetch_all<T>(self) -> Result<Vec<T>>
    where
        T: RowOwned + RowRead,
    {
        let mut result = Vec::new();
        let mut cursor = self.fetch::<T>()?;

        while let Some(row) = cursor.next().await? {
            result.push(row);
        }

        Ok(result)
    }

    /// Executes the query, returning a [`BytesCursor`] to obtain results as raw
    /// bytes containing data in the [provided format].
    ///
    /// [provided format]: https://clickhouse.com/docs/en/interfaces/formats
    pub fn fetch_bytes(self, format: impl AsRef<str>) -> Result<BytesCursor> {
        let format = format.as_ref();

        let span = self.make_span(Some(format)).entered();

        let response = self.do_execute(Some(format), NoTables)?;
        Ok(BytesCursor::new(response, span.exit()))
    }

    pub(crate) fn make_span(&self, response_format: Option<&str>) -> tracing::Span {
        // https://opentelemetry.io/docs/specs/semconv/db/sql/
        // TODO: write our own Semantic Conventions for ClickHouse
        tracing::info_span!(
            "clickhouse.query",
            // OTel conventional fields
            // Note that `Empty` or `Option::None` fields are not reported,
            // so we can avoid adding noise to logs when the `opentelemetry` feature is disabled.
            otel.status_code = tracing::field::Empty,
            otel.kind = cfg!(feature = "opentelemetry").then_some("client"),
            error.type = tracing::field::Empty,
            db.system.name = cfg!(feature = "opentelemetry").then_some("clickhouse"),
            // Only log full query text at TRACE level
            // Important that this is taken before client-side parameters are populated
            // FIXME: we can't use `enabled!` due to https://github.com/tokio-rs/tracing/issues/2448
            // but we don't want to log the full query at all verbosity levels.
            // db.query.text = tracing::enabled!(tracing::Level::TRACE).then(|| self.sql.to_string()),
            // TODO: generate summary
            db.query.summary = tracing::field::Empty,
            db.response.status_code = tracing::field::Empty,
            db.response.returned_rows = tracing::field::Empty,
            // ClickHouse-specific extension fields
            clickhouse.request.session_id = self.client.get_setting(settings::SESSION_ID),
            clickhouse.request.query_id = self.client.get_setting(settings::QUERY_ID),
            clickhouse.response.received_bytes = tracing::field::Empty,
            clickhouse.response.decoded_bytes = tracing::field::Empty,
            clickhouse.response.format = response_format,
        )
    }

    /// PulsusDB patch §6 (`PATCHES.md`): the request [`Self::fetch`] would
    /// send, built and not sent — the body it would POST and every URL
    /// parameter, in order, from the same assembly [`Self::do_execute`]
    /// uses.
    pub fn preview_fetch<T: Row>(self) -> Result<(String, Vec<(String, String)>)> {
        self.preview_fetch_with_tables::<T>(&[])
    }

    /// PulsusDB patch §8 (`PATCHES.md`): the request
    /// [`Self::fetch_tables`] would send with `tables`, built and not
    /// sent: the finished SQL and every URL parameter, in order, the
    /// tables' own last. Refused as sending refuses it
    /// ([`check_tables`]).
    pub fn preview_fetch_with_tables<T: Row>(
        mut self,
        tables: &[ExternalTable],
    ) -> Result<(String, Vec<(String, String)>)> {
        let format = response_format(&self.client);
        self.sql.bind_fields::<T>();
        let query = self.sql.finish()?;
        check_tables(&query, tables)?;
        let mut params = Vec::new();
        visit_request_pairs(&self.client, Some(format), tables, |k, v| {
            params.push((k.to_string(), v.to_string()));
        });
        Ok((query, params))
    }

    pub(crate) fn do_execute<C: Tables>(
        self,
        default_format: Option<&str>,
        tables: C,
    ) -> Result<Response> {
        let query = self.sql.finish()?;
        check_tables(&query, tables.as_slice())?;

        let mut url =
            Url::parse(&self.client.url).map_err(|err| Error::InvalidParams(Box::new(err)))?;
        let mut pairs = url.query_pairs_mut();
        pairs.clear();
        // PulsusDB patches §6 and §8: one assembly, shared with
        // `preview_fetch_with_tables`; the sending path appends each pair
        // as it is visited.
        visit_request_pairs(&self.client, default_format, tables.as_slice(), |k, v| {
            pairs.append_pair(k, v);
        });
        drop(pairs);

        let mut builder = Request::builder().method(Method::POST).uri(url.as_str());
        builder = with_request_headers(builder, &self.client.headers, &self.client.products_info);
        builder = with_authentication(builder, &self.client.authentication);

        #[cfg(feature = "zstd")]
        if matches!(self.client.compression, crate::Compression::Zstd(_)) {
            builder = builder.header("Accept-Encoding", "zstd");
        }

        // PulsusDB patch §8: without tables the body is the SQL, as
        // upstream sends it; with tables, one multipart part each.
        let body = if tables.as_slice().is_empty() {
            RequestBody::full(query)
        } else {
            builder = builder.header(CONTENT_TYPE, MULTIPART_CONTENT_TYPE);
            RequestBody::parts(multipart_frames(query, tables.into_vec()))
        };
        let content_length = body.size_hint().exact().unwrap_or_default();
        builder = builder.header(CONTENT_LENGTH, content_length.to_string());

        let request = builder.body(body).map_err(|err| {
            let err = Error::InvalidParams(Box::new(err));
            err.record_in_current_span("invalid params in query");
            err
        })?;

        let future = self.client.http.request(request);
        Ok(Response::new(future, self.client.compression))
    }

    /// Configure the [roles] to use when executing this query.
    ///
    /// Overrides any roles previously set by this method, [`Query::with_setting`],
    /// [`Client::with_roles`] or [`Client::with_setting`].
    ///
    /// An empty iterator may be passed to clear the set roles.
    ///
    /// [roles]: https://clickhouse.com/docs/operations/access-rights#role-management
    pub fn with_roles(self, roles: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            client: self.client.with_roles(roles),
            ..self
        }
    }

    /// Clear any explicit [roles] previously set on this `Query` or inherited from [`Client`].
    ///
    /// Overrides any roles previously set by [`Query::with_roles`], [`Query::with_setting`],
    /// [`Client::with_roles`] or [`Client::with_setting`].
    ///
    /// [roles]: https://clickhouse.com/docs/operations/access-rights#role-management
    pub fn with_default_roles(self) -> Self {
        Self {
            client: self.client.with_default_roles(),
            ..self
        }
    }

    /// Similar to [`Client::with_option`], but for this particular query only.
    #[deprecated(since = "0.14.3", note = "please use `with_setting` instead")]
    pub fn with_option(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.client.set_setting(name, value);
        self
    }

    /// Similar to [`Client::with_setting`], but for this particular query only.
    pub fn with_setting(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.client.set_setting(name, value);
        self
    }

    // Used in `clickhouse-ext-arrow` to track Arrow adoption.
    /// Similar to [`Client::with_product_info()`], but for this query only.
    pub fn with_product_info(
        self,
        product_name: impl Into<String>,
        product_version: impl Into<String>,
    ) -> Self {
        Self {
            client: self.client.with_product_info(product_name, product_version),
            ..self
        }
    }

    /// Specify server side parameter for query.
    ///
    /// In queries, you can reference params as {name: type} e.g. {val: Int32}.
    pub fn param(mut self, name: &str, value: impl Serialize) -> Self {
        let mut param = String::from("");
        if let Err(err) = ser::write_param(&mut param, &value) {
            self.sql = SqlBuilder::Failed(format!("invalid param: {err}"));
            self
        } else {
            self.with_setting(format!("param_{name}"), param)
        }
    }
}

/// PulsusDB patch §6 (`PATCHES.md`): every URL parameter of a query
/// request, in the order it is sent — the response format, the database,
/// the compression flags, the client's settings, the LZ4 reply codec
/// (patch §5) and the roles — each passed to `f`.
fn visit_url_pairs(client: &Client, default_format: Option<&str>, mut f: impl FnMut(&str, &str)) {
    if let Some(format) = default_format {
        f(settings::DEFAULT_FORMAT, format);
    }

    if let Some(database) = &client.database {
        f(settings::DATABASE, database);
    }

    if client.compression.is_enabled() {
        #[cfg(feature = "zstd")]
        if matches!(client.compression, crate::Compression::Zstd(_)) {
            f(settings::ENABLE_HTTP_COMPRESSION, "1");
        } else {
            f(settings::COMPRESS, "1");
        }

        #[cfg(not(feature = "zstd"))]
        f(settings::COMPRESS, "1");
    }

    for (name, value) in &client.settings {
        f(name, value);
    }

    // PulsusDB patch §5 (`PATCHES.md`): `compress=1` replies are decoded
    // as LZ4 only, so name the codec rather than take the server's
    // default, which is ZSTD from ClickHouse 26.10. Appended after the
    // client's own settings so nothing can override it.
    let lz4_reply = client.compression.is_enabled();
    #[cfg(feature = "zstd")]
    let lz4_reply = lz4_reply && !matches!(client.compression, crate::Compression::Zstd(_));
    if lz4_reply {
        f(settings::NETWORK_COMPRESSION_METHOD, "lz4");
    }

    for role in &client.roles {
        f(settings::ROLE, role);
    }
}

/// The one owner of a fetch's `default_format`: names and types when the
/// client validates rows, else plain `RowBinary`.
fn response_format(client: &Client) -> &'static str {
    if client.get_validation() {
        formats::ROW_BINARY_WITH_NAMES_AND_TYPES
    } else {
        formats::ROW_BINARY
    }
}

/// PulsusDB patch §8 (`PATCHES.md`): the one order of a request's URL
/// parameters: [`visit_url_pairs`]' (patch §6, unchanged), then each
/// table's `<name>_structure` and `<name>_format`, in the tables' order.
fn visit_request_pairs(
    client: &Client,
    default_format: Option<&str>,
    tables: &[ExternalTable],
    mut f: impl FnMut(&str, &str),
) {
    visit_url_pairs(client, default_format, &mut f);
    for table in tables {
        f(&format!("{}_structure", table.name), table.structure);
        f(&format!("{}_format", table.name), table.format);
    }
}

/// PulsusDB patch §8: the multipart boundary of a request with tables, a
/// fixed ASCII string; [`check_tables`] refuses a request that holds it.
macro_rules! boundary {
    () => {
        "pulsusdb-external-tables-7f3c9a1e5b2d4c86"
    };
}
const BOUNDARY: &str = boundary!();
const MULTIPART_CONTENT_TYPE: &str = concat!("multipart/form-data; boundary=", boundary!());

/// PulsusDB patch §8: what a request with tables must hold before it is
/// sent or previewed. Without tables, nothing is checked. With tables, the
/// finished query is at most [`EXTERNAL_TABLES_QUERY_MAX`] bytes (the
/// server reads it as a form field), and neither it nor any table holds
/// the boundary.
fn check_tables(query: &str, tables: &[ExternalTable]) -> Result<()> {
    if tables.is_empty() {
        return Ok(());
    }
    if !fits_with_external_tables(query) {
        return Err(Error::InvalidParams(Box::new(QueryTooLongForTables(
            query.len(),
        ))));
    }
    let holds = |data: &[u8]| {
        data.windows(BOUNDARY.len())
            .any(|w| w == BOUNDARY.as_bytes())
    };
    if holds(query.as_bytes()) {
        return Err(Error::InvalidParams(
            "the query holds the multipart boundary".into(),
        ));
    }
    if let Some(table) = tables.iter().find(|t| holds(&t.data)) {
        return Err(Error::InvalidParams(
            format!("external table {} holds the multipart boundary", table.name).into(),
        ));
    }
    Ok(())
}

/// PulsusDB patch §8: a request body's frames: the `query` field's head,
/// the query, then each table's head and its bytes (moved, not copied),
/// then the closing line.
fn multipart_frames(query: String, tables: Vec<ExternalTable>) -> Vec<Bytes> {
    let mut frames = Vec::with_capacity(3 + 2 * tables.len());
    frames.push(Bytes::from(format!(
        "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"query\"\r\n\r\n"
    )));
    frames.push(Bytes::from(query));
    for table in tables {
        frames.push(Bytes::from(format!(
            "\r\n--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"{0}\"; \
             filename=\"{0}\"\r\nContent-Type: application/octet-stream\r\n\r\n",
            table.name
        )));
        frames.push(table.data);
    }
    frames.push(Bytes::from(format!("\r\n--{BOUNDARY}--\r\n")));
    frames
}

/// PulsusDB patch §8: the body of a request with tables, checked as
/// sending checks it; the test-support door in `_priv`.
pub(crate) fn multipart_body(query: String, tables: Vec<ExternalTable>) -> Result<RequestBody> {
    check_tables(&query, &tables)?;
    Ok(RequestBody::parts(multipart_frames(query, tables)))
}
