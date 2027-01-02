//! A query of a language that is asked through PromQL, answered by the
//! engine.

use std::sync::{Mutex, PoisonError};

use pulsus_carbonql::query::figures::{self, FigureRow};
use pulsus_carbonql::query::question::{Filters, SourceRow, UnreadPattern};
use pulsus_carbonql::query::render::Asking;
use pulsus_clickhouse::{ChError, ChRow};
use pulsus_costql::coverage::ReportedRow;
use pulsus_costql::query::bills::BillRow;
use pulsus_costql::query::{BillTables, Next};
use pulsus_language::answer::Answer;
use pulsus_language::error::{Code, LanguageError};
use pulsus_language::form::Asked;
use pulsus_language::lists::{Labels, ListRead, Picked, Wanted};
use pulsus_language::statement::Statement;
use pulsus_model::Tenant;
use pulsus_promql::parser::Expr;
use pulsus_promql::{Annotations, PromqlError};

use super::compiled::Planned;
use super::exec::{
    MetricsEngine, QueryFacts, ReadMix, ReadSettings, ReadShape, SampleBudget, Sendable,
};
use super::explain::Trace;
use super::matcher::{DataWindow, DiscoveryFilter};
use super::promql_recent::Kind;
use super::re2_authority::InvalidRegex;
use super::series::name_accepts;
use crate::languages::{Language, LanguageTables, picked};
use crate::logql::error::ReadError;
use crate::logql::{ExactAnswer, QueryResult};

/// A language's statement as it is sent.
struct LinesRead {
    statement: Statement,
    most_rows_read: Option<u64>,
}

impl Sendable for LinesRead {
    fn settings(&self) -> ReadSettings {
        ReadSettings {
            shape: ReadShape::Lines {
                most_rows_read: self.most_rows_read,
            },
            lag_guard: true,
            grid_functions: false,
            groups: false,
        }
    }

    fn parameters(&self) -> &[(String, String)] {
        &self.statement.parameters
    }

    fn into_sql(self) -> String {
        self.statement.sql
    }
}

/// A language's statement, and what is particular to it.
pub(crate) struct Sent<'a> {
    /// Its name in `explain`.
    pub(crate) stage: &'static str,
    pub(crate) statement: &'a Statement,
    /// Whether its rows decide what is sent next.
    pub(crate) leads: bool,
    /// `None`: there is no limit of its own.
    pub(crate) most_rows_read: Option<u64>,
    /// What an error of ClickHouse means to the language, by its code;
    /// `None` for one that every query is answered alike.
    pub(crate) refusal: &'a (dyn Fn(i32) -> Option<LanguageError> + Sync),
}

/// The only way in which a language reads.
pub struct Reading<'a> {
    engine: &'a MetricsEngine,
    explain: Mutex<Option<&'a mut Trace>>,
    budget: SampleBudget,
}

impl<'a> Reading<'a> {
    fn new(engine: &'a MetricsEngine, explain: Option<&'a mut Trace>) -> Reading<'a> {
        Reading {
            engine,
            explain: Mutex::new(explain),
            budget: SampleBudget::new(engine.limits().max_samples()),
        }
    }

    pub(crate) fn tables(&self) -> &LanguageTables {
        &self.engine.language_tables
    }

    /// Sends a statement and hands each row to `take`, which says how many
    /// points of the answer it makes. An error of `take` ends the read. When
    /// only an explain was asked nothing is sent, and the error says so.
    pub(crate) async fn each<Row: ChRow>(
        &self,
        sent: Sent<'_>,
        mut take: impl FnMut(Row) -> Result<u64, ReadError>,
    ) -> Result<(), ReadError> {
        {
            let mut explain = self.explain.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(trace) = explain.as_deref_mut() {
                trace.language(sent.stage, sent.statement);
            }
        }
        if sent.leads {
            self.engine.lead();
        }
        let outgoing = self.engine.outgoing(LinesRead {
            statement: sent.statement.clone(),
            most_rows_read: sent.most_rows_read,
        });
        let each = |row| {
            let points = take(row)?;
            self.budget.charge(points).map_err(ReadError::QueryTooBroad)
        };
        let read = self.engine.dispatch.fetch_each_with(outgoing, each).await;
        let refusal = match &read {
            Err(ReadError::Clickhouse(failure)) => refused(failure, sent.refusal),
            _ => None,
        };
        refusal.map_or(read, |refusal| Err(refusal.into()))
    }
}

/// What a failure of ClickHouse means to a language: what it says of the code
/// itself, and else that the server cannot be read now if that is what failed.
fn refused(
    failure: &ChError,
    of_language: &(dyn Fn(i32) -> Option<LanguageError> + Sync),
) -> Option<LanguageError> {
    let own = match failure {
        ChError::Server { code, .. } => of_language(*code),
        _ => None,
    };
    let is_lost = own.is_none() && failure.is_server_failure();
    let lost = || LanguageError::new(Code::SourceUnavailable, format!("{failure}; send it again"));
    own.or_else(|| is_lost.then(lost))
}

/// A row of the costs: a series' labels, its points as the numbers of their
/// windows and their amounts, and the first window in which a line lacks the
/// amount.
#[derive(Debug, clickhouse::Row, serde::Serialize, serde::Deserialize)]
struct LineRow {
    labels: Vec<String>,
    points: Vec<(u64, String)>,
    first_lacking: Option<u64>,
}

fn of_cost<'a>(
    stage: &'static str,
    statement: &'a Statement,
    tables: &BillTables,
    refusal: &'a (dyn Fn(i32) -> Option<LanguageError> + Sync),
) -> Sent<'a> {
    Sent {
        stage,
        statement,
        leads: true,
        most_rows_read: Some(tables.most_rows_read),
        refusal,
    }
}

/// What something costs: how far its sources have reported, which whole bills
/// it is for, if it is for those, and then the costs, unless none can be in
/// the answer.
pub(crate) async fn answer_cost(
    reading: &Reading<'_>,
    asked: &Asked<'_>,
) -> Result<Answer, ReadError> {
    let tables = reading.tables().bills()?;
    let question = pulsus_costql::query::compile(asked, tables)?;
    let refusal = |code| tables.refusal(code);
    let mut rows: Vec<ReportedRow> = Vec::new();
    let sources = of_cost("cost_sources", question.sources(), tables, &refusal);
    reading
        .each(sources, |row| {
            rows.push(row);
            Ok(0)
        })
        .await?;
    let mut compiled = match question.after_sources(rows)? {
        Next::Ready(compiled) => compiled,
        Next::Bills(question) => {
            let mut bills: Vec<BillRow> = Vec::new();
            reading
                .each(
                    of_cost("cost_bills", question.statement(), tables, &refusal),
                    |row| {
                        bills.push(row);
                        Ok(0)
                    },
                )
                .await?;
            question.compiled(bills)?
        }
    };
    if let Some(costs) = compiled.statement().cloned() {
        reading
            .each(of_cost("cost", &costs, tables, &refusal), |row: LineRow| {
                Ok(compiled.take(row.labels, row.points, row.first_lacking)?)
            })
            .await?;
    }
    Ok(compiled.answer(asked.most_series))
}

/// What was emitted: who has delivered what, and then the figures of the
/// deliveries that count, unless there are none.
pub(crate) async fn answer_carbon(
    reading: &Reading<'_>,
    asked: &Asked<'_>,
) -> Result<Answer, ReadError> {
    let form = pulsus_carbonql::query::read(asked)?;
    let matchers = &form.selector.matchers;
    let filters = Filters::new(matchers).map_err(|UnreadPattern { pattern, error }| {
        let invalid = InvalidRegex {
            pattern: &pattern,
            refused: &error,
        };
        let detail = invalid.to_string();
        ReadError::Promql(PromqlError::InvalidRegexMatcher { detail })
    })?;
    let tables = reading
        .tables()
        .carbon
        .as_ref()
        .ok_or_else(figures::not_built)?;
    let asking = Asking {
        tenant: asked.tenant,
        tables,
    };
    let question = match pulsus_carbonql::query::Asked::new(asked, &form, filters, asking) {
        Ok(question) => question,
        // No statement is sent that would fail without the tables.
        Err(_) if tables.are_missing => return Err(figures::not_built().into()),
        Err(answer) => return Ok(answer),
    };
    let sent = |stage, statement| Sent {
        stage,
        statement,
        leads: true,
        most_rows_read: None,
        refusal: &figures::refusal,
    };
    let mut sources: Vec<SourceRow> = Vec::new();
    let deliveries = question.deliveries_found();
    reading
        .each(sent("carbon_deliveries", &deliveries), |row| {
            sources.push(row);
            Ok(0)
        })
        .await?;
    let compiled = question.compiled(&sources)?;
    let Some(kilograms) = compiled.kilograms() else {
        return Ok(compiled.answer(None, asked.most_series)?);
    };
    let mut rows: Vec<FigureRow> = Vec::new();
    reading
        .each(sent("carbon", &kilograms), |row: FigureRow| {
            // Each series is one point.
            let points = u64::from(row.whole == 0);
            rows.push(row);
            Ok(points)
        })
        .await?;
    Ok(compiled.answer(Some(rows), asked.most_series)?)
}

/// Whether `filter` lets a series with this name pass, its labels aside.
pub(crate) fn accepts(filter: &DiscoveryFilter, name: &str) -> Result<bool, ReadError> {
    let only = filter.metric_name.as_deref();
    Ok(only.is_none_or(|only| only == name) && name_accepts(name, &filter.name_matchers)?)
}

/// The lists of the languages' names that a request for a picker means,
/// before anything is read.
#[derive(Debug, Default)]
pub(super) struct Lists {
    /// The lists by the statement that reads them.
    by_statement: Vec<(&'static Language, Statement, Vec<ListRead>)>,
}

/// What they gave.
#[derive(Debug, Default)]
pub(super) struct ListsRead {
    pub(super) entries: Vec<Vec<Labels>>,
    /// How many entries may be in the answer.
    pub(super) cap: usize,
    /// The labels that the names have whatever is stored.
    pub(super) own: Vec<&'static str>,
    /// The text that is no value if there is no other.
    pub(super) alone: Option<&'static str>,
}

impl ListsRead {
    /// The entries, each of which is one text.
    pub(super) fn texts(&mut self) -> Vec<Vec<String>> {
        let entries = std::mem::take(&mut self.entries);
        let text = |labels: Labels| labels.into_iter().map(|(_, text)| text);
        let texts = entries.into_iter();
        texts
            .map(|read| read.into_iter().flat_map(text).collect())
            .collect()
    }
}

/// A row of a list: what its labels hold, by their numbers.
#[derive(Debug, clickhouse::Row, serde::Serialize, serde::Deserialize)]
struct ListRow {
    entry: Vec<(u8, String)>,
}

impl MetricsEngine {
    /// What `filters` ask of the languages that `tenant` can ask, or why it
    /// is refused.
    pub(super) fn lists(
        &self,
        tenant: &Tenant,
        filters: &[DiscoveryFilter],
        wanted: Wanted<'_>,
        window: DataWindow,
        limit: Option<usize>,
    ) -> Result<Lists, ReadError> {
        let mut lists = Lists::default();
        let languages = self.language_tenants.languages_of(tenant);
        for (language, name, filter) in picked(filters, &languages)? {
            let parameters = language.own(&self.sent_to_language.parameters);
            let asked = Picked {
                name,
                filters: &filter.matchers,
                wanted,
                from: window.start_ms,
                until: window.end_ms,
                at_most: limit,
                parameters: &parameters,
            };
            let list = language.pickers.list;
            let Some(read) = list(&asked, tenant.as_str(), &self.language_tables)? else {
                continue;
            };
            let mut sent = lists.by_statement.iter_mut();
            match sent.find(|(_, statement, _)| *statement == read.statement) {
                Some((_, _, reads)) => reads.push(read),
                None => {
                    let statement = read.statement.clone();
                    lists.by_statement.push((language, statement, vec![read]));
                }
            }
        }
        Ok(lists)
    }

    /// Sends each statement of `lists`, all at once.
    pub(super) async fn read_lists(&self, lists: &Lists) -> Result<ListsRead, ReadError> {
        let reading = Reading::new(self, None);
        let reads = lists.by_statement.iter();
        let reads = reads.map(|(language, statement, reads)| {
            let most_rows_read = reads.iter().map(|read| read.most_rows_read).min();
            let reading = &reading;
            async move {
                let refusal = |code| (language.pickers.refusal)(reading.tables(), code);
                let sent = Sent {
                    stage: "lists",
                    statement,
                    leads: false,
                    most_rows_read,
                    refusal: &refusal,
                };
                let mut rows = Vec::new();
                let take = |row: ListRow| {
                    rows.push(row.entry);
                    Ok(0)
                };
                reading.each(sent, take).await?;
                Ok::<_, ReadError>(rows)
            }
        });
        let rows = futures::future::try_join_all(reads).await?;
        let mut read = ListsRead::default();
        for ((_, _, lists), rows) in lists.by_statement.iter().zip(&rows) {
            for list in lists {
                read.entries.push(list.listed(rows));
                read.cap = read.cap.max(list.most_entries);
                read.own.extend(&list.own);
                read.alone = read.alone.or(list.alone);
            }
        }
        Ok(read)
    }

    /// Answers a query of `language`.
    pub(super) async fn answer_language(
        &self,
        language: &'static Language,
        expr: &Expr,
        tenant: &Tenant,
        planned: Planned,
        explain: Option<&mut Trace>,
        facts: Option<&mut QueryFacts>,
    ) -> Result<(QueryResult, Annotations), ReadError> {
        let reading = Reading::new(self, explain);
        let parameters = language.own(&self.sent_to_language.parameters);
        let asked = Asked {
            expr,
            plan: &planned.plan,
            parameters: &parameters,
            tenant: tenant.as_str(),
            now_ms: self.sent_to_language.now_ms,
            most_series: self.sent_to_language.most_series,
        };
        let answer = (language.answer)(&reading, &asked).await?;
        if let Some(facts) = facts {
            *facts = QueryFacts {
                charged_samples: reading.budget.used(),
                plan: planned.facts(),
                reads: ReadMix::Unrouted,
                raw: false,
            };
        }
        let mut annotations = Annotations::new();
        for warning in answer.warnings {
            annotations.plain_warning(warning);
        }
        for info in answer.infos {
            annotations.plain_info(info);
        }
        let answer = ExactAnswer {
            range: planned.kind == Kind::Range,
            series: answer.series,
            language,
            facts: answer.facts,
            cut: answer.cut,
        };
        Ok((QueryResult::Exact(answer), annotations))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pulsus_carbonql::query::render::CarbonTables;
    use pulsus_recent::promql::{PromqlStore, StoreConfig};

    use super::*;
    use crate::languages::LanguageRequest;
    use crate::logql::TooBroadReason;
    use crate::logql::explain::PlanExplain;

    use crate::metrics::compiled::{MemoryGate, MemoryMode};
    use crate::metrics::exec::read_settings_tests::engine;
    use crate::metrics::exec::{MetricQueryParams, plan_facts_of};
    use crate::metrics::explain::STOPPED_ENTRY;
    use crate::metrics::labels::LabelCache;
    use crate::metrics::pass_failure_tests::{cache_config, stub_client};
    use crate::metrics::promql_recent::RecentRoute;
    use crate::metrics::read_cache_stub_tests::metrics_config;
    use crate::metrics::stub_server::{Mode, Reply, StubServer};

    /// T10: a cost query's points are kept nowhere and read from no memory.
    #[tokio::test]
    async fn no_cache_and_no_memory() {
        let engine = engine(false).await;
        let store = PromqlStore::new(StoreConfig {
            budget_bytes: 1 << 20,
            started_ms: 0,
        });
        let route = Arc::new(RecentRoute::new(Arc::new(store), 4, 1 << 20, 1 << 20, None));
        let tenant = Tenant::from_header(None, false).expect("no header is the empty tenant");
        let params = MetricQueryParams {
            start_ms: 1_796_083_200_000,
            end_ms: 1_796_083_200_000,
            step_ms: 0,
            peer_view: None,
        };
        for (query, is_cost) in [
            ("sum_over_time(costql:effective[1d])", true),
            ("sum_over_time(up[1d])", false),
        ] {
            let expr = pulsus_promql::parse(query).expect("it parses");
            let whole = engine.compile_whole(&expr, &params);
            let mode = MemoryMode::Serve(&route);
            let front = engine.compile_front(&tenant, &expr, &whole, &params, mode);
            let Ok(planned) = &front.planned else {
                panic!("{query} is not planned");
            };
            assert_eq!(
                plan_facts_of(&planned.plan).shape_allowed,
                !is_cost,
                "{query}"
            );
            let no_selector = matches!(front.memory, MemoryGate::NoSelector);
            assert_eq!(no_selector, is_cost, "{query}");
        }
    }

    /// What a language in this test sends, in its order.
    const THREE: [&str; 3] = ["first", "second", "third"];
    const TOO_LATE: i32 = 159;

    /// A language that sends three statements; `take` is given each row's
    /// place.
    async fn three(
        reading: &Reading<'_>,
        take: impl Fn(&str) -> Result<u64, ReadError>,
    ) -> Result<(), ReadError> {
        let too_late = |code| {
            let refused = LanguageError::new(Code::SourceUnavailable, "too late");
            (code == TOO_LATE).then_some(refused)
        };
        for stage in THREE {
            let statement = Statement {
                sql: format!("SELECT '{stage}' AS place"),
                parameters: vec![("tenant".to_owned(), "t1".to_owned())],
            };
            let sent = Sent {
                stage,
                statement: &statement,
                leads: true,
                most_rows_read: None,
                refusal: &too_late,
            };
            let each = |row: PlaceRow| take(&row.place);
            reading.each(sent, each).await?;
        }
        Ok(())
    }

    #[derive(Debug, clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct PlaceRow {
        place: String,
    }

    /// A-T4.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_language_of_three_statements() {
        let row_of = |place: &str| Reply::Strings("place", vec![place.to_owned()]);
        let answering = || Mode::Script(THREE.map(row_of).to_vec());
        let engine_over = async |server: &StubServer| {
            let cache = LabelCache::new(stub_client(&[server]).await, cache_config());
            MetricsEngine::new(
                stub_client(&[server]).await,
                Arc::new(cache),
                metrics_config(),
            )
        };
        let stages_of = |explain: &PlanExplain| -> Vec<&str> {
            explain.stages.iter().map(|stage| stage.name).collect()
        };

        let server = StubServer::start(answering());
        let engine = engine_over(&server).await;
        let mut trace = Trace::new();
        let mut reading = Reading::new(&engine, Some(&mut trace));
        reading.budget = SampleBudget::new(6);
        let places = Mutex::new(Vec::new());
        let take = |place: &str| {
            places.lock().expect("no panic").push(place.to_owned());
            Ok(2)
        };
        three(&reading, take).await.expect("three answers");
        assert_eq!(reading.budget.used(), 6);
        assert_eq!(*places.lock().expect("no panic"), THREE);
        assert_eq!(stages_of(&trace.finish()), THREE);

        // Only the first is known when nothing may be sent.
        let server = StubServer::start(answering());
        let engine = engine_over(&server).await.explain_only();
        let mut trace = Trace::new();
        let reading = Reading::new(&engine, Some(&mut trace));
        let asked = three(&reading, |_| Ok(0)).await;
        assert!(matches!(
            asked,
            Err(ReadError::Clickhouse(ChError::NotSent))
        ));
        let explain = trace.finish_unsent(false, true);
        assert_eq!(stages_of(&explain), ["first"]);
        assert_eq!(explain.undetermined, [STOPPED_ENTRY]);
        assert!(engine.take_explain_only().lead);
        assert_eq!(server.requests(), [""; 0]);

        // Rows of 2 points, and no more than 3 allowed; an error of `take`.
        let server = StubServer::start(answering());
        let engine = engine_over(&server).await;
        let mut reading = Reading::new(&engine, None);
        reading.budget = SampleBudget::new(3);
        let asked = three(&reading, |_| Ok(2)).await;
        let is_too_many = matches!(
            asked,
            Err(ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                cap: 3
            }))
        );
        assert!(is_too_many, "{asked:?}");
        assert_eq!(server.requests().len(), 2);

        let server = StubServer::start(answering());
        let engine = engine_over(&server).await;
        let refused = || LanguageError::new(Code::NumericOverflow, "too much");
        let reading = Reading::new(&engine, None);
        let asked = three(&reading, |_| Err(refused().into())).await;
        assert!(matches!(asked, Err(ReadError::Language(found)) if found == refused()));
        assert_eq!(server.requests().len(), 1);

        // An error of the server that means something to the language.
        for (code, is_refusal) in [(TOO_LATE, true), (60, false), (210, true)] {
            let server = StubServer::start(Mode::Code(code));
            let engine = engine_over(&server).await;
            let asked = three(&Reading::new(&engine, None), |_| Ok(0)).await;
            let found = match &asked {
                Err(ReadError::Language(_)) => true,
                Err(ReadError::Clickhouse(ChError::Server { code: own, .. })) if *own == code => {
                    false
                }
                _ => panic!("{code}: {asked:?}"),
            };
            assert_eq!(found, is_refusal, "{code}: {asked:?}");
        }
    }

    /// What a question of emissions over ten days of November is answered
    /// when nothing may be sent.
    async fn refused_at_once(filter: &str, are_missing: bool) -> ReadError {
        let server = StubServer::start(Mode::Code(210));
        let cache = LabelCache::new(stub_client(&[&server]).await, cache_config());
        let client = stub_client(&[&server]).await;
        let tables = LanguageTables {
            cost: None,
            carbon: Some(CarbonTables {
                database: "d".to_owned(),
                cluster: None,
                rows: "carbon_rows".to_owned(),
                most_series: 10,
                are_missing,
            }),
        };
        let until_ms = 1_795_132_800_000;
        let engine = MetricsEngine::new(client, Arc::new(cache), metrics_config())
            .with_language_tables(tables)
            .with_language_request(LanguageRequest {
                now_ms: until_ms + 86_400_000,
                ..LanguageRequest::default()
            });
        let query = format!("sum_over_time(carbonql:emissions{{{filter}}}[10d])");
        let expr = pulsus_promql::parse(&query).expect("it parses");
        let params = MetricQueryParams {
            start_ms: until_ms,
            end_ms: until_ms,
            step_ms: 0,
            peer_view: None,
        };
        let tenant = Tenant::from_header(None, false).expect("no header is the empty tenant");
        let asked = engine.query(&tenant, &expr, &params).await;
        assert_eq!(server.requests(), [""; 0]);
        asked.expect_err("it is refused")
    }

    /// The same refusal as a question that sends a statement gets.
    #[tokio::test]
    async fn missing_tables_are_told_when_nothing_is_read() {
        let refused = refused_at_once("", true).await;
        assert!(
            matches!(&refused, ReadError::Language(found) if *found == figures::not_built()),
            "{refused:?}"
        );
    }

    /// The memory for a pattern is checked before it is compiled, and a
    /// refusal quotes the pattern as it was written.
    #[tokio::test]
    async fn a_pattern_is_compiled_within_its_bound() {
        // Its program is small, and what it is made from is not.
        let pattern = format!("(?i){}", r"[\p{L}\P{L}]".repeat(400));
        let filter = format!("provider=~{pattern:?}");
        let refused = refused_at_once(&filter, false).await;
        let ReadError::Promql(PromqlError::InvalidRegexMatcher { detail }) = &refused else {
            panic!("{refused:?}");
        };
        let begins = format!("^(?:{pattern})$, error: expression too large: ");
        assert!(detail.starts_with(&begins), "{detail:.100}");
    }
}
