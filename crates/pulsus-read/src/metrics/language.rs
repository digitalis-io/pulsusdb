//! A query of a language that is asked through PromQL, answered by the
//! engine.

use pulsus_clickhouse::{ChError, ChRow};
use pulsus_costql::coverage::ReportedRow;
use pulsus_costql::errors::CostError;
use pulsus_costql::query::bills::BillRow;
use pulsus_costql::query::render::Statement;
use pulsus_costql::query::{Asking, BillTables, Next};
use pulsus_model::Tenant;
use pulsus_promql::Annotations;
use pulsus_promql::parser::Expr;

use super::compiled::Planned;
use super::exec::{
    MetricsEngine, QueryFacts, ReadMix, ReadSettings, ReadShape, SampleBudget, Sendable,
};
use super::explain::Trace;
use super::promql_recent::Kind;
use super::refresh::now_unix_ms;
use crate::languages::Language;
use crate::logql::error::ReadError;
use crate::logql::{ExactAnswer, QueryResult};

/// A language's statement as it is sent.
struct LinesRead {
    statement: Statement,
    most_rows_read: u64,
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

/// A row of the answer: a series' labels, its points as the numbers of their
/// windows and their amounts, and the first window in which a line lacks the
/// amount.
#[derive(Debug, clickhouse::Row, serde::Serialize, serde::Deserialize)]
struct LineRow {
    labels: Vec<String>,
    points: Vec<(u64, String)>,
    first_lacking: Option<u64>,
}

impl MetricsEngine {
    /// Answers a query of `language`: how far its sources have reported, which
    /// whole bills it is for, if it is for those, and then the costs, unless
    /// none can be in the answer.
    pub(super) async fn answer_language(
        &self,
        language: &'static Language,
        expr: &Expr,
        tenant: &Tenant,
        planned: Planned,
        mut explain: Option<&mut Trace>,
        facts: Option<&mut QueryFacts>,
    ) -> Result<(QueryResult, Annotations), ReadError> {
        let tables = self.bills.as_deref().ok_or(CostError::NotBuilt)?;
        let asking = Asking {
            tenant: tenant.as_str(),
            tables,
            asked_at: now_unix_ms() / 1_000,
        };
        let parameters = &self.wanted.parameters;
        let asked = (language.compile)(expr, &planned.plan, parameters, &asking)?;
        let sources = asked.sources();
        if let Some(trace) = explain.as_deref_mut() {
            trace.language(language.sources, sources, false);
        }
        // Its rows decide the next statement.
        self.lead();
        let mut rows: Vec<ReportedRow> = Vec::new();
        self.read_language(tables, sources.clone(), |row| {
            rows.push(row);
            Ok(())
        })
        .await?;
        let mut compiled = match asked.after_sources(rows)? {
            Next::Ready(compiled) => compiled,
            Next::Bills(question) => {
                let statement = question.statement();
                if let Some(trace) = explain.as_deref_mut() {
                    trace.language(language.bills, statement, false);
                }
                let mut bills: Vec<BillRow> = Vec::new();
                self.read_language(tables, statement.clone(), |row| {
                    bills.push(row);
                    Ok(())
                })
                .await?;
                question.compiled(bills)?
            }
        };
        let budget = SampleBudget::new(self.limits().max_samples());
        if let Some(costs) = compiled.statement().cloned() {
            if let Some(trace) = explain {
                trace.language(language.member, &costs, true);
            }
            self.read_language(tables, costs, |row: LineRow| {
                let points = compiled.take(row.labels, row.points, row.first_lacking)?;
                budget.charge(points).map_err(ReadError::QueryTooBroad)
            })
            .await?;
        }
        if let Some(facts) = facts {
            *facts = QueryFacts {
                charged_samples: budget.used(),
                plan: planned.facts(),
                reads: ReadMix::Unrouted,
                raw: false,
            };
        }
        let answer = compiled.answer(self.wanted.most_series);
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

    /// Reads a statement of a question; an error that means something to the
    /// language is its refusal.
    async fn read_language<Row: ChRow>(
        &self,
        tables: &BillTables,
        statement: Statement,
        each: impl FnMut(Row) -> Result<(), ReadError>,
    ) -> Result<(), ReadError> {
        let sent = self.outgoing(LinesRead {
            statement,
            most_rows_read: tables.most_rows_read,
        });
        let read = self.dispatch.fetch_each_with(sent, each).await;
        match &read {
            Err(ReadError::Clickhouse(ChError::Server { code, .. })) => {
                match tables.refusal(*code) {
                    Some(refusal) => Err(refusal.into()),
                    None => read,
                }
            }
            _ => read,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pulsus_model::Tenant;
    use pulsus_recent::promql::{PromqlStore, StoreConfig};

    use crate::metrics::compiled::{MemoryGate, MemoryMode};
    use crate::metrics::exec::read_settings_tests::engine;
    use crate::metrics::exec::{MetricQueryParams, plan_facts_of};
    use crate::metrics::promql_recent::RecentRoute;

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
}
