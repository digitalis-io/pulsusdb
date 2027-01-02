//! A query of a language that is asked through PromQL, answered by the
//! engine.

use pulsus_clickhouse::ChError;
use pulsus_costql::errors::CostError;
use pulsus_costql::query::Asking;
use pulsus_model::Tenant;
use pulsus_promql::Annotations;
use pulsus_promql::parser::Expr;

use super::compiled::Planned;
use super::exec::{
    MetricsEngine, QueryFacts, ReadMix, ReadSettings, ReadShape, SampleBudget, Sendable,
};
use super::explain::Trace;
use super::promql_recent::Kind;
use crate::languages::Language;
use crate::logql::error::ReadError;
use crate::logql::{ExactAnswer, QueryResult};

/// A language's statement as it is sent.
struct LinesRead {
    sql: String,
    parameters: Vec<(String, String)>,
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
        &self.parameters
    }

    fn into_sql(self) -> String {
        self.sql
    }
}

/// A row of the answer: a series' labels, and its points as the numbers of
/// their windows and their amounts.
#[derive(Debug, clickhouse::Row, serde::Serialize, serde::Deserialize)]
struct LineRow {
    labels: Vec<String>,
    points: Vec<(u64, String)>,
}

impl MetricsEngine {
    /// Answers a query of `language` by one statement over the bills' lines.
    pub(super) async fn answer_language(
        &self,
        language: &'static Language,
        expr: &Expr,
        tenant: &Tenant,
        planned: Planned,
        explain: Option<&mut Trace>,
        facts: Option<&mut QueryFacts>,
    ) -> Result<(QueryResult, Annotations), ReadError> {
        let tables = self.bills.as_deref().ok_or(CostError::NotBuilt)?;
        let asking = Asking {
            tenant: tenant.as_str(),
            tables,
        };
        let parameters = &self.language_parameters;
        let mut compiled = (language.compile)(expr, &planned.plan, parameters, &asking)?;
        if let Some(trace) = explain {
            trace.language(language.member, compiled.sql(), compiled.parameters());
        }
        let sent = self.outgoing(LinesRead {
            sql: compiled.sql().to_owned(),
            parameters: compiled.parameters().to_vec(),
            most_rows_read: tables.most_rows_read,
        });
        let budget = SampleBudget::new(self.limits().max_samples());
        let read = self
            .dispatch
            .fetch_each_with(sent, |row: LineRow| {
                let points = compiled.take(row.labels, row.points)?;
                budget.charge(points).map_err(ReadError::QueryTooBroad)
            })
            .await;
        if let Err(ReadError::Clickhouse(ChError::Server { code, .. })) = &read
            && let Some(refusal) = compiled.refusal(*code)
        {
            return Err(refusal.into());
        }
        read?;
        if let Some(facts) = facts {
            *facts = QueryFacts {
                charged_samples: budget.used(),
                plan: planned.facts(),
                reads: ReadMix::Unrouted,
                raw: false,
            };
        }
        let answer = compiled.answer();
        let mut annotations = Annotations::new();
        for info in answer.infos {
            annotations.plain_info(info);
        }
        let answer = ExactAnswer {
            range: planned.kind == Kind::Range,
            series: answer.series,
            language,
            facts: answer.facts,
        };
        Ok((QueryResult::Exact(answer), annotations))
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
