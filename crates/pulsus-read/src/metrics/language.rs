//! A query of a language that is asked through PromQL, answered by the
//! engine.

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
