//! Requests run side by side, each on a thread of its own.
//!
//! A test process decodes a request's rows itself, unoptimized, and often
//! needs longer for it than the server for the statement. Futures polled
//! together in one task share one thread, so they wait for each other's rows;
//! here each has its own.

use std::sync::atomic::{AtomicUsize, Ordering};

/// `run` on each of `items`, `at_once` at a time; the results in the items'
/// order. Needs the multi-thread runtime.
pub async fn side_by_side<Item: Sync, Out: Send>(
    items: &[Item],
    at_once: usize,
    run: impl AsyncFn(&Item) -> Out + Sync,
) -> Vec<Out> {
    let next = AtomicUsize::new(0);
    let runtime = tokio::runtime::Handle::current();
    let work = || {
        runtime.block_on(async {
            let mut done = Vec::new();
            loop {
                let at = next.fetch_add(1, Ordering::Relaxed);
                let Some(item) = items.get(at) else {
                    return done;
                };
                done.push((at, run(item).await));
            }
        })
    };
    let mut done: Vec<(usize, Out)> = tokio::task::block_in_place(|| {
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..at_once.min(items.len()))
                .map(|_| scope.spawn(work))
                .collect();
            workers
                .into_iter()
                .flat_map(|worker| {
                    worker
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
                .collect()
        })
    });
    done.sort_by_key(|(at, _)| *at);
    done.into_iter().map(|(_, out)| out).collect()
}
