//! Turns for other tasks during work that never waits.
//!
//! A read whose blocks are all cached returns at once, and rows computed in
//! memory never wait either. A query made of such work would run to its end
//! in one poll, holding its worker thread and, when that worker polls it, the
//! I/O driver every other request needs.
//!
//! So long work spends the task's cooperative budget (128 units a poll) as it
//! goes, and hands the thread back only once that runs out: loops spend one
//! unit per row with [`tokio::task::consume_budget`], and work done a batch at
//! a time spends for the whole batch with [`spend`]. So a batch is the most a
//! query computes without a chance to pause, and [`crate::cypher::Limits`]
//! sets how wide one is (512 rows on the server). The views requests read
//! through (transactions and the request read view) spend for every read. A
//! small query stays within one budget and never gives up its thread.

/// Batched items that cost as much as one unit of budget, so a task hands its
/// thread back about once every 2,048 of them.
pub(crate) const ITEMS_PER_UNIT: usize = 16;

/// Spends the running task's cooperative budget for a batch of `items`.
pub(crate) async fn spend(items: usize) {
    for _ in 0..items.div_ceil(ITEMS_PER_UNIT) {
        tokio::task::consume_budget().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt as _;

    #[tokio::test]
    async fn a_batch_hands_the_thread_back_once_its_budget_is_spent() {
        // Each `now_or_never` below polls within this test's own budget.
        for (items, finishes) in [(0, true), (1, true), (512, true), (1 << 20, false)] {
            tokio::task::yield_now().await;
            assert_eq!(
                spend(items).now_or_never().is_some(),
                finishes,
                "{items} items"
            );
        }
    }
}
