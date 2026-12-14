//! Analyses of unpublished text that text searches reuse.
//!
//! A text search overlays every unpublished document of its partition: it
//! analyzes each one for exact BM25 statistics and scores it from that
//! analysis. Under sustained ingest nearly all of them were already pending
//! for the previous search, so [`PendingTextAnalyses`] keeps their analyses
//! keyed by the queued operation that carries them.
//!
//! # Exactness
//!
//! A queued operation's payload is immutable and its random 121-bit ID is
//! never reused, and one generation, which the queue target names, has one
//! analyzer, so a cached analysis is exactly what analyzing the operation's
//! text again would produce. Nothing invalidates an entry: publication,
//! supersession, a rebuilt generation, or a dropped index only make it
//! unreachable, since no later search selects its operation. Searches still
//! compare each reused analysis's text with the queued text and fail closed
//! on a mismatch.
//!
//! # Memory
//!
//! Per generation queue and partition the cache holds the analyses of the
//! latest selection a strong search analyzed there: each such search
//! replaces the partition's entries, dropping operations publication
//! acknowledged or a newer write superseded since. Least recently used
//! partitions give up analyses, only as many as a replacement needs, to keep
//! the bytes their analyses were charged within the budget, one strong
//! search's bound. The index worker also drops a generation's entries once
//! nothing of it stays queued, and a strong search that finds its queue
//! empty does too, so a published or dropped index keeps none. A search that
//! read its queue before such a drop never caches its selection again
//! ([`CacheInstant`]); one whose view predates the drop but that read the
//! queue after it may, until its partition's next strong search or an
//! eviction drops it. Nothing here is persisted, so a restart or an eviction
//! only costs the next search its analysis again.
//!
//! Strong searches analyze what the cache lacks one at a time
//! ([`PendingTextAnalyses::analyzing`]) and score documents from these
//! analyses without copying them, so however many run at once their
//! committed text takes about two bounds of analyses: one cached, one being
//! analyzed. A search also keeps what it read until it finishes, even
//! analyses evicted meanwhile, and its write transaction's own documents,
//! which are never cached.

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU64;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::encoding::v2::values::indexes::operation_queue::QueuedOperationId;
use crate::index_lifecycle::queue::QueueTarget;
use crate::index_lifecycle::work::TextPartition;

use super::IndexedTextAnalysis;

/// Analyses of one partition's queued text, by queued operation.
pub(crate) type PartitionAnalyses = HashMap<QueuedOperationId, Arc<IndexedTextAnalysis>>;

/// Targets whose latest forget the cache remembers; forgetting one more
/// forgets them all at once ([`CacheState::forgotten_before`]).
const FORGOTTEN_TARGETS: usize = 4_096;

/// When a search read the queue whose analyses it may cache, on one
/// [`PendingTextAnalyses`]'s clock ([`PendingTextAnalyses::now`]).
///
/// A replacement read before its target was last forgotten
/// ([`PendingTextAnalyses::forget`]) caches nothing: that selection names
/// operations publication drained, which no later search selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CacheInstant(u64);

impl CacheInstant {
    /// Before anything any cache did, for fixtures that never forget.
    #[cfg(test)]
    pub(crate) const ORIGIN: Self = Self(0);
}

/// Shared analyses of queued text, bounded by the bytes their analysis
/// charged ([`IndexedTextAnalysis::retained_bytes`]).
#[derive(Debug)]
pub(crate) struct PendingTextAnalyses {
    budget: NonZeroU64,
    state: Mutex<CacheState>,
    /// Held by the one strong search analyzing text the cache lacks.
    analyzing: Arc<tokio::sync::Mutex<()>>,
    /// Analyses searches made afresh, for tests that follow them.
    #[cfg(test)]
    analyzed: std::sync::atomic::AtomicUsize,
    /// Cached analyses searches reused, for tests that follow them.
    #[cfg(test)]
    reused: std::sync::atomic::AtomicUsize,
    /// Held by tests that pause searches after their next fresh analysis.
    #[cfg(test)]
    paused: tokio::sync::Mutex<()>,
}

#[derive(Debug, Default)]
struct CacheState {
    /// Charged bytes of every cached analysis.
    held: u64,
    /// Last recency stamp handed out.
    clock: u64,
    targets: HashMap<QueueTarget, HashMap<TextPartition, CachedPartition>>,
    /// Every cached partition by its recency stamp, least recent first.
    recency: BTreeMap<u64, (QueueTarget, TextPartition)>,
    /// Stamp of each remembered target's latest forget.
    forgotten: HashMap<QueueTarget, u64>,
    /// Stamp at which `forgotten` last overflowed and was cleared: every
    /// target counts as forgotten then.
    forgotten_floor: u64,
}

#[derive(Debug)]
struct CachedPartition {
    /// Recency stamp, also this partition's key in `recency`.
    used: u64,
    /// Charged bytes of `analyses`.
    bytes: u64,
    /// Shared with searches reading it, so a lookup holds the lock only to
    /// clone it.
    analyses: Arc<PartitionAnalyses>,
}

impl CacheState {
    fn stamp(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// Whether `target` was forgotten after `read`. Past
    /// [`FORGOTTEN_TARGETS`] remembered targets, every read before the
    /// overflow counts as forgotten, which costs only those searches their
    /// caching.
    fn forgotten_before(&self, target: QueueTarget, read: CacheInstant) -> bool {
        read.0 < self.forgotten_floor
            || self
                .forgotten
                .get(&target)
                .is_some_and(|forgot| *forgot > read.0)
    }

    /// Removes `target`'s `partition`, releasing its bytes, and returns it so
    /// the caller frees it after unlocking.
    fn remove(
        &mut self,
        target: QueueTarget,
        partition: &TextPartition,
    ) -> Option<CachedPartition> {
        let partitions = self.targets.get_mut(&target)?;
        let removed = partitions.remove(partition)?;
        if partitions.is_empty() {
            self.targets.remove(&target);
        }
        self.release(&removed);
        Some(removed)
    }

    fn release(&mut self, removed: &CachedPartition) {
        self.held -= removed.bytes;
        self.recency
            .remove(&removed.used)
            .expect("every cached partition has a recency stamp");
    }

    /// Releases at least `excess` bytes of `target`'s `partition`, dropping
    /// its analyses in no particular order and keeping the rest, or the whole
    /// partition when nothing would be left. Returns what it replaced so the
    /// caller frees it after unlocking.
    fn shed(
        &mut self,
        target: QueueTarget,
        partition: &TextPartition,
        excess: u64,
    ) -> Option<Arc<PartitionAnalyses>> {
        let cached = self.targets.get_mut(&target)?.get_mut(partition)?;
        let mut dropped = 0;
        let kept = cached
            .analyses
            .iter()
            .filter(|(_, analysis)| {
                let keep = dropped >= excess;
                if !keep {
                    dropped += analysis.retained_bytes();
                }
                keep
            })
            .map(|(operation, analysis)| (*operation, Arc::clone(analysis)))
            .collect::<PartitionAnalyses>();
        if kept.is_empty() {
            return self
                .remove(target, partition)
                .map(|removed| removed.analyses);
        }
        cached.bytes -= dropped;
        let shed = std::mem::replace(&mut cached.analyses, Arc::new(kept));
        self.held -= dropped;
        Some(shed)
    }
}

impl PendingTextAnalyses {
    /// Holds analyses charged at most `budget` bytes in total.
    pub(crate) fn new(budget: NonZeroU64) -> Self {
        Self {
            budget,
            state: Mutex::new(CacheState::default()),
            analyzing: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(test)]
            analyzed: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            reused: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            paused: tokio::sync::Mutex::new(()),
        }
    }

    /// Waits for the turn to analyze text the cache lacks, held until the
    /// returned guard drops.
    ///
    /// Strong searches take turns, in arrival order, so analysis of unpublished
    /// text in progress stays within one strong search's bound however many
    /// search at once, and a search that waited finds what the one before it
    /// analyzed already cached. The guard is owned so the analysis it admits
    /// can hold it on the blocking pool until that analysis stops and
    /// caches what it analyzed, even after its request stopped awaiting it.
    /// Reading and replacing entries never waits.
    pub(crate) async fn analyzing(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.analyzing).lock_owned().await
    }

    /// The current instant, for a search about to read the queue whose
    /// analyses it may cache ([`Self::replace`]).
    pub(crate) fn now(&self) -> CacheInstant {
        CacheInstant(self.state.lock().clock)
    }

    /// Returns the analyses cached for `target`'s `partition`, if any, and
    /// marks the partition used.
    pub(crate) fn get(
        &self,
        target: QueueTarget,
        partition: &TextPartition,
    ) -> Option<Arc<PartitionAnalyses>> {
        let mut state = self.state.lock();
        let stamp = state.stamp();
        let state = &mut *state;
        let cached = state.targets.get_mut(&target)?.get_mut(partition)?;
        let key = state
            .recency
            .remove(&cached.used)
            .expect("every cached partition has a recency stamp");
        state.recency.insert(stamp, key);
        cached.used = stamp;
        Some(Arc::clone(&cached.analyses))
    }

    /// Replaces the analyses cached for `target`'s `partition` with exactly
    /// `analyses`, the partition's committed selection as one strong search
    /// that read its queue at `read` analyzed it.
    ///
    /// Other partitions give up analyses, least recently used first and
    /// each only as many as the new entries still need, until those fit the
    /// budget: partitions whose backlogs together exceed it then reanalyze
    /// only the excess. Entries that alone exceed the budget, or an empty
    /// selection, leave the partition uncached and evict nothing else. A
    /// selection read before `target` was last forgotten changes nothing.
    pub(crate) fn replace(
        &self,
        target: QueueTarget,
        partition: &TextPartition,
        analyses: PartitionAnalyses,
        read: CacheInstant,
    ) {
        let bytes = analyses
            .values()
            .map(|analysis| analysis.retained_bytes())
            .fold(0, u64::saturating_add);
        let mut state = self.state.lock();
        // The guard drops before `analyses`, which is freed unlocked.
        if state.forgotten_before(target, read) {
            return;
        }
        let mut freed = state
            .remove(target, partition)
            .map(|removed| removed.analyses)
            .into_iter()
            .collect::<Vec<_>>();
        if !analyses.is_empty() && bytes <= self.budget.get() {
            while state.held + bytes > self.budget.get() {
                let excess = state.held + bytes - self.budget.get();
                let (oldest_target, oldest_partition) = state
                    .recency
                    .first_key_value()
                    .map(|(_, key)| key.clone())
                    .expect("held bytes belong to a cached partition");
                freed.extend(state.shed(oldest_target, &oldest_partition, excess));
            }
            let used = state.stamp();
            state.held += bytes;
            state.recency.insert(used, (target, partition.clone()));
            state.targets.entry(target).or_default().insert(
                partition.clone(),
                CachedPartition {
                    used,
                    bytes,
                    analyses: Arc::new(analyses),
                },
            );
        }
        drop(state);
        drop(freed);
    }

    /// Drops every analysis cached for `target`, nothing of whose queue is
    /// left to search, and refuses replacements read before now.
    pub(crate) fn forget(&self, target: QueueTarget) {
        let mut state = self.state.lock();
        let forgot = state.stamp();
        if state.forgotten.len() >= FORGOTTEN_TARGETS && !state.forgotten.contains_key(&target) {
            state.forgotten.clear();
            state.forgotten_floor = forgot;
        }
        state.forgotten.insert(target, forgot);
        let Some(partitions) = state.targets.remove(&target) else {
            return;
        };
        partitions
            .values()
            .for_each(|removed| state.release(removed));
        drop(state);
        drop(partitions);
    }

    /// Charged bytes of every cached analysis.
    #[cfg(test)]
    pub(crate) fn held_bytes(&self) -> u64 {
        self.state.lock().held
    }

    /// Counts one analysis a search made afresh, then waits on the blocking
    /// pool while a test pauses analysis ([`Self::pause_analysis`]).
    #[cfg(test)]
    pub(crate) fn analyzed_afresh(&self) {
        self.analyzed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        drop(self.paused.blocking_lock());
    }

    /// Analyses searches made afresh so far.
    #[cfg(test)]
    pub(crate) fn analyzed(&self) -> usize {
        self.analyzed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Counts one cached analysis a search reused.
    #[cfg(test)]
    pub(crate) fn reused_cached(&self) {
        self.reused
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Cached analyses searches reused so far.
    #[cfg(test)]
    pub(crate) fn reused(&self) -> usize {
        self.reused.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Pauses every search right after its next fresh analysis until the
    /// returned guard drops.
    #[cfg(test)]
    pub(crate) async fn pause_analysis(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.paused.lock().await
    }

    /// Number of analyses cached for `target`'s `partition`, without marking
    /// it used.
    #[cfg(test)]
    pub(crate) fn cached(&self, target: QueueTarget, partition: &TextPartition) -> usize {
        self.state
            .lock()
            .targets
            .get(&target)
            .and_then(|partitions| partitions.get(partition))
            .map_or(0, |cached| cached.analyses.len())
    }
}

#[cfg(test)]
mod tests;
