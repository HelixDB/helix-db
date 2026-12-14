//! Pending-data selection for searches over committed but unpublished work.
//!
//! One pinned request view supplies the physical index, the outstanding
//! operation queue, and (for text) indexed-entity statistics, so an overlay
//! never mixes snapshots. A search only ever sees a pending entity at its
//! latest state in that view, never at an earlier state of its chain: a build
//! or publication may already have written the latest state physically, and
//! an earlier one would hide it. Strong searches select every pending entity,
//! and a strong vector search fails with retryable index backpressure rather
//! than decode and score more than its configured bound; eventual searches
//! select the oldest pending entities whose latest operations fit their
//! budget and leave the rest to their physical representation. Only decoding
//! and searching follow those bounds; reading the queue still follows the
//! backlog (see
//! [`crate::index_lifecycle::queue::storage::QueueStore::read_latest`]).
//! One request reads and decodes each searched queue once ([`PendingSets`]),
//! on the blocking pool.
//! Write transactions read the queue through their serializable transaction,
//! additionally overlay their own uncommitted changes from the write context,
//! and always search strongly. No publication clears the physical results
//! their own changes supersede, so those never count toward the suppression
//! limit.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use helix_ast::query::SearchConsistency;
use roaring::RoaringTreemap;

use super::*;
use crate::encoding::v2::keys::IndexEntity;
use crate::encoding::v2::values::indexes::operation_queue::{
    QueueFamily, QueuedOperationId, QueuedPayload,
};
use crate::execution::interpreter::read_view::StableRequestReadView;
use crate::index_lifecycle::queue::producer::PendingEntityState;
use crate::index_lifecycle::queue::shared::ViewLease;
use crate::index_lifecycle::queue::QueueTarget;
use crate::index_lifecycle::work::TextPartition;
use crate::index_lifecycle::IndexIdentity;
use crate::search::text::pending::{CacheInstant, PendingTextAnalyses};
use crate::search::text::IndexedTextAnalysis;

/// Committed entities a text analysis walks between cancellation checks, as
/// many as one pending scoring step scores. Fresh analysis also checks before
/// each document; this bounds the walk over reused ones.
const ANALYSIS_CHECK_STEP: usize = 4_096;

/// Latest searchable value of one pending entity.
#[derive(Debug, Clone)]
pub(super) enum PendingValue {
    /// Exact queued vector components.
    Vector(Arc<[f32]>),
    /// Exact queued text.
    Text(Arc<str>),
}

/// One selected pending entity and its latest state in the pinned view.
#[derive(Debug, Clone)]
pub(super) struct PendingEntity {
    pub(super) entity: IndexEntity,
    /// `None` means the latest state deletes the entity from the index.
    pub(super) latest: Option<(TextPartition, PendingValue)>,
}

impl PendingEntity {
    /// The latest text a text search of `partition` analyzes for the entity:
    /// `None` when it is deleted, moved to another partition, or a vector.
    pub(super) fn text_in(&self, partition: &TextPartition) -> Option<&str> {
        match &self.latest {
            Some((latest, PendingValue::Text(text))) if latest == partition => Some(text),
            Some(_) | None => None,
        }
    }
}

/// Where an overlaid entity's latest state comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingSource {
    /// The committed queued operation whose payload it is. A queued
    /// operation's payload never changes and its ID is never reused, so the
    /// ID names that state for good ([`PendingTextAnalyses`]).
    Committed(QueuedOperationId),
    /// The searching write transaction's own uncommitted change.
    Local,
}

/// One committed pending entity and the queued operation carrying its latest
/// state.
#[derive(Debug, Clone)]
struct CommittedEntity {
    operation: QueuedOperationId,
    pending: PendingEntity,
}

/// Committed pending entities of one generation queue as one request view
/// sees them: decoded once and shared by every search of the request.
#[derive(Debug, Clone)]
struct CommittedPending {
    /// Entities in selection order, each at its latest state in the view.
    entities: Arc<[CommittedEntity]>,
    /// Exactly the IDs of `entities`; a generation indexes one element kind,
    /// so the ID alone identifies an entity.
    superseded: Arc<RoaringTreemap>,
    /// The analyses cache's instant just before the queue was read, so a
    /// text search caches nothing for a target forgotten since
    /// ([`PendingTextAnalyses::replace`]).
    read: CacheInstant,
    /// The lease on the shared view whose payloads `entities` share, so the
    /// view is never evicted, and decoded again, while they are held.
    _lease: Option<ViewLease>,
}

impl CommittedPending {
    fn new(entities: Vec<CommittedEntity>, read: CacheInstant) -> Self {
        let superseded = entities
            .iter()
            .map(|committed| committed.pending.entity.id.get())
            .collect::<RoaringTreemap>();
        debug_assert_eq!(
            superseded.len(),
            entities.len() as u64,
            "a selection names each entity once"
        );
        Self {
            entities: Arc::from(entities),
            superseded: Arc::new(superseded),
            read,
            _lease: None,
        }
    }
}

/// What one request view's read of a generation queue gives its searches.
#[derive(Debug, Clone)]
enum CommittedRead {
    /// The committed pending entities a search under the read's consistency
    /// overlays.
    Selected(CommittedPending),
    /// Committed pending vector work a strong search may not decode: its
    /// selection reached `reached` retained bytes, past `limit`, when it
    /// stopped.
    PastStrongVectorBound { reached: u64, limit: u64 },
}

/// Where a search reads the committed queue.
#[derive(Clone, Copy)]
enum QueueSource<'a> {
    /// A write transaction's serializable read, which must stay a read
    /// dependency, so it reads storage.
    Transaction(&'a crate::transaction::Owned),
    /// A read request's pinned view: a writer snapshot selects from the
    /// shared view (see [`crate::index_lifecycle::queue::shared`]).
    View(&'a StableRequestReadView),
}

/// One committed pending set, read once by whichever search needs it first.
type PendingSet = Arc<tokio::sync::OnceCell<CommittedRead>>;

/// Committed pending sets read in one request view: one per searched
/// generation queue and search consistency, shared by every search of the
/// request.
///
/// # Contract
///
/// A set is read and decoded at most once while its view stands, however
/// many searches, steps, `ForEach` frames, or parallel step contexts of the
/// request search its queue; concurrent first searches wait for one read.
/// A failed or abandoned read leaves the set unread, so the next search reads
/// it again and fails again if the queue is corrupt.
///
/// A read request's view is one immutable snapshot, which every parallel
/// step context shares, so they share one instance. A write transaction reads
/// the committed queue through itself and stages its own queue operands only
/// at commit, so the committed queue it reads never changes while it stands:
/// a set stays exact across its writes, and each search overlays the
/// transaction's current changes on it afresh. The owning context forgets
/// every set whenever the transaction opens, commits, or aborts, when an
/// isolated mutation scope commits, and on index DDL, exactly where it
/// forgets prepared memberships.
///
/// Sets live until the request ends or forgets them, so a request holds the
/// decoded pending work of every queue it searched at once; each is bounded
/// as one search of it is.
#[derive(Debug, Default)]
pub(in crate::execution::interpreter) struct PendingSets {
    sets: parking_lot::Mutex<HashMap<(QueueTarget, SearchConsistency), PendingSet>>,
    /// Queue reads made, for tests that prove reuse.
    #[cfg(test)]
    reads: std::sync::atomic::AtomicUsize,
}

impl PendingSets {
    /// The set of `target` under `consistency`, produced by `read` only when
    /// no search of this view has produced it yet.
    async fn get_or_read(
        &self,
        target: QueueTarget,
        consistency: SearchConsistency,
        read: impl std::future::Future<Output = Result<CommittedRead>>,
    ) -> Result<CommittedRead> {
        // The guard is released before awaiting the set.
        let set = Arc::clone(self.sets.lock().entry((target, consistency)).or_default());
        set.get_or_try_init(|| {
            #[cfg(test)]
            self.reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            read
        })
        .await
        .cloned()
    }

    /// Returns how many queue reads the sets made.
    #[cfg(test)]
    pub(in crate::execution::interpreter) fn reads(&self) -> usize {
        self.reads.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// The searching write transaction's own changes to one generation, at their
/// latest states.
#[derive(Debug, Default)]
struct LocalChanges {
    /// Exactly the IDs of `entities`.
    ids: RoaringTreemap,
    entities: Vec<PendingEntity>,
}

/// The entities one search overlays: a selected prefix of the request view's
/// committed pending entities, with the searching write transaction's own
/// latest states in place of theirs.
///
/// Cloning shares the entities instead of copying them, so work on the
/// blocking pool can own a clone.
#[derive(Debug, Clone)]
pub(super) struct PendingEntities {
    committed: Arc<[CommittedEntity]>,
    /// The lease `committed` was selected under ([`CommittedPending`]).
    _lease: Option<ViewLease>,
    /// Length of the selected prefix of `committed`.
    selected: usize,
    /// Empty for read requests.
    local: Arc<LocalChanges>,
}

impl PendingEntities {
    /// Every overlaid entity at its latest state: selected committed
    /// entities in selection order, then the write transaction's own.
    pub(super) fn iter(&self) -> impl Iterator<Item = &PendingEntity> {
        self.sourced().map(|(_, pending)| pending)
    }

    /// [`Self::iter`], with where each latest state comes from.
    fn sourced(&self) -> impl Iterator<Item = (PendingSource, &PendingEntity)> {
        self.selected_committed()
            .filter(|committed| !self.local.ids.contains(committed.pending.entity.id.get()))
            .map(|committed| {
                (
                    PendingSource::Committed(committed.operation),
                    &committed.pending,
                )
            })
            .chain(
                self.local
                    .entities
                    .iter()
                    .map(|pending| (PendingSource::Local, pending)),
            )
    }

    /// Selected committed entities, including those the write transaction
    /// changed since.
    fn selected_committed(&self) -> std::slice::Iter<'_, CommittedEntity> {
        self.committed[..self.selected].iter()
    }

    /// Number of overlaid entities; walks the selection.
    pub(super) fn len(&self) -> usize {
        self.iter().count()
    }

    fn is_empty(&self) -> bool {
        self.selected == 0 && self.local.entities.is_empty()
    }
}

/// Pending entities selected for one search.
#[derive(Debug)]
pub(super) struct PendingSelection {
    /// Generation queue the entities were selected from.
    target: QueueTarget,
    /// Consistency the entities were selected under. Eventual selections
    /// belong to read requests and hold no local changes.
    consistency: SearchConsistency,
    /// When the committed entities' queue was read.
    read: CacheInstant,
    entities: PendingEntities,
    /// Entities whose physical representation is superseded: exactly the
    /// IDs of [`Self::entities`].
    pub(super) superseded: Arc<RoaringTreemap>,
}

impl PendingSelection {
    fn new(
        target: QueueTarget,
        consistency: SearchConsistency,
        committed: CommittedPending,
    ) -> Self {
        Self {
            target,
            consistency,
            read: committed.read,
            entities: PendingEntities {
                selected: committed.entities.len(),
                committed: committed.entities,
                _lease: committed._lease,
                local: Arc::default(),
            },
            superseded: committed.superseded,
        }
    }

    /// Strongly selects `committed` entities with a write transaction's own
    /// `local` changes overlaid on their latest states.
    ///
    /// Costs one pass over the local changes plus, when there are any, one
    /// union of the committed and local IDs, not a scan of the committed
    /// backlog per change.
    fn overlaid<'a>(
        target: QueueTarget,
        committed: CommittedPending,
        local: impl Iterator<Item = (IndexEntity, &'a PendingEntityState)>,
    ) -> Self {
        let mut selection = Self::new(target, SearchConsistency::Strong, committed);
        let entities = local
            .map(|(entity, state)| PendingEntity {
                entity,
                latest: match state {
                    PendingEntityState::Vector { current, .. } => {
                        current.as_ref().map(|document| {
                            (
                                document.partition().clone(),
                                PendingValue::Vector(Arc::from(document.vector())),
                            )
                        })
                    }
                    PendingEntityState::Text { current, .. } => current.as_ref().map(|document| {
                        (
                            document.partition.clone(),
                            PendingValue::Text(Arc::clone(&document.text)),
                        )
                    }),
                    // Ids only: a substring overlay reads the record.
                    PendingEntityState::Substring => None,
                },
            })
            .collect::<Vec<_>>();
        if entities.is_empty() {
            return selection;
        }
        let ids = entities
            .iter()
            .map(|pending| pending.entity.id.get())
            .collect::<RoaringTreemap>();
        assert_eq!(
            ids.len(),
            entities.len() as u64,
            "a transaction changes each entity of a generation once"
        );
        selection.superseded = Arc::new(&*selection.superseded | &ids);
        selection.entities.local = Arc::new(LocalChanges { ids, entities });
        selection
    }

    /// A strong read selection of `entities`, for tests of overlay consumers.
    /// Entity `n` of `entities` is the payload of queued operation `n + 1`.
    #[cfg(test)]
    pub(super) fn strong_for_tests(target: QueueTarget, entities: Vec<PendingEntity>) -> Self {
        Self::new(
            target,
            SearchConsistency::Strong,
            CommittedPending::new(
                (1..)
                    .zip(entities)
                    .map(|(operation, pending)| CommittedEntity {
                        operation: QueuedOperationId::try_from_u128(operation)
                            .expect("a positive operation ID is valid"),
                        pending,
                    })
                    .collect(),
                CacheInstant::ORIGIN,
            ),
        )
    }

    /// Whether the selection holds every pending entity, as strong search
    /// requires.
    pub(super) const fn is_strong(&self) -> bool {
        matches!(self.consistency, SearchConsistency::Strong)
    }

    /// The entities this search overlays.
    pub(super) const fn entities(&self) -> &PendingEntities {
        &self.entities
    }

    /// IDs of the superseded entities the searching write transaction changed
    /// itself, or `None` for an eventual selection, which has none.
    pub(super) fn local(&self) -> Option<&RoaringTreemap> {
        match self.consistency {
            SearchConsistency::Strong => Some(&self.entities.local.ids),
            SearchConsistency::Eventual => None,
        }
    }

    /// Keeps only the first `end` committed entities of an eventual
    /// selection, leaving the rest to their published representation.
    fn truncate_eventual(&mut self, end: usize) {
        debug_assert!(
            self.consistency == SearchConsistency::Eventual && self.entities.local.ids.is_empty(),
            "only an eventual read selection shrinks"
        );
        self.entities.selected = end.min(self.entities.selected);
        self.superseded = Arc::new(
            self.entities
                .selected_committed()
                .map(|committed| committed.pending.entity.id.get())
                .collect(),
        );
    }

    /// Resolves a search whose answer lies behind more than `limit`, the
    /// database's [`MAX_SUPPRESSED_SEARCH_RESULTS`], physical results
    /// superseded by committed work; its last attempt skipped `skipped` of
    /// those. Results superseded by the searching write transaction's own
    /// changes never count, since no publication clears them.
    ///
    /// Strong search fails with retryable index backpressure rather than
    /// widen with the backlog or answer without a committed change. Eventual
    /// search keeps its first `limit` entities in selection order and leaves
    /// the rest to their published representation until publication, so a
    /// rerun supersedes at most that many results and always settles.
    ///
    /// [`MAX_SUPPRESSED_SEARCH_RESULTS`]: super::limits::MAX_SUPPRESSED_SEARCH_RESULTS
    pub(super) fn yield_to_suppression_limit(
        &mut self,
        skipped: usize,
        limit: usize,
    ) -> Result<()> {
        match self.consistency {
            SearchConsistency::Strong => Err(HelixDbError::IndexBackpressure {
                scope: self.target.scope,
                index_id: self.target.index_id.get(),
                resource: crate::error::IndexBackpressureResource::SuppressedSearchResults,
                requested: u64::try_from(skipped).unwrap_or(u64::MAX),
                limit: limit as u64,
            }),
            SearchConsistency::Eventual if self.entities.selected > limit => {
                self.truncate_eventual(limit);
                Ok(())
            }
            SearchConsistency::Eventual => Err(HelixDbError::InvariantViolation(format!(
                "a search superseding {} entities skipped {skipped} results, past a suppression \
                 limit it cannot reach",
                self.entities.selected
            ))),
        }
    }

    /// Analyzes the unpublished text one text search overlays in
    /// `partition`, bounded to `limit` analysis bytes, and returns each
    /// overlaid entity's analyzed latest document there, in
    /// [`PendingEntities::iter`] order: `None` where
    /// [`PendingEntity::text_in`] has none.
    ///
    /// A text overlay needs the latest document of every selected entity in
    /// the searched partition, for corpus statistics and to score it,
    /// whether or not a traversal restricts the search. That work
    /// grows with the committed backlog rather than with `k`, so it is
    /// charged exactly as one publication charges the documents it analyzes
    /// ([`crate::search::text::TextAnalysisMemoryBudget`]: text bytes plus a
    /// fixed overhead per retained token, so dense short-token text costs
    /// far more than its length) and bounded by `limit`. Charging stops at
    /// the first token past the bound, so a search never analyzes more than
    /// the bound either. It runs on the blocking pool
    /// ([`crate::execution_control::run_blocking`]) and, once the request stops
    /// awaiting it, stops before the next document it would analyze or within
    /// [`ANALYSIS_CHECK_STEP`] entities of reused ones.
    ///
    /// Committed documents reuse the analyses `cache` holds for their queued
    /// operations and are charged exactly what analyzing them again would,
    /// up to the same refusal; the rest are analyzed here. A strong selection
    /// holds every committed operation of the generation, so it replaces the
    /// partition's cached analyses with the ones it analyzed or reused, even
    /// when it stops at the bound: searches repeated past the bound then
    /// reuse the analyses instead of redoing them. One whose request stops
    /// awaiting it partway, or whose analysis fails, stops walking its
    /// selection and keeps what it reached and, within the bound, what the
    /// cache held, so the next search resumes where it stopped rather than
    /// over. A selection whose queue was read before publication drained it
    /// caches nothing ([`PendingTextAnalyses::replace`]). Eventual selections
    /// only read the cache.
    ///
    /// A strong selection analyzes afresh only while it holds the turn
    /// ([`PendingTextAnalyses::analyzing`]): reaching a document it would
    /// analyze afresh without it, it stops, waits for the turn, and starts
    /// over reading the cache again. The holder's blocking work keeps the
    /// turn, even once its request stops awaiting it, and passes it on only
    /// once it stopped and cached what it analyzed, so however many strong
    /// searches run at once they analyze at most one bound together, and
    /// those that waited reuse what the one before them cached rather than
    /// repeat it. Eventual selections never wait; one publication's budget
    /// bounds each.
    ///
    /// The searching write transaction's own documents are analyzed and
    /// charged first, and never cached: no publication clears them, so a
    /// write whose own documents exceed the bound fails with
    /// [`HelixDbError::IndexOperationBatchTooLarge`]. Past the bound with
    /// committed documents, strong search fails with retryable index
    /// backpressure rather than analyze more; within it, it stays exact.
    /// Eventual search keeps the longest prefix of its selection within the
    /// bound and leaves the rest to their published representation until
    /// publication. Either error reports the charge where analysis stopped,
    /// whether or not the cache held the documents before it.
    ///
    /// Text of entities the index worker holds back
    /// ([`crate::BlockedIndexEntity`]) counts too, although no publication
    /// drains it: only a writer knows which entities those are, and exempting
    /// them would let analysis grow with the retained backlog again. While
    /// held-back text alone exceeds the bound, which takes publication limits
    /// lowered below documents already admitted and a bound no larger than
    /// them, strong text searches of the partition keep failing until a
    /// later write to each of those entities publishes or the bound is
    /// raised.
    pub(super) async fn analyze_text(
        &mut self,
        control: &crate::execution_control::ExecutionControl,
        partition: &TextPartition,
        analyzer: crate::config::TextAnalyzerKind,
        limit: NonZeroU64,
        cache: &Arc<PendingTextAnalyses>,
    ) -> Result<Vec<Option<Arc<IndexedTextAnalysis>>>> {
        let strong = self.is_strong();
        // One pass over the selection, or `None` when a strong pass without
        // the turn reached a document it would analyze afresh.
        let pass = |turn: Option<tokio::sync::OwnedMutexGuard<()>>| {
            let entities = self.entities.clone();
            let (target, read, partition, cache) =
                (self.target, self.read, partition.clone(), Arc::clone(cache));
            crate::execution_control::run_blocking(control, move |probe| {
                let may_analyze = !strong || turn.is_some();
                let cached = cache.get(target, &partition);
                let mut budget = crate::search::text::TextAnalysisMemoryBudget::new(limit);
                // The analysis, or the charge the bound refused.
                let analyze = |text: &str,
                               budget: &mut crate::search::text::TextAnalysisMemoryBudget|
                 -> Result<std::result::Result<Arc<IndexedTextAnalysis>, u64>> {
                    probe.check()?;
                    match crate::search::text::analyze_text_for_indexing(
                        analyzer,
                        text.to_owned(),
                        budget,
                    ) {
                        Ok(analysis) => {
                            #[cfg(test)]
                            cache.analyzed_afresh();
                            Ok(Ok(Arc::new(analysis)))
                        }
                        Err(HelixDbError::ActiveTextMutationLimitExceeded { observed, .. }) => {
                            Ok(Err(observed))
                        }
                        Err(error) => Err(error),
                    }
                };
                let mut local = Vec::with_capacity(entities.local.entities.len());
                for pending in &entities.local.entities {
                    let Some(text) = pending.text_in(&partition) else {
                        local.push(None);
                        continue;
                    };
                    if !may_analyze {
                        return Ok(None);
                    }
                    local.push(Some(analyze(text, &mut budget)?.map_err(|observed| {
                        HelixDbError::IndexOperationBatchTooLarge {
                            index_id: target.index_id.get(),
                            resource:
                                crate::error::IndexOperationBatchResource::PendingTextAnalysisBytes,
                            observed,
                            limit: limit.get(),
                        }
                    })?));
                }
                // A strong selection names every committed operation, so the
                // analyses it reaches replace the partition's cached ones.
                let mut reached = strong.then(HashMap::new);
                let mut analyses = Vec::with_capacity(entities.selected + local.len());
                let mut refused = None;
                // Why a strong pass stopped partway: it then caches what it
                // reached without walking the rest of its selection.
                let mut stopped = None;
                for (position, committed) in entities.selected_committed().enumerate() {
                    if position % ANALYSIS_CHECK_STEP == 0 {
                        match probe.check() {
                            Ok(()) => {}
                            Err(error) if strong => {
                                stopped = Some(error);
                                break;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    let pending = &committed.pending;
                    if entities.local.ids.contains(pending.entity.id.get()) {
                        continue;
                    }
                    let Some(text) = pending.text_in(&partition) else {
                        analyses.push(None);
                        continue;
                    };
                    let charged = match cached
                        .as_ref()
                        .and_then(|cached| cached.get(&committed.operation))
                    {
                        Some(cached) if cached.text() != text => {
                            return Err(HelixDbError::InvariantViolation(
                                "a cached pending text analysis differs from its queued operation"
                                    .to_string(),
                            ));
                        }
                        Some(cached) => {
                            #[cfg(test)]
                            cache.reused_cached();
                            match cached.recharge(&mut budget) {
                                Ok(()) => Ok(Arc::clone(cached)),
                                Err(HelixDbError::ActiveTextMutationLimitExceeded {
                                    observed,
                                    ..
                                }) => Err(observed),
                                Err(error) => return Err(error),
                            }
                        }
                        None if !may_analyze => return Ok(None),
                        None => match analyze(text, &mut budget) {
                            Err(error) if strong => {
                                stopped = Some(error);
                                break;
                            }
                            charged => charged?,
                        },
                    };
                    let analysis = match charged {
                        Ok(analysis) => analysis,
                        Err(observed) => {
                            refused = Some((position, observed));
                            break;
                        }
                    };
                    if let Some(reached) = &mut reached {
                        reached.insert(committed.operation, Arc::clone(&analysis));
                    }
                    analyses.push(Some(analysis));
                }
                // A stopped pass also keeps what the cache held, within the
                // bound, so the next search resumes where it stopped.
                if let (Some(reached), Some(_), Some(cached)) = (&mut reached, &stopped, &cached) {
                    let held = cached
                        .iter()
                        .filter(|(operation, _)| !reached.contains_key(*operation))
                        .map_while(|(operation, analysis)| {
                            analysis
                                .recharge(&mut budget)
                                .ok()
                                .map(|()| (*operation, Arc::clone(analysis)))
                        })
                        .collect::<Vec<_>>();
                    reached.extend(held);
                }
                if let Some(reached) = reached {
                    cache.replace(target, &partition, reached, read);
                }
                // The next strong search takes the turn only once the cache
                // holds what this one analyzed.
                drop(turn);
                stopped.map_or(Ok(()), Err)?;
                analyses.extend(local);
                Ok(Some((analyses, refused)))
            })
        };
        let (analyses, refused) = match pass(None).await? {
            Some(analyzed) => analyzed,
            None => pass(Some(cache.analyzing().await)).await?.ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "a text analysis holding the turn stopped to wait for it".to_string(),
                )
            })?,
        };
        let Some((end, requested)) = refused else {
            return Ok(analyses);
        };
        match self.consistency {
            SearchConsistency::Strong => Err(HelixDbError::IndexBackpressure {
                scope: self.target.scope,
                index_id: self.target.index_id.get(),
                resource: crate::error::IndexBackpressureResource::PendingTextAnalysisBytes,
                requested,
                limit: limit.get(),
            }),
            SearchConsistency::Eventual => {
                debug_assert_eq!(
                    analyses.len(),
                    end,
                    "an eventual selection has no local text"
                );
                self.truncate_eventual(end);
                Ok(analyses)
            }
        }
    }
}

impl<'db> ExecutionContext<'db> {
    /// Selects pending entities for one index search, or `None` when none
    /// is pending or no queued publication is configured.
    ///
    /// Every selected entity is searched at its latest state in the view.
    /// Strong search selects every pending entity; a strong vector search
    /// whose committed pending entities' latest operations retain more than
    /// [`IndexOperationQueueTuning::strong_vector_search_max_pending_bytes`]
    /// fails with retryable index backpressure instead of decoding and
    /// scoring them. Eventual search selects
    /// entities in the order of their oldest pending operation until the
    /// next one's latest operation would exceed the per-search source-input
    /// budget; unselected entities keep their physical representation, stale
    /// or not, until published, and an entity is never selected at an
    /// earlier state, which could be older than that representation. The
    /// bounds cover decoding and searching, not the queue read: the map
    /// layout fetches its whole value, and while merge operands are pending
    /// above its base SlateDB resolves them against all of it, validating
    /// every record, so that read costs the backlog and fails on a corrupt
    /// record the budget never selects (see
    /// [`crate::index_lifecycle::queue::storage::QueueStore::read_latest`]).
    /// One request reads and decodes each queue once per consistency
    /// ([`PendingSets`]), decoding on the blocking pool. An eventual search
    /// may shrink its selection further to stay within the suppression limit
    /// (see [`PendingSelection::yield_to_suppression_limit`]). Write
    /// transactions are always strong and add their own uncommitted changes,
    /// which never count toward the strong vector bound: the transaction
    /// bounds them itself.
    ///
    /// A write transaction reads the queue through its serializable
    /// transaction, so the searched generation's queue becomes a read
    /// dependency: a concurrent commit that enqueues to or acknowledges that
    /// generation aborts this transaction with a retryable conflict instead
    /// of letting it commit a decision made without that work. Writes that do
    /// not search read no queue and keep committing concurrently; reusing a
    /// set keeps the dependency its first read recorded.
    ///
    /// [`IndexOperationQueueTuning::strong_vector_search_max_pending_bytes`]: crate::config::IndexOperationQueueTuning::strong_vector_search_max_pending_bytes
    pub(super) async fn pending_selection(
        &self,
        identity: &IndexIdentity,
        family: QueueFamily,
    ) -> Result<Option<PendingSelection>> {
        let (target, consistency, read) = if let Some(active) = self.active_write_tx() {
            let Some(handle) = crate::index_lifecycle::repository::load_active_handle(
                &active.txn,
                self.tenant_scope,
                identity,
            )
            .await?
            else {
                return Ok(None);
            };
            let target =
                QueueTarget::new(self.tenant_scope, handle.index_id(), handle.generation());
            let read = self
                .committed_pending(
                    QueueSource::Transaction(&active.txn),
                    target,
                    family,
                    SearchConsistency::Strong,
                )
                .await?;
            (target, SearchConsistency::Strong, read)
        } else if let Some(view) = self.request_read_view() {
            let Some(handle) = crate::index_lifecycle::repository::load_active_handle(
                view,
                self.tenant_scope,
                identity,
            )
            .await?
            else {
                return Ok(None);
            };
            let target =
                QueueTarget::new(self.tenant_scope, handle.index_id(), handle.generation());
            let read = self
                .committed_pending(
                    QueueSource::View(view),
                    target,
                    family,
                    self.search_consistency,
                )
                .await?;
            (target, self.search_consistency, read)
        } else {
            return Ok(None);
        };
        let committed = match read {
            CommittedRead::Selected(committed) => committed,
            CommittedRead::PastStrongVectorBound { reached, limit } => {
                return Err(HelixDbError::IndexBackpressure {
                    scope: target.scope,
                    index_id: target.index_id.get(),
                    resource: crate::error::IndexBackpressureResource::PendingVectorBytes,
                    requested: reached,
                    limit,
                });
            }
        };
        let selection = match self.active_write_tx() {
            Some(active) => PendingSelection::overlaid(
                target,
                committed,
                active
                    .index_context
                    .queued_mutations()
                    .pending_entities(target),
            ),
            None => PendingSelection::new(target, consistency, committed),
        };
        Ok((!selection.entities.is_empty()).then_some(selection))
    }

    /// Every entity of the substring generation `target` whose queued work
    /// is not yet published in the request's stable view, together with the
    /// entities the request's own write transaction changed.
    ///
    /// Always strong and unbounded (design D6): substring operations name
    /// only their entity, so the overlay is ids. A request outside any view
    /// fails rather than answer without its pending work.
    pub(super) async fn substring_pending_ids(
        &self,
        target: QueueTarget,
    ) -> Result<Arc<RoaringTreemap>> {
        let (source, active) = if let Some(active) = self.active_write_tx() {
            (QueueSource::Transaction(&active.txn), Some(active))
        } else if let Some(view) = self.request_read_view() {
            (QueueSource::View(view), None)
        } else {
            return Err(HelixDbError::InvariantViolation(
                "substring pending read escaped its request read view".to_string(),
            ));
        };
        let CommittedRead::Selected(committed) = self
            .committed_pending(
                source,
                target,
                QueueFamily::Substring,
                SearchConsistency::Strong,
            )
            .await?
        else {
            return Err(HelixDbError::InvariantViolation(
                "an unbounded substring overlay reported a vector bound".to_string(),
            ));
        };
        let selection = match active {
            Some(active) => PendingSelection::overlaid(
                target,
                committed,
                active
                    .index_context
                    .queued_mutations()
                    .pending_entities(target),
            ),
            None => PendingSelection::new(target, SearchConsistency::Strong, committed),
        };
        Ok(selection.superseded)
    }

    /// The committed pending entities of `target` a search under
    /// `consistency` overlays, read through `read` once per request view
    /// ([`PendingSets`]) and decoded on the blocking pool.
    ///
    /// A strong vector search decodes within
    /// `strong_vector_search_max_pending_bytes` and reports a selection the
    /// bound ends instead of decoding past it; a strong text search decodes
    /// everything; an eventual search decodes within its source-input budget.
    async fn committed_pending(
        &self,
        source: QueueSource<'_>,
        target: QueueTarget,
        family: QueueFamily,
        consistency: SearchConsistency,
    ) -> Result<CommittedRead> {
        let tuning = self.db.config().db().index_operation_queue();
        let budget = match (consistency, family) {
            (SearchConsistency::Eventual, _) => tuning.eventual_search_budget(),
            (SearchConsistency::Strong, QueueFamily::Vector) => {
                tuning.strong_vector_search_max_pending_bytes().get()
            }
            (SearchConsistency::Strong, QueueFamily::Text | QueueFamily::Substring) => u64::MAX,
        };
        let load = async move {
            let read_at = self.db.pending_text_analyses().now();
            let store = self.db.index_queue_store();
            let pending = match source {
                QueueSource::Transaction(transaction) => {
                    store
                        .read_pending_stored(transaction, transaction.snapshot_sequence(), target)
                        .await?
                }
                QueueSource::View(view) => match (view, self.db.storage()) {
                    (
                        StableRequestReadView::WriterSnapshot { .. },
                        crate::HelixStorage::Writer(writer),
                    ) => {
                        store
                            .read_pending(writer.db(), view, view.comparable_sequence(), target)
                            .await?
                    }
                    (
                        StableRequestReadView::ReaderSnapshot { .. }
                        | StableRequestReadView::WriterSnapshot { .. },
                        _,
                    ) => {
                        store
                            .read_pending_stored(view, view.comparable_sequence(), target)
                            .await?
                    }
                },
            };
            crate::execution_control::run_blocking(&self.execution_control, move |probe| {
                probe.check()?;
                let Some(latest) = pending.select(budget)? else {
                    return Ok(CommittedRead::Selected(CommittedPending::new(
                        Vec::new(),
                        read_at,
                    )));
                };
                if latest.family() != family {
                    return Err(HelixDbError::IndexCatalogCorruption(
                        "search overlay read another family's operation queue".to_string(),
                    ));
                }
                match (consistency, family, latest.refused()) {
                    (SearchConsistency::Strong, QueueFamily::Vector, Some(reached)) => {
                        return Ok(CommittedRead::PastStrongVectorBound {
                            reached,
                            limit: budget,
                        });
                    }
                    (
                        SearchConsistency::Strong,
                        QueueFamily::Text | QueueFamily::Substring,
                        Some(_),
                    ) => {
                        return Err(HelixDbError::InvariantViolation(
                            "an unbounded strong text overlay left pending work out".to_string(),
                        ));
                    }
                    (SearchConsistency::Strong, _, None) | (SearchConsistency::Eventual, _, _) => {}
                }
                probe.check()?;
                // The selected payloads are a shared view's: they keep its
                // lease for as long as the request holds them.
                Ok(CommittedRead::Selected(CommittedPending {
                    _lease: pending.lease(),
                    ..CommittedPending::new(
                        latest
                            .into_operations()
                            .into_iter()
                            .map(|operation| CommittedEntity {
                                operation: operation.id(),
                                pending: PendingEntity {
                                    entity: operation.entity(),
                                    latest: latest_value(operation.payload()),
                                },
                            })
                            .collect(),
                        read_at,
                    )
                }))
            })
            .await
        };
        self.pending_sets
            .get_or_read(target, consistency, load)
            .await
    }
}

fn latest_value(payload: &QueuedPayload) -> Option<(TextPartition, PendingValue)> {
    match payload {
        QueuedPayload::Vector(payload) => payload.replacement.as_ref().map(|replacement| {
            (
                replacement.partition().clone(),
                PendingValue::Vector(replacement.shared_vector()),
            )
        }),
        QueuedPayload::Text(payload) => payload.replacement.as_ref().map(|replacement| {
            (
                replacement.partition().clone(),
                PendingValue::Text(replacement.shared_text()),
            )
        }),
        // A substring operation names only its entity; whoever overlays it
        // re-reads the record. No vector or text search reads its queue: the
        // family check above refuses one that does.
        QueuedPayload::Substring => None,
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "pending_shared_tests.rs"]
mod shared_tests;
