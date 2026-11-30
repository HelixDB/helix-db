//! Read-side serving of Active substring generations.
//!
//! A substring access node reads one generation in its request's stable
//! view (a write transaction, or the pinned read snapshot): the generation's
//! Active record, root and pages, then its splits, and the ids of every
//! entity whose queued work is not yet published. Results are exact only when
//! the node unions those pending ids into the split candidates and verifies
//! every candidate on its record at the same snapshot (design D5, D6, N4).
//!
//! ```text
//! active_substring_generation(def) -> None             (not Active, or another definition: scan)
//!                                  -> SubstringGeneration { definition, splits }
//! open_substring_split(gen, i)     -> OpenedSubstringSplit (FTS cache, scheme-checked schema)
//! substring_pending_entity_ids(gen) -> ids queued and unpublished at the snapshot,
//!                                      plus the write transaction's own changes
//! ```
//!
//! Failure modes are errors, never empty results: a statistics row under the
//! generation, a missing root or page, a page/root count mismatch, a split of
//! another schema, or a missing or corrupt blob.

// The substring access node, built on another track, is the only caller.
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the substring access node serves through this module"
    )
)]

use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use roaring::RoaringTreemap;

use super::*;
use crate::index_lifecycle::queue::QueueTarget;
use crate::index_lifecycle::text::serving::ActiveSubstringServingAuthority;
use crate::index_lifecycle::{work, IndexGenerationId, IndexId, ValidatedSubstringIndexDefinition};
use crate::search::substring::reader::OpenedSubstringSplit;
#[cfg(test)]
use crate::HelixStorage;

/// Pages one generation resolution reads at once.
const PAGE_READ_CONCURRENCY: usize = 4;

/// One Active substring generation resolved in a request view: its exact
/// canonical definition and every split its manifest references.
///
/// Private fields keep the splits paired with the generation and definition
/// they were loaded under.
#[derive(Debug, Clone)]
pub(in crate::execution::interpreter) struct SubstringGeneration {
    authority: ActiveSubstringServingAuthority,
    splits: Vec<work::SplitRef>,
}

impl SubstringGeneration {
    /// The Active canonical definition, equal to the requested one.
    pub(in crate::execution::interpreter) const fn definition(
        &self,
    ) -> &ValidatedSubstringIndexDefinition {
        self.authority.definition()
    }

    /// The logical index the generation belongs to.
    pub(in crate::execution::interpreter) const fn index_id(&self) -> IndexId {
        self.authority.index_id()
    }

    /// The physical generation.
    pub(in crate::execution::interpreter) const fn generation(&self) -> IndexGenerationId {
        self.authority.generation()
    }

    /// The number of splits; [`ExecutionContext::open_substring_split`]
    /// opens split `0..split_count()`.
    pub(in crate::execution::interpreter) fn split_count(&self) -> usize {
        self.splits.len()
    }

    /// The splits' references, in manifest order.
    pub(in crate::execution::interpreter) fn splits(&self) -> &[work::SplitRef] {
        &self.splits
    }

    fn queue_target(&self) -> QueueTarget {
        QueueTarget::new(
            self.authority.scope(),
            self.authority.index_id(),
            self.authority.generation(),
        )
    }
}

impl ExecutionContext<'_> {
    /// Resolves the Active generation of `definition`'s index in the
    /// request's stable view, with every split of its manifest.
    ///
    /// Returns `None` when the index has no Active generation (absent,
    /// Building, Aborting, Dropping or Dropped) or when the Active canonical
    /// definition is not exactly `definition`, so a stale plan never binds
    /// another source or scheme: the caller then scans.
    pub(in crate::execution::interpreter) async fn active_substring_generation(
        &self,
        definition: &ValidatedSubstringIndexDefinition,
    ) -> Result<Option<SubstringGeneration>> {
        if let Some(active) = self.active_write_tx() {
            return resolve_substring_generation(&active.txn, self.tenant_scope, definition).await;
        }
        if let Some(view) = self.request_read_view() {
            return resolve_substring_generation(view, self.tenant_scope, definition).await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        resolve_substring_generation(reader.as_ref(), self.tenant_scope, definition)
                            .await
                    }
                    HelixStorage::Writer(writer) => {
                        resolve_substring_generation(writer.db(), self.tenant_scope, definition)
                            .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "substring generation resolution escaped its request read view".to_string(),
            )),
        )
    }

    /// Opens split `ordinal` of `generation` through the database's FTS
    /// cache, checking its schema against the generation's gram scheme.
    pub(in crate::execution::interpreter) async fn open_substring_split(
        &self,
        generation: &SubstringGeneration,
        ordinal: usize,
    ) -> Result<OpenedSubstringSplit> {
        let split = generation.splits.get(ordinal).ok_or_else(|| {
            HelixDbError::InvariantViolation(format!(
                "substring split {ordinal} is outside its generation's {} splits",
                generation.split_count()
            ))
        })?;
        OpenedSubstringSplit::open(
            self.db.fts_cache(),
            self.db.object_store(),
            self.db.path(),
            &crate::search::text::TextSplitRef {
                blob: crate::search::text::TextBlobRef {
                    sha256: *split.blob().hash(),
                    size_bytes: split.blob().size(),
                },
                footer_offset: split.footer_offset(),
                footer_len: split.footer_length(),
                hotcache_len: split.hot_cache_length(),
                total_size_bytes: split.total_size(),
            },
            generation.definition().scheme(),
        )
        .await
    }

    /// Every entity of `generation` whose queued work is not yet published
    /// in the request's stable view, together with the entities the
    /// request's own write transaction changed.
    ///
    /// Always strong and unbounded (design D6): operations name only their
    /// entity, so the set is ids, one per pending entity, and a query unions
    /// it into its candidates. A write transaction's read of the queue is a
    /// read dependency, as for any strong search.
    pub(in crate::execution::interpreter) async fn substring_pending_entity_ids(
        &self,
        generation: &SubstringGeneration,
    ) -> Result<Arc<RoaringTreemap>> {
        self.substring_pending_ids(generation.queue_target()).await
    }
}

/// Resolves one Active substring generation and its splits through `reader`.
async fn resolve_substring_generation(
    reader: &(impl slatedb::DbReadOps + Sync),
    scope: crate::encoding::v2::keys::scope::DataScope,
    requested: &ValidatedSubstringIndexDefinition,
) -> Result<Option<SubstringGeneration>> {
    let Some(active) = crate::index_lifecycle::repository::load_active_handle(
        reader,
        scope,
        &requested.identity(),
    )
    .await?
    else {
        return Ok(None);
    };
    let authority = ActiveSubstringServingAuthority::try_from_active(&active)?;
    if authority.definition() != requested {
        return Ok(None);
    }
    let root = crate::index_lifecycle::text::serving::load_active_substring_manifest_root(
        reader, &authority,
    )
    .await?;
    let splits = futures::stream::iter(0..root.page_count())
        .map(|page| {
            crate::index_lifecycle::text::serving::load_active_manifest_page(reader, &root, page)
        })
        .buffered(PAGE_READ_CONCURRENCY)
        .try_concat()
        .await?;
    if u64::try_from(splits.len()).ok() != Some(root.split_count()) {
        return Err(HelixDbError::IndexCatalogCorruption(
            "substring manifest pages disagree with their root split count".to_string(),
        ));
    }
    Ok(Some(SubstringGeneration { authority, splits }))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use helix_ast::{batch, traversal, value::PropertyInput};
    use helix_grep::gram;
    use helix_planner::context::ParamBindings;
    use slatedb::object_store::memory::InMemory;
    use tantivy::collector::DocSetCollector;
    use tantivy::query::TermQuery;
    use tantivy::schema::IndexRecordOption;

    use super::*;
    use crate::config::{DbConfig, IndexOperationQueueTuning};
    use crate::index_lifecycle::queue::publication::PublicationOutcome;
    use crate::index_lifecycle::{IndexElementKind, ValidatedDynamicIndexDefinition};
    use crate::HelixDB;

    fn definition(property: &str) -> ValidatedSubstringIndexDefinition {
        ValidatedSubstringIndexDefinition::property(
            IndexElementKind::Node,
            "Doc",
            property,
            gram::Scheme::V1,
        )
        .unwrap()
    }

    /// Executes one write batch in a request transaction left uncommitted.
    async fn staged<'db>(db: &'db HelixDB, bodies: &[PropertyInput]) -> ExecutionContext<'db> {
        let batch =
            bodies
                .iter()
                .enumerate()
                .fold(batch::write_batch(), |batch, (ordinal, body)| {
                    batch.var_as(
                        &format!("created{ordinal}"),
                        traversal::g().add_n("Doc", vec![("body", body.clone())]),
                    )
                });
        let plan = helix_planner::planning::plan_write_batch(
            &batch,
            &db.planner_context(ParamBindings::default()),
        )
        .unwrap();
        let mut context = ExecutionContext::new(db, ParamBindings::default());
        context.enable_request_write_scope().await.unwrap();
        context
            .execute_steps(
                plan.steps(),
                plan.execution_order(),
                plan.root(),
                plan.execution_program(),
            )
            .await
            .unwrap();
        context
    }

    /// The entity ids of `split`'s documents holding `gram`.
    fn holders(split: &OpenedSubstringSplit, gram: gram::Gram) -> BTreeSet<u64> {
        let field = match gram.field() {
            gram::GramField::Exact => split.fields().gram_exact,
            gram::GramField::Folded => split.fields().gram_folded,
        };
        let searcher = split.searcher();
        searcher
            .search(
                &TermQuery::new(
                    tantivy::Term::from_field_u64(field, gram.code()),
                    IndexRecordOption::Basic,
                ),
                &DocSetCollector,
            )
            .unwrap()
            .into_iter()
            .map(|address| {
                searcher
                    .segment_reader(address.segment_ord)
                    .fast_fields()
                    .u64("entity_id")
                    .unwrap()
                    .first(address.doc_id)
                    .unwrap()
            })
            .collect()
    }

    /// A read view resolves the Active generation with its splits and its
    /// pending ids; a write transaction adds its own changes; a published
    /// split serves its documents' grams; another definition is unserved.
    /// Publication that fails or loses its commit leaves the work pending.
    #[tokio::test]
    async fn a_request_serves_the_active_generation_splits_and_pending_ids() {
        let db = HelixDB::open_with_object_store_and_config(
            "substring-serving",
            Arc::new(InMemory::new()),
            DbConfig::new().with_index_operation_queue_tuning(
                IndexOperationQueueTuning::default().with_publication_paused_for_tests(),
            ),
        )
        .await
        .unwrap();
        db.install_index_for_tests(ValidatedDynamicIndexDefinition::Substring(definition(
            "body",
        )))
        .await
        .unwrap();
        let mut writes = staged(
            &db,
            &[
                PropertyInput::from("trial NCT01234567"),
                PropertyInput::from("nct in lower case"),
                PropertyInput::from(7_i64),
            ],
        )
        .await;
        writes.commit_request_write_scope().await.unwrap();
        let publisher = db.index_queue_publisher().unwrap();
        let target = {
            let mut read = ExecutionContext::new(&db, ParamBindings::default());
            read.enable_request_read_view().await.unwrap();
            let generation = read
                .active_substring_generation(&definition("body"))
                .await
                .unwrap()
                .expect("the index is Active");
            read.close_request_read_view().unwrap();
            QueueTarget::new(
                crate::encoding::v2::keys::DataScope::LegacyUnscoped,
                generation.index_id(),
                generation.generation(),
            )
        };
        // A crash after the upload and before the commit, and a commit
        // whose write was lost, leave only unreachable blobs: nothing is
        // published and every document stays pending.
        publisher
            .hooks()
            .fail_before_commit
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            publisher.publish_once(target).await.unwrap(),
            PublicationOutcome::Retry
        );
        publisher
            .hooks()
            .uncertain_without_commit
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            publisher.publish_once(target).await.unwrap(),
            PublicationOutcome::Retry
        );

        // Committed and unpublished: no split yet, two pending documents
        // (the number never changes the projected text).
        let mut read = ExecutionContext::new(&db, ParamBindings::default());
        read.enable_request_read_view().await.unwrap();
        let generation = read
            .active_substring_generation(&definition("body"))
            .await
            .unwrap()
            .expect("the index is Active");
        assert_eq!(generation.definition(), &definition("body"));
        assert_eq!(generation.split_count(), 0);
        let pending = read
            .substring_pending_entity_ids(&generation)
            .await
            .unwrap();
        assert_eq!(pending.len(), 2);
        assert!(read
            .active_substring_generation(&definition("other"))
            .await
            .unwrap()
            .is_none());
        assert!(matches!(
            read.open_substring_split(&generation, 0).await,
            Err(HelixDbError::InvariantViolation(_))
        ));
        read.close_request_read_view().unwrap();

        assert_eq!(
            (generation.index_id(), generation.generation()),
            (target.index_id, target.generation)
        );
        // A commit whose response was lost publishes; reconciliation then
        // finds nothing left.
        publisher
            .hooks()
            .uncertain_after_commit
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            publisher.publish_once(target).await.unwrap(),
            PublicationOutcome::Retry
        );
        assert_eq!(
            publisher.publish_once(target).await.unwrap(),
            PublicationOutcome::Empty
        );

        // Published: one split holds both documents, nothing is pending.
        let mut read = ExecutionContext::new(&db, ParamBindings::default());
        read.enable_request_read_view().await.unwrap();
        let generation = read
            .active_substring_generation(&definition("body"))
            .await
            .unwrap()
            .unwrap();
        assert!(read
            .substring_pending_entity_ids(&generation)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(generation.split_count(), 1);
        assert_eq!(generation.splits().len(), 1);
        let split = read.open_substring_split(&generation, 0).await.unwrap();
        let exact = gram::Gram::exact(['N', 'C', 'T']);
        let folded = gram::Gram::folded(['n', 'c', 't']);
        split
            .warm(&[exact, folded].into_iter().collect())
            .await
            .unwrap();
        let exact_holders = holders(&split, exact);
        assert_eq!(exact_holders.len(), 1);
        let folded_holders = holders(&split, folded);
        assert_eq!(folded_holders.len(), 2);
        assert_eq!(
            folded_holders.iter().copied().collect::<RoaringTreemap>(),
            *pending,
            "the published split holds exactly the documents that were pending"
        );
        read.close_request_read_view().unwrap();

        // A write transaction's own uncommitted change is pending to it.
        let writing = staged(&db, &[PropertyInput::from("staged NCT text")]).await;
        let generation = writing
            .active_substring_generation(&definition("body"))
            .await
            .unwrap()
            .unwrap();
        let local = writing
            .substring_pending_entity_ids(&generation)
            .await
            .unwrap();
        assert_eq!(local.len(), 1);
        assert!(local.is_disjoint(&pending));
        drop(writing);
        db.close().await.unwrap();
    }
}
