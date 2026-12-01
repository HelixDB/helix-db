//! The production [`SubstringCandidateSource`]: Active substring generations
//! of the text physical lifecycle, read in the request's stable view through
//! the serving API in [`super::super::search::substring`].
//!
//! Contract:
//!
//! - A leaf binds a generation only when the index's Active canonical
//!   definition is exactly the leaf's: element kind, label and source from
//!   its key, and gram scheme from its metadata (the catalog derives the
//!   index id from the key). Anything else, a plan made before a drop and a
//!   recreate with another scheme among them, is `None`: the filter verifies
//!   its scope.
//! - The manifest root, its pages and the queued entities are all read in
//!   the request's view, the one its scope and records are read in, so a
//!   document compaction or publication moved is either in a split the root
//!   names or still queued.
//! - Splits open through the database's split cache (or straight from the
//!   object store without one), schema-checked against the scheme.
//!
//! ```text
//! generation(key, meta) -> active_substring_generation(definition)  None: scan
//! pending()             -> substring_pending_entity_ids              strong, unbounded
//! open_splits()         -> open_substring_split(0..split_count)      SPLIT_FANOUT at once
//! ```

use std::collections::BTreeSet;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use helix_grep::gram;
use helix_planner::catalog;
use roaring::RoaringTreemap;

use super::super::search::substring as serving;
use super::{SubstringCandidateSource, SubstringGeneration, SubstringRequest, SubstringSplit};
use crate::error::Result;
use crate::index_lifecycle::{
    IndexComponent, IndexElementKind, SubstringSource, ValidatedSubstringIndexDefinition,
};
use crate::search::substring::reader::OpenedSubstringSplit;

/// Serves the Active generations the request's view holds.
pub(in crate::execution::interpreter) struct LifecycleSubstringSource;

#[async_trait::async_trait]
impl SubstringCandidateSource for LifecycleSubstringSource {
    async fn generation(
        &self,
        request: SubstringRequest<'_, '_>,
        key: &catalog::SubstringIndexKey,
        index: &catalog::SubstringIndexMeta,
    ) -> Result<Option<Arc<dyn SubstringGeneration>>> {
        // A key no definition validates cannot name an Active index.
        let Ok(definition) = definition(key, index.scheme) else {
            return Ok(None);
        };
        Ok(request
            .context
            .active_substring_generation(&definition)
            .await?
            .map(|generation| Arc::new(LifecycleGeneration(generation)) as Arc<_>))
    }
}

/// The canonical definition a planner key and scheme name.
fn definition(
    key: &catalog::SubstringIndexKey,
    scheme: gram::Scheme,
) -> std::result::Result<ValidatedSubstringIndexDefinition, crate::index_lifecycle::IndexV2ModelError>
{
    ValidatedSubstringIndexDefinition::try_new(
        match key.element {
            catalog::ElementKind::Node => IndexElementKind::Node,
            catalog::ElementKind::Edge => IndexElementKind::Edge,
        },
        key.label.as_ref(),
        match &key.source {
            catalog::SubstringSource::Property(property) => {
                SubstringSource::Property(IndexComponent::try_new("property", property.as_ref())?)
            }
            catalog::SubstringSource::AllStrings => SubstringSource::AllStrings,
        },
        scheme,
    )
}

/// One Active generation resolved in a request's view.
struct LifecycleGeneration(serving::SubstringGeneration);

#[async_trait::async_trait]
impl SubstringGeneration for LifecycleGeneration {
    fn split_count(&self) -> usize {
        self.0.split_count()
    }

    async fn pending(&self, request: SubstringRequest<'_, '_>) -> Result<Arc<RoaringTreemap>> {
        request.context.substring_pending_entity_ids(&self.0).await
    }

    async fn open_splits(
        &self,
        request: SubstringRequest<'_, '_>,
    ) -> Result<Vec<Arc<dyn SubstringSplit>>> {
        futures::stream::iter(0..self.0.split_count())
            .map(|ordinal| request.context.open_substring_split(&self.0, ordinal))
            .buffered(super::SPLIT_FANOUT)
            .map_ok(|split| Arc::new(split) as Arc<dyn SubstringSplit>)
            .try_collect()
            .await
    }
}

#[async_trait::async_trait]
impl SubstringSplit for OpenedSubstringSplit {
    fn searcher(&self) -> tantivy::Searcher {
        Self::searcher(self)
    }

    async fn warm(&self, grams: &BTreeSet<gram::Gram>) -> Result<()> {
        Self::warm(self, grams).await
    }

    async fn served(&self) {
        Self::served(self).await;
    }
}

#[cfg(test)]
mod tests {
    use helix_ast::batch;
    use helix_ast::expr::Predicate;
    use helix_ast::graph::NodeRef;
    use helix_ast::grep::GrepPattern;
    use helix_ast::query::QueryRequest;
    use helix_ast::traversal;
    use helix_ast::value::{PropertyInput, PropertyValue};
    use slatedb::object_store::memory::InMemory;

    use super::*;
    use crate::config::{DbConfig, IndexOperationQueueTuning};
    use crate::index_lifecycle::queue::publication::PublicationOutcome;
    use crate::index_lifecycle::ValidatedDynamicIndexDefinition;
    use crate::HelixDB;

    /// Publishes every queued operation of every generation.
    async fn publish(db: &HelixDB) {
        let publisher = db.index_queue_publisher().expect("a writer publishes");
        for target in db.inner.index_operation_backlog.outstanding_targets() {
            let mut outcome = PublicationOutcome::Retry;
            for _ in 0..100 {
                outcome = publisher.publish_once(target).await.unwrap();
                if outcome == PublicationOutcome::Empty {
                    break;
                }
            }
            assert_eq!(outcome, PublicationOutcome::Empty);
        }
    }

    async fn write(db: &HelixDB, request: batch::WriteBatch) -> serde_json::Value {
        db.query(QueryRequest::write(request)).await.unwrap()
    }

    /// Adds one `Doc` per body and returns their IDs in order.
    async fn add(db: &HelixDB, bodies: &[PropertyValue]) -> Vec<u64> {
        let names = (0..bodies.len())
            .map(|ordinal| format!("d{ordinal}"))
            .collect::<Vec<_>>();
        let request =
            bodies
                .iter()
                .zip(&names)
                .fold(batch::write_batch(), |request, (body, name)| {
                    request.var_as(
                        name.as_str(),
                        traversal::g()
                            .add_n("Doc", vec![("body", PropertyInput::Value(body.clone()))]),
                    )
                });
        let created = write(db, request.returning(names.clone())).await;
        names
            .iter()
            .map(|name| {
                let row = &created[name.as_str()];
                row.get(0).unwrap_or(row)["$id"].as_u64().unwrap()
            })
            .collect()
    }

    async fn set(db: &HelixDB, updates: &[(u64, &str)]) {
        let request = updates.iter().enumerate().fold(
            batch::write_batch(),
            |request, (ordinal, (id, body))| {
                request.var_as(
                    &format!("u{ordinal}"),
                    traversal::g()
                        .n(NodeRef::ids([*id]))
                        .set_property("body", PropertyValue::from(*body)),
                )
            },
        );
        write(db, request).await;
    }

    async fn ids(db: &HelixDB, predicate: Predicate) -> Vec<u64> {
        let rows = db
            .query(QueryRequest::read(
                batch::read_batch()
                    .var_as("rows", traversal::g().n_with_label("Doc").where_(predicate))
                    .returning(["rows"]),
            ))
            .await
            .unwrap();
        rows["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["$id"].as_u64().unwrap())
            .collect()
    }

    fn predicates() -> Vec<Predicate> {
        vec![
            Predicate::contains("body", "timeout"),
            Predicate::contains("body", "NCT"),
            Predicate::matches("body", GrepPattern::regex(r"NCT\d{8}")),
            Predicate::matches("body", GrepPattern::literal("STRASSE").case_insensitive()),
            Predicate::matches("body", GrepPattern::regex(r"(?i)timeout after \d+ms")),
            Predicate::starts_with("body", "rewritten"),
            Predicate::ends_with("body", "late"),
            Predicate::or(vec![
                Predicate::contains("body", "refused"),
                Predicate::contains("body", "Straße"),
            ]),
            Predicate::contains("body", "zzqqzz"),
        ]
    }

    /// Published, republished (stale documents left in older splits),
    /// queued, new and deleted documents: the lifecycle's own Active
    /// generation serves candidates, and every filter returns exactly the
    /// rows a scan returns and the model expects.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_active_generation_serves_exactly_the_rows_of_a_scan() {
        let db = HelixDB::open_with_object_store_and_config(
            "substring-lifecycle-source",
            Arc::new(InMemory::new()),
            DbConfig::new().with_index_operation_queue_tuning(
                IndexOperationQueueTuning::default().with_publication_paused_for_tests(),
            ),
        )
        .await
        .unwrap();
        db.install_index_for_tests(ValidatedDynamicIndexDefinition::Substring(
            ValidatedSubstringIndexDefinition::property(
                IndexElementKind::Node,
                "Doc",
                "body",
                gram::Scheme::V1,
            )
            .unwrap(),
        ))
        .await
        .unwrap();
        let bodies = [
            "trial NCT01234567 enrolled",
            "timeout after 15ms",
            "TIMEOUT AFTER 7MS",
            "STRASSE and Straße",
            "connection refused",
            "nothing to see",
        ];
        let mut model = (0..60)
            .map(|ordinal| match ordinal % 7 {
                6 => None,
                index => Some(bodies[index].to_owned()),
            })
            .collect::<Vec<_>>();
        let created = add(
            &db,
            &model
                .iter()
                .map(|body| {
                    body.clone()
                        .map_or(PropertyValue::I64(7), PropertyValue::from)
                })
                .collect::<Vec<_>>(),
        )
        .await;
        let mut model = created
            .into_iter()
            .zip(model.drain(..))
            .collect::<std::collections::BTreeMap<_, _>>();
        publish(&db).await;
        let ids_of = |model: &std::collections::BTreeMap<u64, Option<String>>, skip, step| {
            model
                .keys()
                .copied()
                .skip(skip)
                .step_by(step)
                .take(8)
                .collect::<Vec<_>>()
        };
        // Republished: version 1 stays in the first split, stale.
        let republished = ids_of(&model, 1, 5);
        set(
            &db,
            &republished
                .iter()
                .map(|id| (*id, "rewritten NCT99999999 timeout"))
                .collect::<Vec<_>>(),
        )
        .await;
        publish(&db).await;
        // Queued: published text no longer matches, the new text is pending.
        let queued = ids_of(&model, 2, 6);
        set(
            &db,
            &queued
                .iter()
                .map(|id| (*id, "queued text ends late"))
                .collect::<Vec<_>>(),
        )
        .await;
        for id in republished {
            model.insert(id, Some("rewritten NCT99999999 timeout".to_owned()));
        }
        for id in queued {
            model.insert(id, Some("queued text ends late".to_owned()));
        }
        let late = add(&db, &[PropertyValue::from("late timeout NCT00000042 late")]).await;
        model.insert(late[0], Some("late timeout NCT00000042 late".to_owned()));
        let deleted = ids_of(&model, 3, 11);
        write(
            &db,
            batch::write_batch().var_as(
                "deleted",
                traversal::g().n(NodeRef::ids(deleted.clone())).drop(),
            ),
        )
        .await;
        for id in &deleted {
            model.remove(id);
        }

        let scanned =
            futures::future::join_all(predicates().into_iter().map(|p| ids(&db, p))).await;
        assert_eq!(db.substring_index_reads_for_lifecycle_testing(), 0);
        db.prefer_substring_index_for_lifecycle_testing();
        let indexed =
            futures::future::join_all(predicates().into_iter().map(|p| ids(&db, p))).await;
        assert!(
            db.substring_index_reads_for_lifecycle_testing() > 0,
            "the Active generation served candidates"
        );
        for ((predicate, scanned), indexed) in predicates().iter().zip(&scanned).zip(&indexed) {
            assert_eq!(indexed, scanned, "{predicate:?}");
        }
        let expected = |needle: &str| {
            model
                .iter()
                .filter(|(_, body)| body.as_deref().is_some_and(|body| body.contains(needle)))
                .map(|(id, _)| *id)
                .collect::<Vec<_>>()
        };
        assert_eq!(indexed[0], expected("timeout"));
        assert_eq!(indexed[1], expected("NCT"));
        assert!(!indexed[6].is_empty());
        db.close().await.unwrap();
    }

    /// A planner key and scheme name exactly the definition the catalog
    /// derived them from, for nodes and edges.
    #[test]
    fn a_planner_key_names_its_canonical_definition() {
        for (element, kind) in [
            (catalog::ElementKind::Node, IndexElementKind::Node),
            (catalog::ElementKind::Edge, IndexElementKind::Edge),
        ] {
            let key = catalog::SubstringIndexKey::property(element, "Doc", "body").unwrap();
            assert_eq!(
                definition(&key, gram::Scheme::V1).unwrap(),
                ValidatedSubstringIndexDefinition::property(kind, "Doc", "body", gram::Scheme::V1)
                    .unwrap()
            );
            let all = catalog::SubstringIndexKey::try_new(
                element,
                "Doc",
                catalog::SubstringSource::AllStrings,
            )
            .unwrap();
            assert_eq!(
                definition(&all, gram::Scheme::V1).unwrap().source(),
                &SubstringSource::AllStrings
            );
        }
        // The reserved all-strings name is never a property definition.
        let reserved = catalog::SubstringIndexKey::property(
            catalog::ElementKind::Node,
            "Doc",
            catalog::ALL_STRINGS_PROPERTY,
        )
        .unwrap();
        assert!(definition(&reserved, gram::Scheme::V1).is_err());
    }
}
