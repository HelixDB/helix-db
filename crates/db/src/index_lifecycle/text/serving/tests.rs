use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::Db;

use super::*;
use crate::config::{SecondaryIndexDefinition, TextAnalyzerKind};
use crate::index_lifecycle::{
    IndexOperationId, IndexRecordV2, IndexRevision, IndexStateTransition, PhysicalGeneration,
    ValidatedDynamicIndexDefinition,
};

/// Opens one isolated in-memory SlateDB fixture.
async fn test_db(name: &str) -> Db {
    Db::builder(name, Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap()
}

/// Constructs family-refined authority for one Active text definition.
fn active_authority(definition: ValidatedTextIndexDefinition) -> ActiveTextServingAuthority {
    let record = IndexRecordV2::building(
        IndexId::initial(),
        ValidatedDynamicIndexDefinition::Text(definition),
        IndexRevision::initial(),
        PhysicalGeneration::Text {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    let active = ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &record).unwrap();
    ActiveTextServingAuthority::try_from_active(&active).unwrap()
}

async fn put_corpus_statistics(
    db: &Db,
    authority: &ActiveTextServingAuthority,
    partition: &work::TextPartition,
    document_count: u64,
    total_token_count: u64,
) {
    db.put(
        super::super::statistics::corpus_key(
            authority.scope(),
            authority.index_id(),
            authority.generation(),
            partition,
        ),
        index_values::encode_corpus_statistics(
            &work::TextCorpusStatisticsValue::try_new(
                authority.index_id(),
                authority.generation(),
                partition.clone(),
                document_count,
                total_token_count,
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
}

async fn put_present_statistics_marker(
    db: &Db,
    authority: &ActiveTextServingAuthority,
    partition: &work::TextPartition,
    entity: index_keys::IndexEntity,
) {
    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextStatisticsEntity(index_keys::TextStatisticsEntityKey {
                index_id: authority.index_id(),
                generation: authority.generation(),
                entity,
            }),
        ),
        index_values::encode_statistics_entity(&work::TextStatisticsEntityValue {
            index_id: authority.index_id(),
            generation: authority.generation(),
            entity_kind: entity.kind,
            entity_id: entity.id,
            contribution: work::TextStatisticsContribution::try_present(
                partition.clone(),
                [0x31; 32],
                1,
                vec![bytes::Bytes::from_static(b"body")],
            )
            .unwrap(),
        }),
    )
    .await
    .unwrap();
}

#[test]
fn serving_authority_rejects_another_active_family() {
    let record = IndexRecordV2::building(
        IndexId::initial(),
        ValidatedDynamicIndexDefinition::try_from(
            SecondaryIndexDefinition::node_equality("Document", "body").unwrap(),
        )
        .unwrap(),
        IndexRevision::initial(),
        PhysicalGeneration::Secondary {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    let active = ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &record).unwrap();
    assert!(matches!(
        ActiveTextServingAuthority::try_from_active(&active),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason == "text serving authority received another Active family"
    ));
}

#[tokio::test]
async fn root_page_and_entity_state_reads_crosscheck_exact_ownership() {
    let db = test_db("text-serving-owned-rows").await;
    let authority = active_authority(
        ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            None::<String>,
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap(),
    );
    let partition = work::TextPartition::Unpartitioned;
    let root_key = index_keys::TextManifestRootKey {
        index_id: authority.index_id(),
        generation: authority.generation(),
        partition: partition.fingerprint(),
    };
    let split = work::SplitRef::try_new(
        work::BlobRef::new([7; 32], 100),
        80,
        20,
        0,
        100,
        work::SplitPruning::Unavailable,
    )
    .unwrap();
    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextManifestRoot(root_key),
        ),
        index_values::encode_manifest_root(
            &work::TextManifestRootValue::try_new(
                authority.index_id(),
                authority.generation(),
                partition.clone(),
                TextManifestRevision::new(2).unwrap(),
                1,
                1,
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    put_corpus_statistics(&db, &authority, &partition, 1, 1).await;
    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextManifestPage(index_keys::TextManifestPageKey {
                root: root_key,
                page: 0,
            }),
        ),
        index_values::encode_manifest_page(
            &work::TextManifestPageValue::try_new(
                authority.index_id(),
                authority.generation(),
                partition.clone(),
                0,
                vec![split],
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    let entity = index_keys::IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(42),
    };
    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey {
                root: root_key,
                entity,
            }),
        ),
        index_values::encode_text_entity_state(&work::TextEntityStateValue {
            index_id: authority.index_id(),
            generation: authority.generation(),
            partition: partition.clone(),
            entity_kind: entity.kind,
            entity_id: entity.id,
            logical_version: TextLogicalVersion::initial(),
            live: true,
        }),
    )
    .await
    .unwrap();
    put_present_statistics_marker(&db, &authority, &partition, entity).await;

    let root = load_active_manifest_root(&db, &authority, &partition)
        .await
        .unwrap()
        .unwrap();
    let roots = load_active_manifest_roots(&db, &authority).await.unwrap();
    assert_eq!(roots.len(), 1);
    assert_eq!(roots[0].partition(), &partition);
    assert_eq!(root.page_count(), 1);
    assert_eq!(root.split_count(), 1);
    assert_eq!(
        load_active_manifest_page(&db, &root, 0).await.unwrap(),
        vec![split]
    );
    assert!(load_active_manifest_page(&db, &root, 1).await.is_err());
    let state = load_active_entity_state(&db, &root, 42).await.unwrap();
    assert_eq!(state.logical_version(), 1);
    assert!(state.is_live());
    assert!(load_active_entity_state(&db, &root, 99).await.is_err());
    db.close().await.unwrap();
}

#[tokio::test]
async fn missing_roots_distinguish_tenant_absence_from_unpartitioned_corruption() {
    let db = test_db("text-serving-missing-roots").await;
    let unpartitioned = active_authority(
        ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            None::<String>,
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap(),
    );
    assert!(matches!(
        load_active_manifest_root(&db, &unpartitioned, &work::TextPartition::Unpartitioned).await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    assert!(load_active_manifest_roots(&db, &unpartitioned)
        .await
        .is_err());

    let partitioned = active_authority(
        ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            Some("tenant_id"),
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap(),
    );
    let tenant = work::TextPartition::try_tenant_value(bytes::Bytes::from_static(b"acme")).unwrap();
    assert!(load_active_manifest_root(&db, &partitioned, &tenant)
        .await
        .unwrap()
        .is_none());
    assert!(load_active_manifest_roots(&db, &partitioned)
        .await
        .unwrap()
        .is_empty());
    assert!(
        load_active_manifest_root(&db, &partitioned, &work::TextPartition::Unpartitioned,)
            .await
            .is_err()
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn empty_root_corpus_states_match_for_point_and_enumeration_serving() {
    let db = test_db("text-serving-empty-root-corpus-states").await;
    let authority = active_authority(
        ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            None::<String>,
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap(),
    );
    let partition = work::TextPartition::Unpartitioned;
    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextManifestRoot(index_keys::TextManifestRootKey {
                index_id: authority.index_id(),
                generation: authority.generation(),
                partition: partition.fingerprint(),
            }),
        ),
        index_values::encode_manifest_root(&work::TextManifestRootValue::empty(
            authority.index_id(),
            authority.generation(),
            partition.clone(),
        )),
    )
    .await
    .unwrap();

    assert!(load_active_manifest_root(&db, &authority, &partition)
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        load_active_manifest_roots(&db, &authority)
            .await
            .unwrap()
            .len(),
        1
    );

    put_corpus_statistics(&db, &authority, &partition, 0, 0).await;
    assert!(load_active_manifest_root(&db, &authority, &partition)
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        load_active_manifest_roots(&db, &authority)
            .await
            .unwrap()
            .len(),
        1
    );

    put_corpus_statistics(&db, &authority, &partition, 1, 1).await;
    for error in [
        load_active_manifest_root(&db, &authority, &partition)
            .await
            .expect_err("point serving rejects live corpus totals under an empty root"),
        load_active_manifest_roots(&db, &authority)
            .await
            .expect_err("enumeration rejects live corpus totals under an empty root"),
    ] {
        assert!(matches!(
            error,
            HelixDbError::IndexCatalogCorruption(reason)
                if reason
                    == "empty Active text manifest retains non-empty corpus statistics"
        ));
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn page_and_state_reads_reject_cross_owned_values() {
    let db = test_db("text-serving-cross-owned-rows").await;
    let authority = active_authority(
        ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            None::<String>,
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap(),
    );
    let partition = work::TextPartition::Unpartitioned;
    let root_key = index_keys::TextManifestRootKey {
        index_id: authority.index_id(),
        generation: authority.generation(),
        partition: partition.fingerprint(),
    };
    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextManifestRoot(root_key),
        ),
        index_values::encode_manifest_root(
            &work::TextManifestRootValue::try_new(
                authority.index_id(),
                authority.generation(),
                partition.clone(),
                TextManifestRevision::new(2).unwrap(),
                1,
                1,
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    put_corpus_statistics(&db, &authority, &partition, 1, 1).await;
    let split = work::SplitRef::try_new(
        work::BlobRef::new([9; 32], 100),
        80,
        20,
        0,
        100,
        work::SplitPruning::Unavailable,
    )
    .unwrap();
    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextManifestPage(index_keys::TextManifestPageKey {
                root: root_key,
                page: 0,
            }),
        ),
        index_values::encode_manifest_page(
            &work::TextManifestPageValue::try_new(
                authority.index_id(),
                authority.generation(),
                partition.clone(),
                1,
                vec![split],
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    let entity = index_keys::IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(42),
    };
    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey {
                root: root_key,
                entity,
            }),
        ),
        index_values::encode_text_entity_state(&work::TextEntityStateValue {
            index_id: authority.index_id(),
            generation: authority.generation(),
            partition: partition.clone(),
            entity_kind: entity.kind,
            entity_id: entity.id,
            logical_version: TextLogicalVersion::new(2).unwrap(),
            live: true,
        }),
    )
    .await
    .unwrap();

    let root = load_active_manifest_root(&db, &authority, &partition)
        .await
        .unwrap()
        .unwrap();
    assert!(load_active_manifest_page(&db, &root, 0).await.is_err());
    assert!(load_active_entity_state(&db, &root, 42).await.is_err());
    db.close().await.unwrap();
}

#[tokio::test]
async fn serving_reads_reject_missing_and_wrong_typed_rows() {
    let db = test_db("text-serving-missing-and-wrong-typed-rows").await;
    let authority = active_authority(
        ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Document",
            "body",
            None::<String>,
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap(),
    );
    let partition = work::TextPartition::Unpartitioned;
    let root_key = index_keys::TextManifestRootKey {
        index_id: authority.index_id(),
        generation: authority.generation(),
        partition: partition.fingerprint(),
    };
    let scoped_root_key = scoped_key(
        authority.scope(),
        index_keys::ScopedKey::TextManifestRoot(root_key),
    );
    let split = work::SplitRef::try_new(
        work::BlobRef::new([19; 32], 100),
        80,
        20,
        0,
        100,
        work::SplitPruning::Unavailable,
    )
    .unwrap();
    db.put(
        scoped_root_key.clone(),
        index_values::encode_manifest_page(
            &work::TextManifestPageValue::try_new(
                authority.index_id(),
                authority.generation(),
                partition.clone(),
                0,
                vec![split],
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(
        load_active_manifest_root(&db, &authority, &partition).await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason == "text manifest root key contains another typed value kind"
    ));

    db.put(
        scoped_root_key.clone(),
        index_values::encode_manifest_root(
            &work::TextManifestRootValue::try_new(
                IndexId::new(2).unwrap(),
                authority.generation(),
                partition.clone(),
                TextManifestRevision::initial(),
                1,
                1,
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(
        load_active_manifest_root(&db, &authority, &partition).await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason == "text manifest root key/value ownership mismatch"
    ));

    let root_value = work::TextManifestRootValue::try_new(
        authority.index_id(),
        authority.generation(),
        partition.clone(),
        TextManifestRevision::new(2).unwrap(),
        1,
        1,
    )
    .unwrap();
    let encoded_root = index_values::encode_manifest_root(&root_value);
    db.put(scoped_root_key, encoded_root.clone()).await.unwrap();
    put_corpus_statistics(&db, &authority, &partition, 1, 1).await;
    let root = load_active_manifest_root(&db, &authority, &partition)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        load_active_manifest_page(&db, &root, 0).await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason == "Active text manifest root references a missing page"
    ));

    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextManifestPage(index_keys::TextManifestPageKey {
                root: root_key,
                page: 0,
            }),
        ),
        encoded_root.clone(),
    )
    .await
    .unwrap();
    assert!(matches!(
        load_active_manifest_page(&db, &root, 0).await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason == "text manifest page key contains another typed value kind"
    ));

    db.put(
        scoped_key(
            authority.scope(),
            index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey {
                root: root_key,
                entity: index_keys::IndexEntity {
                    kind: IndexElementKind::Node,
                    id: IndexEntityId::new(42),
                },
            }),
        ),
        encoded_root,
    )
    .await
    .unwrap();
    assert!(matches!(
        load_active_entity_state(&db, &root, 42).await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason == "text entity-state key contains another typed value kind"
    ));

    db.close().await.unwrap();
}

/// A substring root loads unpartitioned with its exact counts; a
/// missing root, a corpus statistics row (S6) or a ranked handle is
/// corruption, never an empty generation.
#[tokio::test]
async fn substring_roots_load_unpartitioned_and_refuse_statistics_rows() {
    let db = test_db("substring-serving-root").await;
    let definition = crate::index_lifecycle::ValidatedSubstringIndexDefinition::property(
        IndexElementKind::Node,
        "Doc",
        "body",
        helix_grep::gram::Scheme::V1,
    )
    .unwrap();
    let record = IndexRecordV2::building(
        IndexId::initial(),
        ValidatedDynamicIndexDefinition::Substring(definition.clone()),
        IndexRevision::initial(),
        PhysicalGeneration::Text {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    let handle = ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &record).unwrap();
    assert_eq!(handle.substring_definition(), Some(&definition));
    assert!(handle.text_definition().is_none());
    assert!(ActiveTextServingAuthority::try_from_active(&handle).is_err());
    let authority = ActiveSubstringServingAuthority::try_from_active(&handle).unwrap();
    assert_eq!(authority.definition(), &definition);
    let ranked = active_authority(
        ValidatedTextIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            "body",
            None::<&str>,
            TextAnalyzerKind::Standard,
            false,
        )
        .unwrap(),
    );
    let ranked_handle = IndexRecordV2::building(
        IndexId::initial(),
        ValidatedDynamicIndexDefinition::Text(ranked.definition().clone()),
        IndexRevision::initial(),
        PhysicalGeneration::Text {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    assert!(ActiveSubstringServingAuthority::try_from_active(
        &ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &ranked_handle).unwrap()
    )
    .is_err());

    assert!(matches!(
        load_active_substring_manifest_root(&db, &authority).await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason == "Active substring generation has no manifest root"
    ));
    let partition = work::TextPartition::Unpartitioned;
    let root_key = scoped_key(
        authority.scope(),
        index_keys::ScopedKey::TextManifestRoot(index_keys::TextManifestRootKey {
            index_id: authority.index_id(),
            generation: authority.generation(),
            partition: partition.fingerprint(),
        }),
    );
    db.put(
        &root_key,
        index_values::encode_manifest_root(
            &work::TextManifestRootValue::try_new(
                authority.index_id(),
                authority.generation(),
                partition.clone(),
                TextManifestRevision::new(3).unwrap(),
                1,
                2,
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    let root = load_active_substring_manifest_root(&db, &authority)
        .await
        .unwrap();
    assert_eq!(root.partition(), &partition);
    assert_eq!((root.page_count(), root.split_count()), (1, 2));

    db.put(
        super::super::statistics::corpus_key(
            authority.scope(),
            authority.index_id(),
            authority.generation(),
            &partition,
        ),
        index_values::encode_corpus_statistics(
            &work::TextCorpusStatisticsValue::try_new(
                authority.index_id(),
                authority.generation(),
                partition.clone(),
                1,
                1,
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    assert!(matches!(
        load_active_substring_manifest_root(&db, &authority).await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason == "Active substring generation holds a corpus statistics row"
    ));
    db.close().await.unwrap();
}
