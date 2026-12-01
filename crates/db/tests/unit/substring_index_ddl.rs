//! Substring index DDL through public requests: the query AST, the planner,
//! the runtime catalog conversion, the canonical record, the lazy move to
//! storage version 9 and the public operation status.
//!
//! Builds run on the database's own index worker.

use helix_ast::batch;
use helix_ast::error_code::QueryErrorCode;
use helix_ast::index::{IndexSpec, SubstringIndexSource};
use helix_ast::query::QueryRequest;
use helix_ast::traversal;
use helix_planner::{catalog, ir};

use crate::encoding::v2::keys::scope::DataScope;
use crate::index_lifecycle::{
    self, IndexElementKind, IndexIdentityFamily, IndexStateV2, IndexStorageVersion,
    PublicIndexFamily, SubstringSource, ValidatedDynamicIndexDefinition,
    ValidatedSubstringIndexDefinition,
};
use crate::{HelixDB, HelixDbSource, HelixStorage, ProcessLocalDatabaseToken};

async fn storage_version(db: &HelixDB) -> IndexStorageVersion {
    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("substring DDL fixtures open writers");
    };
    crate::migrations::startup::storage_version(writer.db())
        .await
        .expect("the storage marker reads")
}

async fn write(
    db: &HelixDB,
    spec: IndexSpec,
    if_not_exists: bool,
) -> crate::Result<serde_json::Value> {
    let request = QueryRequest::write(
        batch::write_batch()
            .var_as("receipt", traversal::g().create_index_if_not_exists(spec))
            .returning(["receipt"]),
    );
    // The AST builds only `IF NOT EXISTS` creates; a plain create is the
    // same request with the flag cleared.
    let request = serde_json::from_str(&serde_json::to_string(&request).unwrap().replace(
        r#""if_not_exists":true"#,
        &format!(r#""if_not_exists":{if_not_exists}"#),
    ))
    .unwrap();
    receipt(db, request).await
}

async fn drop_index(db: &HelixDB, spec: IndexSpec) -> crate::Result<serde_json::Value> {
    receipt(
        db,
        QueryRequest::write(
            batch::write_batch()
                .var_as("receipt", traversal::g().drop_index(spec))
                .returning(["receipt"]),
        ),
    )
    .await
}

/// The DDL receipt of `request`. A build step of the database's own index
/// worker can commit between the DDL's read and its commit, so a
/// transaction conflict is retried, as a client would.
async fn receipt(db: &HelixDB, request: QueryRequest) -> crate::Result<serde_json::Value> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        match db.query(request.clone()).await {
            Err(error)
                if error.is_transaction_conflict() && std::time::Instant::now() < deadline =>
            {
                tokio::task::yield_now().await;
            }
            answer => return answer.map(|response| response["receipt"].clone()),
        }
    }
}

fn property_definition(
    element_kind: IndexElementKind,
    label: &str,
    property: &str,
) -> ValidatedDynamicIndexDefinition {
    ValidatedDynamicIndexDefinition::Substring(
        ValidatedSubstringIndexDefinition::property(
            element_kind,
            label,
            property,
            helix_grep::gram::Scheme::V1,
        )
        .expect("fixture definition validates"),
    )
}

async fn canonical(
    db: &HelixDB,
    definition: &ValidatedDynamicIndexDefinition,
) -> Option<index_lifecycle::IndexRecordV2> {
    let HelixStorage::Writer(writer) = db.storage() else {
        panic!("substring DDL fixtures open writers");
    };
    index_lifecycle::repository::load_index_record(
        writer.db(),
        DataScope::LegacyUnscoped,
        &definition.identity(),
    )
    .await
    .expect("the canonical record decodes")
}

#[tokio::test]
async fn substring_create_writes_its_record_and_version_nine_in_one_commit() {
    let token = ProcessLocalDatabaseToken::new("substring-ddl-version").unwrap();
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    let db = HelixDB::open(source()).await.expect("writer opens");
    assert_eq!(storage_version(&db).await, IndexStorageVersion::CURRENT);

    // Other families leave a store at version 8.
    write(&db, IndexSpec::node_equality("Resource", "tenant"), true)
        .await
        .expect("an equality index creates");
    assert_eq!(storage_version(&db).await, IndexStorageVersion::CURRENT);

    // A refused substring create writes nothing, the marker included.
    let reserved = write(&db, IndexSpec::node_substring("Resource", "$strings"), true)
        .await
        .expect_err("a property source never names the all-strings identity");
    assert_eq!(reserved.error_code(), QueryErrorCode::InvalidIndexModel);
    let empty = write(&db, IndexSpec::node_substring("", "payload"), true)
        .await
        .expect_err("an empty label is refused while planning");
    assert_eq!(empty.error_code(), QueryErrorCode::InvalidEmptyName);
    assert_eq!(storage_version(&db).await, IndexStorageVersion::CURRENT);

    // The first substring create moves the store to version 9.
    let node = property_definition(IndexElementKind::Node, "Resource", "payload");
    let receipt = write(&db, IndexSpec::node_substring("Resource", "payload"), true)
        .await
        .expect("a node substring index creates");
    assert_eq!(receipt["kind"], "accepted", "{receipt}");
    assert_eq!(
        storage_version(&db).await,
        IndexStorageVersion::SUBSTRING_INDEXES
    );
    let record = canonical(&db, &node).await.expect("the record committed");
    assert_eq!(record.definition(), &node);
    assert_eq!(record.identity().family(), IndexIdentityFamily::Substring);

    // Its operation is a text operation the public status names substring,
    // and the build activates the index.
    let operation_id = index_lifecycle::IndexOperationId::new(
        uuid::Uuid::parse_str(receipt["operation_id"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    let status = db
        .get_index_operation(DataScope::LegacyUnscoped, operation_id)
        .await
        .expect("the build status reads");
    assert_eq!(status.common().family, PublicIndexFamily::Substring);
    assert_eq!(
        serde_json::to_value(status.common()).unwrap()["family"],
        "substring"
    );
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            match db
                .get_index_operation(DataScope::LegacyUnscoped, operation_id)
                .await
                .expect("the build status reads")
            {
                index_lifecycle::IndexOperationStatus::Succeeded { .. } => break,
                index_lifecycle::IndexOperationStatus::Queued { .. }
                | index_lifecycle::IndexOperationStatus::Running { .. } => {
                    tokio::task::yield_now().await;
                }
                other @ (index_lifecycle::IndexOperationStatus::Blocked { .. }
                | index_lifecycle::IndexOperationStatus::Aborted { .. }) => {
                    panic!("the substring build did not succeed: {other:?}")
                }
            }
        }
    })
    .await
    .expect("the substring build finishes");
    assert!(matches!(
        canonical(&db, &node).await.unwrap().state(),
        IndexStateV2::Active { .. }
    ));

    // Duplicate creates converge or fail without touching the marker.
    let again = write(&db, IndexSpec::node_substring("Resource", "payload"), true)
        .await
        .expect("IF NOT EXISTS converges on the active index");
    assert_eq!(again["kind"], "already_active", "{again}");
    let duplicate = write(&db, IndexSpec::node_substring("Resource", "payload"), false)
        .await
        .expect_err("a plain duplicate create fails");
    assert!(
        matches!(duplicate, crate::error::HelixDbError::IndexAlreadyExists(_)),
        "{duplicate:?}"
    );

    // An all-strings index of the same label is another identity: it
    // creates beside the property index and converges the same way.
    let all_strings_spec = IndexSpec::NodeSubstring {
        label: "Resource".to_string(),
        source: SubstringIndexSource::AllStrings,
    };
    let all_strings = ValidatedDynamicIndexDefinition::Substring(
        ValidatedSubstringIndexDefinition::try_new(
            IndexElementKind::Node,
            "Resource",
            SubstringSource::AllStrings,
            helix_grep::gram::Scheme::V1,
        )
        .unwrap(),
    );
    let receipt = write(&db, all_strings_spec.clone(), false)
        .await
        .expect("an all-strings substring index creates");
    assert_eq!(receipt["kind"], "accepted", "{receipt}");
    let record = canonical(&db, &all_strings)
        .await
        .expect("the all-strings record committed");
    assert_eq!(record.definition(), &all_strings);
    assert_eq!(
        record.identity().property().as_str(),
        index_lifecycle::ALL_STRINGS_PROPERTY
    );
    assert!(canonical(&db, &node).await.is_some());
    let again = write(&db, all_strings_spec.clone(), true)
        .await
        .expect("IF NOT EXISTS converges on the all-strings index");
    assert_ne!(again["kind"], "accepted", "{again}");
    drop_index(&db, all_strings_spec)
        .await
        .expect("the all-strings index drops, building or active");

    // Edges, and a second substring index, keep version 9.
    let edge = property_definition(IndexElementKind::Edge, "CALLS", "body");
    write(&db, IndexSpec::edge_substring("CALLS", "body"), false)
        .await
        .expect("an edge substring index creates");
    assert!(canonical(&db, &edge).await.is_some());
    assert_eq!(
        storage_version(&db).await,
        IndexStorageVersion::SUBSTRING_INDEXES
    );

    // A drop never lowers the version.
    drop_index(&db, IndexSpec::edge_substring("CALLS", "body"))
        .await
        .expect("the edge index drops, building or active");
    assert_eq!(
        storage_version(&db).await,
        IndexStorageVersion::SUBSTRING_INDEXES
    );
    db.close().await.expect("writer closes");

    // A version 9 store reopens as a writer and as a reader.
    let db = HelixDB::open(source())
        .await
        .expect("version 9 writer reopens");
    assert_eq!(
        storage_version(&db).await,
        IndexStorageVersion::SUBSTRING_INDEXES
    );
    assert!(canonical(&db, &node).await.is_some());
    db.close().await.expect("writer closes");
    let reader = HelixDB::open_reader_for_server(source(), crate::DbConfig::new())
        .await
        .expect("version 9 reader opens");
    reader.close().await.expect("reader closes");
}

#[test]
fn substring_ddl_specs_resolve_to_canonical_definitions_and_identities() {
    let label = ir::NonEmptyString::new("Resource").unwrap();
    let payload = catalog::SubstringSource::Property(ir::NonEmptyString::new("payload").unwrap());
    let node =
        super::dynamic_index_definition_from_create_spec(&ir::IndexDdlCreateSpec::NodeSubstring {
            label: label.clone(),
            source: payload.clone(),
        })
        .unwrap();
    assert_eq!(
        node,
        property_definition(IndexElementKind::Node, "Resource", "payload")
    );
    let edge =
        super::dynamic_index_definition_from_create_spec(&ir::IndexDdlCreateSpec::EdgeSubstring {
            label: label.clone(),
            source: payload.clone(),
        })
        .unwrap();
    assert_eq!(
        edge,
        property_definition(IndexElementKind::Edge, "Resource", "payload")
    );
    assert_eq!(
        super::dynamic_index_definition_from_create_spec(&ir::IndexDdlCreateSpec::NodeSubstring {
            label: label.clone(),
            source: catalog::SubstringSource::AllStrings,
        })
        .unwrap(),
        ValidatedDynamicIndexDefinition::Substring(
            ValidatedSubstringIndexDefinition::try_new(
                IndexElementKind::Node,
                "Resource",
                SubstringSource::AllStrings,
                helix_grep::gram::Scheme::V1,
            )
            .unwrap(),
        )
    );
    // The reserved name is still no property.
    assert!(matches!(
        super::dynamic_index_definition_from_create_spec(&ir::IndexDdlCreateSpec::EdgeSubstring {
            label: label.clone(),
            source: catalog::SubstringSource::Property(
                ir::NonEmptyString::new(index_lifecycle::ALL_STRINGS_PROPERTY).unwrap()
            ),
        }),
        Err(crate::error::HelixDbError::InvalidIndexV2Model(_))
    ));

    // DROP names the identity, with `$strings` for an all-strings source.
    for (spec, element_kind, property) in [
        (
            ir::IndexDdlDropSpec::NodeSubstring {
                label: label.clone(),
                source: payload.clone(),
            },
            IndexElementKind::Node,
            "payload",
        ),
        (
            ir::IndexDdlDropSpec::EdgeSubstring {
                label: label.clone(),
                source: catalog::SubstringSource::AllStrings,
            },
            IndexElementKind::Edge,
            index_lifecycle::ALL_STRINGS_PROPERTY,
        ),
    ] {
        let identity = super::dynamic_index_identity_from_drop_spec(&spec).unwrap();
        assert_eq!(identity.family(), IndexIdentityFamily::Substring);
        assert_eq!(identity.element_kind(), element_kind);
        assert_eq!(identity.label().as_str(), "Resource");
        assert_eq!(identity.property().as_str(), property);
    }

    // DROP resolves through the canonical record, and only its own identity.
    let drop_node = ir::IndexDdlDropSpec::NodeSubstring {
        label: label.clone(),
        source: payload.clone(),
    };
    assert_eq!(
        super::dynamic_index_definition_from_canonical_drop_spec(&drop_node, &node).unwrap(),
        node
    );
    assert!(matches!(
        super::dynamic_index_definition_from_canonical_drop_spec(&drop_node, &edge),
        Err(crate::error::HelixDbError::IndexNotFound(_))
    ));
    let text = ValidatedDynamicIndexDefinition::try_from(
        crate::config::TextIndexDefinition::new_node("Resource", "payload").unwrap(),
    )
    .unwrap();
    assert!(matches!(
        super::dynamic_index_definition_from_canonical_drop_spec(&drop_node, &text),
        Err(crate::error::HelixDbError::IndexNotFound(_))
    ));
    assert!(matches!(
        super::dynamic_index_definition_from_drop_spec(
            &drop_node,
            &crate::config::RuntimeIndexCatalog::new()
        ),
        Err(crate::error::HelixDbError::IndexNotFound(_))
    ));
}

#[test]
fn the_planner_catalog_keeps_substring_indexes_apart_from_text_indexes() {
    let mut indexes = crate::config::RuntimeIndexCatalog::new();
    let node = property_definition(IndexElementKind::Node, "Resource", "payload");
    let all_strings = ValidatedDynamicIndexDefinition::Substring(
        ValidatedSubstringIndexDefinition::try_new(
            IndexElementKind::Edge,
            "CALLS",
            SubstringSource::AllStrings,
            helix_grep::gram::Scheme::V1,
        )
        .unwrap(),
    );
    indexes.insert_dynamic_index(&node);
    indexes.insert_dynamic_index(&node);
    indexes.insert_dynamic_index(&all_strings);
    assert_eq!(indexes.substring_indexes().count(), 2);

    let snapshot = indexes.planner_snapshot();
    assert!(snapshot.text.is_empty());
    let node_key =
        catalog::SubstringIndexKey::property(catalog::ElementKind::Node, "Resource", "payload")
            .unwrap();
    let edge_key = catalog::SubstringIndexKey::try_new(
        catalog::ElementKind::Edge,
        "CALLS",
        catalog::SubstringSource::AllStrings,
    )
    .unwrap();
    assert_eq!(snapshot.substring.len(), 2);
    assert_eq!(
        snapshot.substring[&node_key],
        catalog::SubstringIndexMeta::new(
            ir::NonEmptyString::new("substring:node:Resource:payload").unwrap(),
            helix_grep::gram::Scheme::V1,
        )
    );
    assert_eq!(
        snapshot.substring[&edge_key].index_id.as_ref(),
        "substring:edge:CALLS:$strings"
    );

    // DROP resolves the catalog's exact definition.
    assert_eq!(
        super::dynamic_index_definition_from_drop_spec(
            &ir::IndexDdlDropSpec::EdgeSubstring {
                label: ir::NonEmptyString::new("CALLS").unwrap(),
                source: catalog::SubstringSource::AllStrings,
            },
            &indexes,
        )
        .unwrap(),
        all_strings
    );
}
