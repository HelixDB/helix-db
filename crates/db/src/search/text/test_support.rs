//! Fixtures that tests of the text search share.
//!
//! They build splits, in-memory indexes and unrestricted searches directly,
//! where production goes through the text index lifecycle.

use std::sync::Arc;

use futures::StreamExt;
use slatedb::object_store::{path::Path as ObjectStorePath, ObjectMeta, ObjectStore};
use tantivy::{Index, IndexReader};
use uuid::Uuid;

use crate::config::{TextAnalyzerKind, TextIndexDefinition};
use crate::error::HelixDbError;

/// Persists `documents` as one split and returns a manifest of a fresh
/// generation that holds it, or `None` when there are no documents.
pub(crate) async fn persist_documents_as_manifest(
    store: &Arc<dyn ObjectStore>,
    db_path: &str,
    definition: &TextIndexDefinition,
    index_name: &str,
    documents: &[super::TextDocumentInput],
) -> Result<Option<super::TextIndexGenerationManifest>, HelixDbError> {
    let Some(split) =
        super::persist_documents_as_split(store, db_path, definition, documents).await?
    else {
        return Ok(None);
    };

    Ok(Some(super::TextIndexGenerationManifest::new_split(
        index_name,
        Uuid::new_v4().to_string(),
        definition.analyzer(),
        definition.positions_enabled(),
        split,
    )))
}

/// Lists every object under the content-addressed blob prefix of `db_path`.
pub(crate) async fn list_blob_hashes(
    store: &Arc<dyn ObjectStore>,
    db_path: &str,
) -> Result<Vec<(ObjectStorePath, ObjectMeta)>, HelixDbError> {
    let base = db_path.trim_matches('/');
    let prefix = if base.is_empty() {
        ObjectStorePath::from("fts/blobs")
    } else {
        ObjectStorePath::from(format!("{base}/fts/blobs"))
    };
    let mut stream = store.list(Some(&prefix));
    let mut blobs = Vec::new();
    while let Some(meta) = stream.next().await.transpose()? {
        blobs.push((meta.location.clone(), meta));
    }
    Ok(blobs)
}

/// Creates an empty in-memory index with the schema and analyzers of
/// `definition`.
pub(super) fn create_ram_index(
    definition: &TextIndexDefinition,
) -> (Index, super::TextSchemaFields) {
    let (schema, fields) =
        super::build_schema(definition.analyzer(), definition.positions_enabled());
    let index = Index::create_in_ram(schema);
    super::register_analyzers(&index, definition.analyzer());
    (index, fields)
}

/// The `k` best hits for `query` over `documents` indexed in memory.
pub(super) fn search_documents(
    definition: &TextIndexDefinition,
    documents: &[super::TextDocumentInput],
    query: &str,
    k: usize,
) -> Result<Vec<super::TextSearchHit>, HelixDbError> {
    if k == 0 || documents.is_empty() {
        return Ok(Vec::new());
    }

    let (index, fields) = create_ram_index(definition);
    super::populate_index(&index, fields, documents)?;
    search_reader(
        &super::build_reader(&index)?,
        fields,
        definition.analyzer(),
        query,
        k,
    )
}

/// The `k` best hits of an unrestricted search scored with the reader's own
/// statistics.
pub(super) fn search_reader(
    reader: &IndexReader,
    fields: super::TextSchemaFields,
    analyzer: TextAnalyzerKind,
    query: &str,
    k: usize,
) -> Result<Vec<super::TextSearchHit>, HelixDbError> {
    Ok(
        search_reader_candidates(reader, fields, analyzer, query, k)?
            .into_iter()
            .map(|candidate| super::TextSearchHit {
                entity_id: candidate.entity_id,
                score: candidate.score,
            })
            .collect(),
    )
}

/// The `k` best candidates of an unrestricted search scored with the reader's
/// own statistics.
pub(super) fn search_reader_candidates(
    reader: &IndexReader,
    fields: super::TextSchemaFields,
    analyzer: TextAnalyzerKind,
    query: &str,
    k: usize,
) -> Result<Vec<super::TextSearchCandidate>, HelixDbError> {
    super::search_reader_candidates_with_statistics(
        reader,
        fields,
        analyzer,
        query,
        k,
        None,
        &super::TextSearchScope::Unrestricted,
    )
}
