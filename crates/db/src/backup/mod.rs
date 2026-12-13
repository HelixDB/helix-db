//! Storage primitives for tools that back up and restore a Helix store
//! outside a [`crate::HelixDB`] handle.
//!
//! A backup copies a store's SlateDB objects and the text-index blobs its rows
//! reference, then proves the copy readable with raw SlateDB readers. Those
//! readers need what only this crate knows: the merge operator, which rows
//! name blobs and where each blob lives, and the store's storage version.
//! Nothing here writes: every function reads rows or builds values.

use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::sync::Arc;

use slatedb::object_store::path::Path as ObjectStorePath;
use slatedb::{DbReadOps, ValueDeletable};

use crate::encoding::v2::keys::scope::{DataScope, TenantId, TENANT_KEY_PREFIX};
use crate::encoding::v2::keys::{ManagedIndexKey, RecordKind, ScopedKey};
use crate::encoding::v2::values::{decode_build_artifact, decode_manifest_page};
use crate::error::{HelixDbError, Result};
pub use crate::index_lifecycle::BlobRef;
use crate::index_lifecycle::IndexStorageVersion;

/// Helix's merge operator, for raw [`slatedb::DbReader`]s that must resolve
/// merge rows (edges, membership bitmaps, counters, queue rows).
///
/// A reader opened without it fails on the first merge row it resolves.
///
/// ```
/// use std::sync::Arc;
///
/// use db::{HelixDB, HelixDbSource};
/// use slatedb::object_store::{memory::InMemory, ObjectStore};
/// use slatedb::DbReader;
///
/// # tokio_test::block_on(async {
/// let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
/// let source = HelixDbSource::ObjectStore { database: "db".to_string(), store: Arc::clone(&store) };
/// HelixDB::open(source).await.unwrap().close().await.unwrap();
///
/// let reader = DbReader::builder("db", store)
///     .with_merge_operator(db::backup::merge_operator())
///     .build()
///     .await
///     .unwrap();
/// reader.close().await.unwrap();
/// # });
/// ```
pub fn merge_operator() -> Arc<dyn slatedb::MergeOperator + Send + Sync> {
    Arc::new(crate::merge_operator::HelixMergeOperator::new())
}

/// The blobs one physical row references.
///
/// Only text manifest pages and text build artifacts reference blobs, in any
/// data scope. Every other key, and a tombstone on a text key, gives
/// `Ok(vec![])`. Text rows are only ever put whole, so a merge operand on one,
/// a text key that does not parse, or a value that does not decode is
/// [`HelixDbError::IndexCatalogCorruption`]. Works on WAL rows
/// ([`slatedb::RowEntry`]) as well as on resolved reads.
///
/// ```
/// use slatedb::bytes::Bytes;
/// use slatedb::ValueDeletable;
///
/// // A graph row and a global row reference no blob.
/// let value = ValueDeletable::Value(Bytes::from_static(b"row"));
/// assert!(db::backup::text_blob_refs(&[0x00, 1, 2], &value).unwrap().is_empty());
/// assert!(db::backup::text_blob_refs(&[0xFE; 18], &value).unwrap().is_empty());
///
/// // A text manifest page key that does not parse is corrupt, whatever its value.
/// let page_key = [0x06, 0x07];
/// assert!(db::backup::text_blob_refs(&page_key, &ValueDeletable::Tombstone).is_err());
/// ```
pub fn text_blob_refs(key: &[u8], value: &ValueDeletable) -> Result<Vec<BlobRef>> {
    const PAGE: u8 = RecordKind::TextManifestPage.as_u8();
    const ARTIFACT: u8 = RecordKind::TextBuildArtifact.as_u8();
    const DATA_PREFIX: u8 = ScopedKey::key_prefix();
    // A key that opens a tenant envelope too short to hold a tenant ID is no
    // data key, so no text key either.
    let Ok((scope, logical)) = DataScope::split_physical_key(key) else {
        return Ok(Vec::new());
    };
    let kind = match logical {
        [DATA_PREFIX, kind @ (PAGE | ARTIFACT), ..] => *kind,
        _ => return Ok(Vec::new()),
    };
    let corrupt = |reason: String| {
        HelixDbError::IndexCatalogCorruption(format!("text row {key:02x?}: {reason}"))
    };
    ManagedIndexKey::parse_from_slice(scope, key)
        .map_err(|error| corrupt(format!("key does not parse: {error}")))?;
    let value = match value {
        ValueDeletable::Tombstone => return Ok(Vec::new()),
        ValueDeletable::Merge(_) => return Err(corrupt("merge operand".to_string())),
        ValueDeletable::Value(value) => value,
    };
    let refs = if kind == PAGE {
        decode_manifest_page(value).map(|page| page.entries().iter().map(|s| s.blob()).collect())
    } else {
        decode_build_artifact(value).map(|artifact| vec![artifact.split.blob()])
    };
    refs.map_err(|error| corrupt(format!("value does not decode: {error}")))
}

/// Every blob the store's rows reference: text manifest pages, text build
/// artifacts and legacy JSON text manifests, in the unscoped namespace and in
/// every tenant's.
///
/// Tenants are found by seeking from one tenant envelope to the next, so the
/// cost grows with the number of tenants and text rows, not with the store.
/// `read` is any reader: a [`slatedb::DbReader`] at a checkpoint gives the
/// blobs that checkpoint needs. A row that names blobs but does not decode,
/// legacy manifests included, is [`HelixDbError::IndexCatalogCorruption`].
///
/// ```
/// use std::sync::Arc;
///
/// use slatedb::object_store::memory::InMemory;
///
/// # tokio_test::block_on(async {
/// let store = slatedb::Db::open("db", Arc::new(InMemory::new())).await.unwrap();
/// assert!(db::backup::referenced_text_blobs(&store).await.unwrap().is_empty());
/// store.close().await.unwrap();
/// # });
/// ```
pub async fn referenced_text_blobs(read: &(impl DbReadOps + Sync)) -> Result<BTreeSet<BlobRef>> {
    let mut blobs = BTreeSet::new();
    scope_text_blobs(read, DataScope::LegacyUnscoped, &mut blobs).await?;
    let mut tenant_keys = read
        .scan([TENANT_KEY_PREFIX]..[TENANT_KEY_PREFIX + 1])
        .await?;
    while let Some(row) = tenant_keys.next().await? {
        let Some((tenant, _)) = DataScope::strip_tenant_envelope(&row.key) else {
            return Err(HelixDbError::IndexCatalogCorruption(format!(
                "key {:02x?} opens a tenant envelope too short to hold a tenant ID",
                row.key.as_ref()
            )));
        };
        scope_text_blobs(read, DataScope::Tenant(tenant), &mut blobs).await?;
        let Some(next) = tenant.as_u128().checked_add(1) else {
            break;
        };
        let mut next_envelope = Vec::with_capacity(DataScope::Tenant(tenant).encoded_len());
        DataScope::Tenant(TenantId::from_u128(next)).encode_key_prefix(&mut next_envelope);
        tenant_keys.seek(next_envelope).await?;
    }
    Ok(blobs)
}

/// Adds the blobs of one scope's text rows and legacy manifests to `blobs`.
async fn scope_text_blobs(
    read: &(impl DbReadOps + Sync),
    scope: DataScope,
    blobs: &mut BTreeSet<BlobRef>,
) -> Result<()> {
    for kind in [RecordKind::TextManifestPage, RecordKind::TextBuildArtifact] {
        let prefix = ManagedIndexKey::data_prefix(scope, ScopedKey::logical_prefix(kind));
        let mut rows = read.scan_prefix(prefix, ..).await?;
        while let Some(row) = rows.next().await? {
            blobs.extend(text_blob_refs(&row.key, &ValueDeletable::Value(row.value))?);
        }
    }
    let prefix = crate::search::make_text_index_manifest_scan_prefix_scoped(scope);
    let mut manifests = read.scan_prefix(prefix, ..).await?;
    while let Some(row) = manifests.next().await? {
        let manifest =
            crate::encoding::v2::legacy::text::manifest::decode(&row.value).map_err(|error| {
                HelixDbError::IndexCatalogCorruption(format!(
                    "legacy text manifest {:02x?} does not decode: {error}",
                    row.key.as_ref()
                ))
            })?;
        blobs.extend(
            std::iter::once(&manifest.split)
                .chain(&manifest.splits)
                .map(|split| BlobRef::new(split.blob.sha256, split.blob.size_bytes)),
        );
    }
    Ok(())
}

/// Object key of `blob` in the store whose database path is `db_path`:
/// `<db_path>/fts/blobs/<lowercase sha256 hex>`, with `db_path`'s surrounding
/// slashes dropped exactly as uploads drop them.
///
/// ```
/// use db::backup::{text_blob_key, BlobRef};
///
/// let blob = BlobRef::new([0xab; 32], 7);
/// let hex = "ab".repeat(32);
/// assert_eq!(text_blob_key("clusters/c/db", &blob).as_ref(), format!("clusters/c/db/fts/blobs/{hex}"));
/// assert_eq!(text_blob_key("/db/", &blob).as_ref(), format!("db/fts/blobs/{hex}"));
/// assert_eq!(text_blob_key("", &blob).as_ref(), format!("fts/blobs/{hex}"));
/// ```
pub fn text_blob_key(db_path: &str, blob: &BlobRef) -> ObjectStorePath {
    crate::search::text::blob_object_store_path(db_path, *blob.hash())
}

/// Version of the store's on-disk index format, as its StorageVersion row
/// records it.
///
/// ```
/// use db::backup::StorageVersion;
///
/// assert_eq!(StorageVersion::CURRENT.get().get(), 0x0008);
/// assert_eq!(StorageVersion::MAX_SUPPORTED.get().get(), 0x000A);
/// assert!(StorageVersion::CURRENT <= StorageVersion::MAX_SUPPORTED);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StorageVersion(NonZeroU16);

impl StorageVersion {
    /// The version this binary's bootstrap writes.
    ///
    /// ```
    /// assert_eq!(db::backup::StorageVersion::CURRENT.get().get(), 0x0008);
    /// ```
    pub const CURRENT: Self = Self::of(IndexStorageVersion::CURRENT);
    /// The newest version this binary opens.
    ///
    /// ```
    /// use db::backup::StorageVersion;
    ///
    /// assert_eq!(StorageVersion::MAX_SUPPORTED.get().get(), 0x000A);
    /// assert!(StorageVersion::CURRENT <= StorageVersion::MAX_SUPPORTED);
    /// ```
    pub const MAX_SUPPORTED: Self = Self::of(IndexStorageVersion::MAX_SUPPORTED);

    const fn of(version: IndexStorageVersion) -> Self {
        match NonZeroU16::new(version.get()) {
            Some(version) => Self(version),
            None => panic!("index storage versions are non-zero"),
        }
    }

    /// The raw version number.
    ///
    /// ```
    /// assert_eq!(db::backup::StorageVersion::CURRENT.get().get(), 8);
    /// ```
    pub const fn get(self) -> NonZeroU16 {
        self.0
    }
}

/// The store's StorageVersion row: `None` on a store no V2 writer ever opened,
/// an error if the row does not decode as a storage version.
///
/// ```
/// use std::sync::Arc;
///
/// use db::backup::{storage_version, StorageVersion};
/// use db::{HelixDB, HelixDbSource};
/// use slatedb::object_store::{memory::InMemory, ObjectStore};
/// use slatedb::DbReader;
///
/// # tokio_test::block_on(async {
/// let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
/// let empty = slatedb::Db::open("db", Arc::clone(&store)).await.unwrap();
/// assert_eq!(storage_version(&empty).await.unwrap(), None);
/// empty.close().await.unwrap();
///
/// let source = HelixDbSource::ObjectStore { database: "db".to_string(), store: Arc::clone(&store) };
/// HelixDB::open(source).await.unwrap().close().await.unwrap();
/// let reader = DbReader::builder("db", store)
///     .with_merge_operator(db::backup::merge_operator())
///     .build()
///     .await
///     .unwrap();
/// assert_eq!(storage_version(&reader).await.unwrap(), Some(StorageVersion::CURRENT));
/// reader.close().await.unwrap();
/// # });
/// ```
pub async fn storage_version(read: &(impl DbReadOps + Sync)) -> Result<Option<StorageVersion>> {
    Ok(crate::migrations::startup::stored_storage_version(read)
        .await?
        .map(StorageVersion::of))
}

#[cfg(test)]
#[path = "../../tests/unit/backup.rs"]
mod tests;
