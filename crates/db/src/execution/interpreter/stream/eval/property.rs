//! Row-property lookup contracts.

use std::collections::BTreeMap;

use super::*;
use crate::encoding::v2::values::property::view;

/// Lazy stored-value resolver owned by one input row's evaluation, or by one
/// record batch of rows whose records it prefetched.
///
/// Cache absence means an element has not been visited. [`CachedPropertyBlob::Missing`]
/// records a completed negative lookup, so repeated missing fields remain lazy without
/// repeating storage I/O. The cache is keyed by element, never by row, so rows sharing
/// one resolver read each record once and resolve the same values they would alone.
/// Resolved values are deliberately not cached because virtual properties belong to
/// the row or binding that requested them.
///
/// A batch owner's read errors precede row evaluation, and so do decode errors
/// in current-element records prefetched with [`Validation::OnLoad`]. Records
/// prefetched with [`Validation::AtFirstLookup`] and endpoint node records are
/// validated at their first lookup, preserving their decode-error order
/// relative to expressions and earlier rows.
///
/// A batch operator prefetches with [`Self::prefetch_rows`], so rows sharing an element
/// read it once.
///
/// Records are validated once when loaded and then read in place: a lookup
/// deserializes only the value it returns. Aligned copies of unaligned records
/// return to the resolver's buffers when their record leaves the cache.
pub(in crate::execution::interpreter::stream) struct RowValueResolver<'ctx, 'db> {
    context: &'ctx ExecutionContext<'db>,
    property_blobs: BTreeMap<ElementRef, CachedPropertyBlob>,
    edge_endpoints: BTreeMap<u64, Option<(u64, u64)>>,
    buffers: view::Buffers,
}

impl<'ctx, 'db> RowValueResolver<'ctx, 'db> {
    pub(in crate::execution::interpreter::stream) fn new(
        context: &'ctx ExecutionContext<'db>,
    ) -> Self {
        Self {
            context,
            property_blobs: BTreeMap::new(),
            edge_endpoints: BTreeMap::new(),
            buffers: view::Buffers::default(),
        }
    }

    /// A resolver that borrows aligned copies from `buffers`, given back by
    /// [`Self::into_buffers`], and, given `record`, holds an element's record
    /// the caller already read from this request's view, as a storage scan
    /// does.
    ///
    /// The record is cached in place of a storage read. Evaluation reads it
    /// through [`ExecutionContext::read_scanned`], which accounts for it as
    /// that read, and validates it, only when it first needs it, exactly where
    /// that read would have happened, so errors, their timing, budget use and
    /// read usage are unchanged.
    pub(in crate::execution::interpreter::stream) fn with_record(
        context: &'ctx ExecutionContext<'db>,
        record: Option<(ElementRef, storage::ScannedRecord)>,
        buffers: view::Buffers,
    ) -> Self {
        let mut resolver = Self {
            buffers,
            ..Self::new(context)
        };
        let Some((element, record)) = record else {
            return resolver;
        };
        debug_assert_eq!(
            record.key,
            context.property_blob_key(&element),
            "a scanned record is the stored record of its element"
        );
        resolver
            .property_blobs
            .insert(element, CachedPropertyBlob::Scanned(record));
        resolver
    }

    /// Release every cached record and return the aligned copies for reuse.
    pub(in crate::execution::interpreter::stream) fn into_buffers(mut self) -> view::Buffers {
        for blob in std::mem::take(&mut self.property_blobs).into_values() {
            let CachedPropertyBlob::Row(row) = blob else {
                continue;
            };
            row.recycle(&mut self.buffers);
        }
        self.buffers
    }

    pub(in crate::execution::interpreter::stream) async fn row_property(
        &mut self,
        row: &ExecutionRow,
        property: &ir::NonEmptyString,
    ) -> Result<Option<DbPropertyValue>> {
        self.element_property(
            row.current.as_ref(),
            Some(&row.virtual_properties),
            property,
        )
        .await
    }

    /// Read `property` of `element`, whose virtual properties shadow its record.
    pub(in crate::execution::interpreter::stream) async fn element_property(
        &mut self,
        element: Option<&ElementRef>,
        virtual_properties: Option<&RowVirtualProperties>,
        property: &ir::NonEmptyString,
    ) -> Result<Option<DbPropertyValue>> {
        match PropertySource::of(element, virtual_properties, property) {
            PropertySource::EdgeEndpoint {
                edge_id,
                endpoint,
                path,
            } => {
                let Some((from, to)) = self.edge_endpoints(edge_id).await? else {
                    return Ok(None);
                };
                let endpoint_id = endpoint.node_id(from, to);
                let Some(path) = path else {
                    return Ok(Some(DbPropertyValue::I64(
                        endpoint_id.try_into().unwrap_or(i64::MAX),
                    )));
                };
                let Some(row) = self.element_row(&ElementRef::Node(endpoint_id)).await? else {
                    return Ok(None);
                };
                Ok(row.value(path)?)
            }
            PropertySource::Known(value) => Ok(value),
            PropertySource::Record(element) => {
                let Some(row) = self.element_row(element).await? else {
                    return Ok(None);
                };
                Ok(row.value(property.as_ref())?)
            }
        }
    }

    /// Project flat stored names with one name scan. The caller excludes
    /// system fields, paths and rows with virtual properties.
    pub(in crate::execution::interpreter::stream) async fn flat_row_values(
        &mut self,
        row: &ExecutionRow,
        names: &ir::PropertyNames,
        selection: &mut view::Selection<'_>,
    ) -> Result<BTreeMap<String, DbPropertyValue>> {
        let mut object = BTreeMap::new();
        let context = self.context;
        let stored = match row.current.as_ref() {
            Some(element) => self.element_row(element).await?,
            None => None,
        };
        let mut values = stored.map(|stored| stored.selected_values(selection));
        for name in names.as_ref() {
            context.check_execution_deadline()?;
            let Some(values) = values.as_mut() else {
                continue;
            };
            if let Some(value) = values.next().expect("one slot per selected name")? {
                object.insert(name.as_ref().to_string(), value);
            }
        }
        Ok(object)
    }

    /// All stored properties of the row element, read through the cache.
    ///
    /// The `last_use` of an element releases its record from the cache; a
    /// later use reads the record again.
    pub(in crate::execution::interpreter::stream) async fn row_properties(
        &mut self,
        row: &ExecutionRow,
        last_use: bool,
    ) -> Result<Vec<Property>> {
        let Some(element) = row.current.as_ref() else {
            return Ok(Vec::new());
        };
        if !last_use {
            let Some(row) = self.element_row(element).await? else {
                return Ok(Vec::new());
            };
            return Ok(row.decode()?);
        }
        let blob = match self.property_blobs.remove(element) {
            Some(CachedPropertyBlob::Scanned(record)) => {
                decode_scanned(self.context, &mut self.buffers, &record)?
            }
            Some(CachedPropertyBlob::Prefetched(value)) => {
                decode_blob(self.context, &mut self.buffers, Some(value))?
            }
            Some(blob) => blob,
            None => self.load_blob(element).await?,
        };
        let CachedPropertyBlob::Row(row) = blob else {
            return Ok(Vec::new());
        };
        let properties = row.decode()?;
        row.recycle(&mut self.buffers);
        Ok(properties)
    }

    /// The element's validated record, loaded through the cache; `None` when
    /// the element has no record.
    async fn element_row(&mut self, element: &ElementRef) -> Result<Option<&view::Row>> {
        // The load borrows the whole resolver, so the cache is probed before
        // it rather than through a held entry.
        if !self.property_blobs.contains_key(element) {
            let blob = self.load_blob(element).await?;
            self.property_blobs.insert(element.clone(), blob);
        }
        let blob = self
            .property_blobs
            .get_mut(element)
            .expect("visited element has a cached property blob");
        // A rejected record stays cached unvalidated, so every read of it
        // fails as a repeated storage read would.
        *blob = match blob {
            CachedPropertyBlob::Scanned(record) => {
                decode_scanned(self.context, &mut self.buffers, record)?
            }
            CachedPropertyBlob::Prefetched(value) => {
                decode_blob(self.context, &mut self.buffers, Some(value.clone()))?
            }
            CachedPropertyBlob::Missing | CachedPropertyBlob::Row(_) => return Ok(blob.row()),
        };
        Ok(blob.row())
    }

    async fn load_blob(&mut self, element: &ElementRef) -> Result<CachedPropertyBlob> {
        let value = self.context.property_bytes(element).await?;
        decode_blob(self.context, &mut self.buffers, value)
    }

    /// Load the stored records of `elements` with one multi-get, validating
    /// them as `validation` says.
    ///
    /// Elements already visited by this resolver and repeated elements are
    /// read once, so a batch of rows costs one read per distinct element.
    /// Read errors of the multi-get (storage, deadline, row-memory budget)
    /// fail the prefetch.
    pub(in crate::execution::interpreter::stream) async fn prefetch<'e>(
        &mut self,
        elements: impl IntoIterator<Item = &'e ElementRef>,
        validation: Validation,
    ) -> Result<()> {
        let missing = elements
            .into_iter()
            .filter(|element| !self.property_blobs.contains_key(*element))
            .cloned()
            .collect::<std::collections::BTreeSet<_>>();
        if missing.is_empty() {
            return Ok(());
        }
        let keys = missing
            .iter()
            .map(|element| self.context.property_blob_key(element))
            .collect::<Vec<_>>();
        let values = self.context.multi_get_raw(&keys).await?;
        for (element, value) in missing.into_iter().zip(values) {
            #[cfg(test)]
            self.context.record_property_get();
            let blob = match (validation, value) {
                (Validation::OnLoad, value) => decode_blob(self.context, &mut self.buffers, value)?,
                (Validation::AtFirstLookup, None) => CachedPropertyBlob::Missing,
                (Validation::AtFirstLookup, Some(value)) => CachedPropertyBlob::Prefetched(value),
            };
            self.property_blobs.insert(element, blob);
        }
        Ok(())
    }

    /// Prefetch what reading any of `properties` from each row always loads:
    /// the row element's record and its edge endpoints, each with one
    /// multi-get, followed by the endpoint nodes needed by property paths.
    /// Records the per-row lookup would skip are never read. Under a metered
    /// row-memory budget, endpoint node records remain lazy to keep
    /// single-record admission.
    pub(in crate::execution::interpreter::stream) async fn prefetch_rows(
        &mut self,
        rows: &[ExecutionRow],
        properties: &[&ir::NonEmptyString],
    ) -> Result<()> {
        let mut edges = Vec::new();
        let mut records = Vec::new();
        let mut endpoints = Vec::new();
        for row in rows {
            for property in properties {
                match PropertySource::of(
                    row.current.as_ref(),
                    Some(&row.virtual_properties),
                    property,
                ) {
                    PropertySource::EdgeEndpoint {
                        edge_id,
                        endpoint,
                        path,
                    } => {
                        edges.push(edge_id);
                        if path.is_some()
                            && self
                                .context
                                .row_memory
                                .as_ref()
                                .filter(|budget| budget.is_metered())
                                .is_none()
                        {
                            endpoints.push((edge_id, endpoint));
                        }
                    }
                    PropertySource::Record(element) => records.push(element),
                    PropertySource::Known(_) => {}
                }
            }
        }
        self.prefetch_edge_endpoints(&edges).await?;
        self.prefetch(records, Validation::OnLoad).await?;
        // Deduplicate in place to avoid set-building and sort scratch allocations
        // when many rows select the same endpoint nodes.
        let mut nodes = Vec::with_capacity(endpoints.len());
        nodes.extend(endpoints.into_iter().filter_map(|(edge_id, endpoint)| {
            self.edge_endpoints
                .get(&edge_id)
                .copied()
                .flatten()
                .map(|(from, to)| endpoint.node_id(from, to))
        }));
        nodes.sort_unstable();
        nodes.dedup();
        nodes.retain(|id| !self.property_blobs.contains_key(&ElementRef::Node(*id)));
        if nodes.is_empty() {
            return Ok(());
        }
        let keys = nodes
            .iter()
            .map(|id| self.context.property_blob_key(&ElementRef::Node(*id)))
            .collect::<Vec<_>>();
        let values = self.context.multi_get_raw(&keys).await?;
        for (node_id, value) in nodes.into_iter().zip(values) {
            #[cfg(test)]
            self.context.record_property_get();
            // Unlike current-element records, these were decoded on demand.
            // Keep that order relative to earlier expressions and node errors.
            self.property_blobs.insert(
                ElementRef::Node(node_id),
                value.map_or(CachedPropertyBlob::Missing, CachedPropertyBlob::Prefetched),
            );
        }
        Ok(())
    }

    /// Load the endpoints of `edges` not yet visited with one multi-get.
    pub(in crate::execution::interpreter::stream) async fn prefetch_edge_endpoints(
        &mut self,
        edges: &[u64],
    ) -> Result<()> {
        let missing = edges
            .iter()
            .copied()
            .filter(|edge_id| !self.edge_endpoints.contains_key(edge_id))
            .collect::<std::collections::BTreeSet<_>>();
        if missing.is_empty() {
            return Ok(());
        }
        let keys = missing
            .iter()
            .map(|edge_id| {
                self.context.storage_key(keys::DataKeyKind::EdgeEndpoints(
                    keys::EdgeEndpointsKey::new(*edge_id),
                ))
            })
            .collect::<Vec<_>>();
        let values = self.context.multi_get_raw(&keys).await?;
        for (edge_id, value) in missing.into_iter().zip(values) {
            #[cfg(test)]
            self.context.record_endpoint_get();
            let endpoints = value
                .map(|bytes| {
                    crate::encoding::v2::values::edge_endpoints::EdgeEndpointsValue::decode(&bytes)
                        .map(|endpoints| (endpoints.source(), endpoints.target()))
                })
                .transpose()?;
            self.edge_endpoints.insert(edge_id, endpoints);
        }
        Ok(())
    }

    pub(in crate::execution::interpreter::stream) async fn edge_endpoints(
        &mut self,
        edge_id: u64,
    ) -> Result<Option<(u64, u64)>> {
        if let Some(endpoints) = self.edge_endpoints.get(&edge_id) {
            return Ok(*endpoints);
        }
        let endpoints = self.context.get_edge_endpoints(edge_id).await?;
        self.edge_endpoints.insert(edge_id, endpoints);
        Ok(endpoints)
    }
}

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn row_property(
        &self,
        row: &ExecutionRow,
        property: &ir::NonEmptyString,
    ) -> Result<Option<DbPropertyValue>> {
        RowValueResolver::new(self)
            .row_property(row, property)
            .await
    }

    /// Inspect a fixed native field set without letting decoded ownership escape
    /// its admission guard. Missing rows retain the native empty-property contract.
    pub(in crate::execution::interpreter) async fn row_properties_match(
        &self,
        row: &ExecutionRow,
        names: &[&str],
        predicate: impl FnOnce(&[Property]) -> bool,
    ) -> Result<bool> {
        let Some(element) = row.current.as_ref() else {
            return Ok(predicate(&[]));
        };
        let Some(value) = self.property_bytes(element).await? else {
            return Ok(predicate(&[]));
        };
        #[cfg(test)]
        self.record_property_decode();
        let properties = crate::query_resources::properties::Decoded::new(
            &value,
            crate::encoding::v2::values::property::prepared::Selection::Names(names),
            self.row_memory.as_ref(),
        )?;
        Ok(predicate(&properties))
    }

    async fn property_bytes(&self, element: &ElementRef) -> Result<Option<bytes::Bytes>> {
        let key = self.property_blob_key(element);
        #[cfg(test)]
        self.record_property_get();
        self.get_raw(&key).await
    }

    fn property_blob_key(&self, element: &ElementRef) -> bytes::Bytes {
        let kind = match element {
            ElementRef::Node(id) => {
                keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(*id))
            }
            ElementRef::Edge(id) => {
                keys::DataKeyKind::EdgePropertyById(keys::EdgePropertyByIdKey::new(*id))
            }
        };
        keys::DataKey::Data {
            scope: self.tenant_scope,
            kind,
        }
        .to_bytes()
    }
}

/// Where [`RowValueResolver::element_property`] finds one property.
///
/// Classifying before reading lets batch operators prefetch exactly the
/// storage the per-row lookup reads.
enum PropertySource<'r> {
    /// An endpoint of the element's edge: its id, or the endpoint node's
    /// property at `path`.
    EdgeEndpoint {
        edge_id: u64,
        endpoint: EdgeEndpoint,
        path: Option<&'r str>,
    },
    /// A value known without reading storage.
    Known(Option<DbPropertyValue>),
    /// A property of the element's stored record.
    Record(&'r ElementRef),
}

impl<'r> PropertySource<'r> {
    fn of(
        element: Option<&'r ElementRef>,
        virtual_properties: Option<&RowVirtualProperties>,
        property: &'r ir::NonEmptyString,
    ) -> Self {
        let name = property.as_ref();
        if let Some(ElementRef::Edge(edge_id)) = element {
            let endpoint = match name {
                "$from" => Some((EdgeEndpoint::From, None)),
                "$to" => Some((EdgeEndpoint::To, None)),
                _ => edge_endpoint_property(name)
                    .map(|(endpoint, path)| (endpoint, (path != "$id").then_some(path))),
            };
            if let Some((endpoint, path)) = endpoint {
                return Self::EdgeEndpoint {
                    edge_id: *edge_id,
                    endpoint,
                    path,
                };
            }
        }
        if name == "$id" {
            return Self::Known(
                element.map(|element| {
                    DbPropertyValue::I64(element.id().try_into().unwrap_or(i64::MAX))
                }),
            );
        }
        if let Some(value) = virtual_properties.and_then(|properties| properties.get(property)) {
            return Self::Known(Some(value));
        }
        element.map_or(Self::Known(None), Self::Record)
    }

    /// The stored record this lookup always reads.
    fn record(self) -> Option<&'r ElementRef> {
        match self {
            Self::Record(element) => Some(element),
            Self::EdgeEndpoint { .. } | Self::Known(_) => None,
        }
    }
}

/// The stored record that reading `property` of `element` always loads.
pub(in crate::execution::interpreter::stream) fn record_read<'r>(
    element: Option<&'r ElementRef>,
    virtual_properties: Option<&RowVirtualProperties>,
    property: &'r ir::NonEmptyString,
) -> Option<&'r ElementRef> {
    PropertySource::of(element, virtual_properties, property).record()
}

/// When [`RowValueResolver::prefetch`] validates the records it loads.
#[derive(Clone, Copy, Debug)]
pub(in crate::execution::interpreter::stream) enum Validation {
    /// While loading: a corrupt record fails the prefetch, before any row
    /// is evaluated.
    OnLoad,
    /// At each record's first lookup: a corrupt record fails the first row
    /// that reads it, after the rows evaluated before it, as a lazy read
    /// would.
    AtFirstLookup,
}

enum CachedPropertyBlob {
    Missing,
    /// A record the caller already read, accounted for and validated when
    /// first read.
    Scanned(storage::ScannedRecord),
    /// A record fetched in a batch, validated at its first lookup: an
    /// endpoint node, or a record prefetched with
    /// [`Validation::AtFirstLookup`].
    Prefetched(bytes::Bytes),
    Row(view::Row),
}

impl CachedPropertyBlob {
    /// The validated record. Callers validate scanned or prefetched records,
    /// replacing them, before reading them.
    fn row(&self) -> Option<&view::Row> {
        match self {
            Self::Missing => None,
            Self::Row(row) => Some(row),
            Self::Scanned(_) | Self::Prefetched(_) => {
                unreachable!("a cached record is validated before it is read")
            }
        }
    }
}

/// Validates a stored record, borrowing aligned copies from `buffers`.
///
/// Under a metered row-memory budget the record is copied, so its charged read is
/// released right after validation, where the full decoder released it, and
/// cached rows never hold budget the decoded rows did not. Otherwise an
/// aligned record is read in place.
fn decode_blob(
    context: &ExecutionContext<'_>,
    buffers: &mut view::Buffers,
    value: Option<bytes::Bytes>,
) -> Result<CachedPropertyBlob> {
    let Some(value) = value else {
        return Ok(CachedPropertyBlob::Missing);
    };
    #[cfg(test)]
    context.record_property_decode();
    let row = match context
        .row_memory
        .as_ref()
        .filter(|budget| budget.is_metered())
    {
        Some(_) => view::Row::copy(&value, buffers)?,
        None => view::Row::new(value, buffers)?,
    };
    Ok(CachedPropertyBlob::Row(row))
}

/// Validates a scanned record where the storage read it replaces happened,
/// accounted for as that read.
///
/// The charged value of that read is held only while the record is
/// validated, as the full decoder held it while decoding. The row keeps the
/// scanned bytes, which the read view returned and which carry no charge, so
/// an aligned record is still read in place under a row-memory budget. A
/// cached read holds the same stored value as the scan.
fn decode_scanned(
    context: &ExecutionContext<'_>,
    buffers: &mut view::Buffers,
    record: &storage::ScannedRecord,
) -> Result<CachedPropertyBlob> {
    let Some(_charged) = context.read_scanned(record)? else {
        return Ok(CachedPropertyBlob::Missing);
    };
    #[cfg(test)]
    context.record_property_decode();
    Ok(CachedPropertyBlob::Row(view::Row::new(
        record.value.clone(),
        buffers,
    )?))
}

#[derive(Clone, Copy)]
enum EdgeEndpoint {
    From,
    To,
}

impl EdgeEndpoint {
    fn node_id(self, from: u64, to: u64) -> u64 {
        match self {
            Self::From => from,
            Self::To => to,
        }
    }
}

fn edge_endpoint_property(path: &str) -> Option<(EdgeEndpoint, &str)> {
    path.strip_prefix("$from.")
        .map(|path| (EdgeEndpoint::From, path))
        .or_else(|| {
            path.strip_prefix("$to.")
                .map(|path| (EdgeEndpoint::To, path))
        })
}
