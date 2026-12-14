//! One canonical index-catalog snapshot for a graph mutation transaction.
//!
//! Ordinary graph writes need hidden-build deltas, Active maintenance targets,
//! Active text handles, and generation capabilities for commit-error
//! classification. Loading those views independently would add redundant range
//! reads and could mix runtime state with transaction state. This module scans
//! canonical `IndexRecord` rows exactly once inside the caller's serializable
//! transaction and derives every family view from those same decoded records.

use std::collections::{BTreeMap, HashMap};

use slatedb::DbReadOps;

use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey;
use crate::encoding::v2::keys::{RecordKind, ScopedKey};
use crate::encoding::v2::values::decode_index_record;
use crate::error::{HelixDbError, Result};

#[cfg(test)]
mod routes_tests;

use super::{
    secondary, text, vector, ActiveIndexHandle, IndexRecordV2, IndexStateV2,
    ValidatedDynamicIndexDefinition,
};

/// One canonical record whose lifecycle state accepts ordinary mutation work.
///
/// Carrying the exact Active handle in the Active variant prevents family
/// classifiers from accepting a record and an unrelated generation capability.
#[derive(Clone, Copy)]
pub(super) enum MutationCatalogEntry<'a> {
    /// A hidden generation that receives a coalesced build delta.
    Building(&'a IndexRecordV2),
    /// A published generation that receives direct physical maintenance.
    Active {
        /// Canonical record read by this transaction.
        record: &'a IndexRecordV2,
        /// Capability projected from that exact record.
        handle: &'a ActiveIndexHandle,
    },
}

/// An index family whose source projection accepts no datetime value (see
/// [`MutationIndexCatalog::datetime_refusal`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DatetimeRefusingIndex {
    /// A text index: strings and string lists only.
    Text,
    /// A vector index: numeric arrays only.
    Vector,
}

/// Closed family projections derived from one serializable catalog range read.
pub(crate) struct MutationIndexCatalog {
    active: ActiveMutationCatalog,
    secondary: secondary::SecondaryMutationSet,
    vector: vector::VectorMutationSet,
    text: text::mutation::TextMutationSet,
    routes: MutationRouteCatalog,
}

/// Exact Active capabilities from one transaction snapshot.
///
/// The private fields keep identity lookup and commit classification backed by
/// the same handles, so callers cannot pair an ordinal map with another scan.
#[derive(Debug, Default)]
pub(crate) struct ActiveMutationCatalog {
    generations: Vec<ActiveIndexHandle>,
    ordinals: HashMap<super::IndexIdentity, usize>,
}

impl ActiveMutationCatalog {
    fn insert(&mut self, handle: ActiveIndexHandle) -> Result<()> {
        let ordinal = self.generations.len();
        if self
            .ordinals
            .insert(handle.identity().clone(), ordinal)
            .is_some()
        {
            return Err(corruption(
                "mutation catalog contained a duplicate active identity",
            ));
        }
        self.generations.push(handle);
        Ok(())
    }

    /// Resolves a capability read from this exact transaction snapshot.
    pub(crate) fn handle(&self, identity: &super::IndexIdentity) -> Option<&ActiveIndexHandle> {
        self.ordinals
            .get(identity)
            .and_then(|ordinal| self.generations.get(*ordinal))
    }

    #[cfg(test)]
    pub(crate) fn generations(&self) -> &[ActiveIndexHandle] {
        &self.generations
    }

    #[cfg(test)]
    pub(crate) fn insert_for_test(&mut self, handle: ActiveIndexHandle) {
        self.insert(handle)
            .expect("focused test active handles have unique identities");
    }

    pub(crate) fn into_generations(self) -> Vec<ActiveIndexHandle> {
        self.generations
    }
}

/// One family-owned target selected without rescanning unrelated definitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum MutationRouteTarget {
    /// Index into the transaction-local secondary target set.
    Secondary(usize),
    /// Index into the transaction-local vector target set.
    Vector(usize),
    /// Index into the transaction-local hidden text-build target set.
    TextBuilding(usize),
    /// Index into the transaction-local Active text handle set.
    TextActive(usize),
    /// Index into the transaction-local hidden substring-build target set.
    SubstringBuilding(usize),
    /// Index into the transaction-local Active substring target set.
    SubstringActive(usize),
}

/// Runtime-only target router derived from the same serializable catalog scan.
///
/// Whole-row changes use `by_label`; replacements use `by_property`, plus
/// the label's `any_property` lane, unless `$label` changed, in which case
/// both old and new label routes are selected.
/// Target ordinals point into the family sets returned with this catalog, so a
/// route cannot name a generation from another transaction snapshot.
#[derive(Debug, Default)]
pub(crate) struct MutationRouteCatalog {
    by_element_kind: BTreeMap<super::IndexElementKind, BTreeMap<Box<str>, MutationLabelRoutes>>,
}

#[derive(Debug, Default)]
struct MutationLabelRoutes {
    all: Vec<MutationRouteTarget>,
    by_property: BTreeMap<Box<str>, Vec<MutationRouteTarget>>,
    /// Targets whose source reads every property of the label (an
    /// all-strings substring index): any replacement may change them.
    any_property: Vec<MutationRouteTarget>,
}

/// Borrowed target selection for one authoritative graph transition.
///
/// The common create/delete/single-property cases borrow one catalog slice and
/// allocate nothing. Multi-property unions retain their construction admission.
pub(crate) enum RoutedMutationTargets<'a> {
    /// No configured target can observe this transition.
    None,
    /// One label/property route.
    One(&'a [MutationRouteTarget]),
    /// A label move spanning two disjoint label routes.
    Two(&'a [MutationRouteTarget], &'a [MutationRouteTarget]),
    /// A deduplicated union for a multi-property replacement.
    Owned(Vec<MutationRouteTarget>),
    /// A union whose reservation follows the retained vector capacity.
    Admitted {
        targets: Vec<MutationRouteTarget>,
        _memory: crate::query_resources::Reservation,
    },
}

impl RoutedMutationTargets<'_> {
    /// Iterates selected targets in canonical catalog order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = MutationRouteTarget> + '_ {
        let (first, second) = match self {
            Self::None => (&[][..], &[][..]),
            Self::One(targets) => (*targets, &[][..]),
            Self::Two(first, second) => (*first, *second),
            Self::Owned(targets) | Self::Admitted { targets, .. } => (targets.as_slice(), &[][..]),
        };
        first.iter().chain(second).copied()
    }
}

impl MutationRouteCatalog {
    fn register<'a>(
        &mut self,
        element_kind: super::IndexElementKind,
        label: &str,
        properties: impl IntoIterator<Item = &'a str>,
        target: MutationRouteTarget,
    ) {
        let label_routes = self.label_routes(element_kind, label);
        label_routes.all.push(target);
        for property in properties {
            let targets = label_routes.by_property.entry(property.into()).or_default();
            if targets.last() != Some(&target) {
                targets.push(target);
            }
        }
    }

    /// Registers a target every replacement of `label` reaches, whichever
    /// property it changes.
    fn register_any_property(
        &mut self,
        element_kind: super::IndexElementKind,
        label: &str,
        target: MutationRouteTarget,
    ) {
        let label_routes = self.label_routes(element_kind, label);
        label_routes.all.push(target);
        label_routes.any_property.push(target);
    }

    fn label_routes(
        &mut self,
        element_kind: super::IndexElementKind,
        label: &str,
    ) -> &mut MutationLabelRoutes {
        self.by_element_kind
            .entry(element_kind)
            .or_default()
            .entry(label.into())
            .or_default()
    }

    #[cfg(test)]
    pub(crate) fn targets_for(
        &self,
        transition: &super::graph_mutation::GraphMutationTransition,
    ) -> RoutedMutationTargets<'_> {
        self.targets_for_with_budget(transition, None)
            .expect("native routes have no admission limit")
    }

    /// Selects exact targets, admitting a union before allocating. Changes to
    /// unindexed fields do not force a copy of the one remaining borrowed route.
    pub(crate) fn targets_for_with_budget(
        &self,
        transition: &super::graph_mutation::GraphMutationTransition,
        budget: Option<&crate::query_resources::Budget>,
    ) -> Result<RoutedMutationTargets<'_>> {
        use super::graph_mutation::GraphMutationTransition;
        let element_kind = transition.entity().index_entity().kind;
        Ok(match transition {
            GraphMutationTransition::Create { after, .. } => {
                self.targets_for_label(element_kind, graph_label(after.properties()))
            }
            GraphMutationTransition::Delete { before, .. } => {
                self.targets_for_label(element_kind, graph_label(before.properties()))
            }
            GraphMutationTransition::Replace {
                before,
                after,
                changed,
                ..
            } if changed.contains("$label") => {
                let before = self.label_targets(element_kind, graph_label(before.properties()));
                let after = self.label_targets(element_kind, graph_label(after.properties()));
                match (before, after) {
                    (None, None) => RoutedMutationTargets::None,
                    (Some(targets), None) | (None, Some(targets)) => {
                        RoutedMutationTargets::One(targets)
                    }
                    (Some(first), Some(second)) => RoutedMutationTargets::Two(first, second),
                }
            }
            GraphMutationTransition::Replace { after, changed, .. } => {
                let Some(label) = graph_label(after.properties()) else {
                    return Ok(RoutedMutationTargets::None);
                };
                let mut routes = changed
                    .iter()
                    .filter_map(|property| self.property_targets(element_kind, label, property))
                    .chain(self.any_property_targets(element_kind, label));
                let Some(first) = routes.next() else {
                    return Ok(RoutedMutationTargets::None);
                };
                let Some(second) = routes.next() else {
                    return Ok(RoutedMutationTargets::One(first));
                };
                let capacity = routes
                    .clone()
                    .fold(first.len().saturating_add(second.len()), |count, route| {
                        count.saturating_add(route.len())
                    });
                let memory = budget
                    .map(|budget| {
                        budget.reserve(capacity.saturating_mul(size_of::<MutationRouteTarget>()))
                    })
                    .transpose()?;
                let mut targets = Vec::with_capacity(capacity);
                targets.extend(
                    std::iter::once(first)
                        .chain(std::iter::once(second))
                        .chain(routes)
                        .flatten()
                        .copied(),
                );
                targets.sort_unstable();
                targets.dedup();
                match memory {
                    Some(memory) => RoutedMutationTargets::Admitted {
                        targets,
                        _memory: memory,
                    },
                    None => RoutedMutationTargets::Owned(targets),
                }
            }
        })
    }

    fn targets_for_label(
        &self,
        element_kind: super::IndexElementKind,
        label: Option<&str>,
    ) -> RoutedMutationTargets<'_> {
        self.label_targets(element_kind, label)
            .map_or(RoutedMutationTargets::None, RoutedMutationTargets::One)
    }

    fn label_targets(
        &self,
        element_kind: super::IndexElementKind,
        label: Option<&str>,
    ) -> Option<&[MutationRouteTarget]> {
        self.by_element_kind
            .get(&element_kind)?
            .get(label?)
            .map(|routes| routes.all.as_slice())
    }

    fn any_property_targets(
        &self,
        element_kind: super::IndexElementKind,
        label: &str,
    ) -> Option<&[MutationRouteTarget]> {
        self.by_element_kind
            .get(&element_kind)?
            .get(label)
            .map(|routes| routes.any_property.as_slice())
            .filter(|targets| !targets.is_empty())
    }

    fn property_targets(
        &self,
        element_kind: super::IndexElementKind,
        label: &str,
        property: &str,
    ) -> Option<&[MutationRouteTarget]> {
        self.by_element_kind
            .get(&element_kind)?
            .get(label)?
            .by_property
            .get(property)
            .map(Vec::as_slice)
    }
}

fn graph_label(properties: &[crate::encoding::v2::values::property::Property]) -> Option<&str> {
    properties
        .iter()
        .find(|property| property.name == "$label")
        .and_then(|property| property.value.as_str())
}

impl MutationIndexCatalog {
    /// Loads and classifies every canonical record in one transaction-owned scan.
    ///
    /// Retaining this range read in the graph transaction preserves the SSI
    /// conflict with concurrent DDL. Runtime-catalog refresh remains separate
    /// publication work and is never treated as mutation authority here.
    pub(crate) async fn load(
        transaction: &(impl DbReadOps + Sync),
        scope: DataScope,
    ) -> Result<Self> {
        let prefix =
            ManagedIndexKey::data_prefix(scope, ScopedKey::logical_prefix(RecordKind::IndexRecord));
        let mut rows = transaction.scan_prefix(prefix, ..).await?;
        let mut active = ActiveMutationCatalog::default();
        let mut secondary = secondary::SecondaryMutationSet::default();
        let mut vector = vector::VectorMutationSet::default();
        let mut text = text::mutation::TextMutationSet::default();
        let mut routes = MutationRouteCatalog::default();

        while let Some(row) = rows.next().await? {
            let ManagedIndexKey::Data {
                kind: ScopedKey::IndexRecord(key),
                ..
            } = ManagedIndexKey::parse_from_slice(scope, &row.key)?
            else {
                return Err(corruption(
                    "mutation catalog prefix yielded another key kind",
                ));
            };
            let record = decode_index_record(&row.value)?;
            if key.identity != *record.identity() {
                return Err(corruption("mutation catalog key/value identity mismatch"));
            }

            let active_handle = match record.state() {
                IndexStateV2::Building { .. } => None,
                IndexStateV2::Active { .. } => Some(
                    ActiveIndexHandle::try_from_record(scope, &record).ok_or_else(|| {
                        corruption("active mutation record did not project an exact handle")
                    })?,
                ),
                IndexStateV2::Aborting { .. }
                | IndexStateV2::Dropping { .. }
                | IndexStateV2::Dropped { .. } => continue,
            };
            let entry = match active_handle.as_ref() {
                Some(handle) => MutationCatalogEntry::Active {
                    record: &record,
                    handle,
                },
                None => MutationCatalogEntry::Building(&record),
            };
            match record.definition() {
                ValidatedDynamicIndexDefinition::Secondary(definition) => {
                    let ordinal = secondary.include_catalog_entry(entry)?;
                    routes.register(
                        definition.element_kind(),
                        definition.label().as_str(),
                        std::iter::once(definition.property().as_str()),
                        MutationRouteTarget::Secondary(ordinal),
                    );
                }
                ValidatedDynamicIndexDefinition::Vector(definition) => {
                    let ordinal = vector.include_catalog_entry(entry)?;
                    routes.register(
                        definition.element_kind(),
                        definition.label().as_str(),
                        std::iter::once(definition.property().as_str()).chain(
                            definition
                                .tenant_property()
                                .map(super::IndexComponent::as_str),
                        ),
                        MutationRouteTarget::Vector(ordinal),
                    );
                }
                ValidatedDynamicIndexDefinition::Text(definition) => {
                    let ordinal = text.include_catalog_entry(entry)?;
                    let target = match ordinal {
                        text::mutation::TextMutationTargetOrdinal::Building(ordinal) => {
                            MutationRouteTarget::TextBuilding(ordinal)
                        }
                        text::mutation::TextMutationTargetOrdinal::Active(ordinal) => {
                            MutationRouteTarget::TextActive(ordinal)
                        }
                        text::mutation::TextMutationTargetOrdinal::SubstringBuilding(_)
                        | text::mutation::TextMutationTargetOrdinal::SubstringActive(_) => {
                            return Err(corruption(
                                "a text record was classified as a substring target",
                            ));
                        }
                    };
                    routes.register(
                        definition.element_kind(),
                        definition.label().as_str(),
                        std::iter::once(definition.property().as_str()).chain(
                            definition
                                .tenant_property()
                                .map(super::IndexComponent::as_str),
                        ),
                        target,
                    );
                }
                ValidatedDynamicIndexDefinition::Substring(definition) => {
                    let target = match text.include_catalog_entry(entry)? {
                        text::mutation::TextMutationTargetOrdinal::SubstringBuilding(ordinal) => {
                            MutationRouteTarget::SubstringBuilding(ordinal)
                        }
                        text::mutation::TextMutationTargetOrdinal::SubstringActive(ordinal) => {
                            MutationRouteTarget::SubstringActive(ordinal)
                        }
                        text::mutation::TextMutationTargetOrdinal::Building(_)
                        | text::mutation::TextMutationTargetOrdinal::Active(_) => {
                            return Err(corruption(
                                "a substring record was classified as a text target",
                            ));
                        }
                    };
                    match definition.source() {
                        super::SubstringSource::Property(property) => routes.register(
                            definition.element_kind(),
                            definition.label().as_str(),
                            std::iter::once(property.as_str()),
                            target,
                        ),
                        super::SubstringSource::AllStrings => routes.register_any_property(
                            definition.element_kind(),
                            definition.label().as_str(),
                            target,
                        ),
                    }
                }
            }
            if let Some(active_handle) = active_handle {
                active.insert(active_handle)?;
            }
        }

        Ok(Self {
            active,
            secondary,
            vector,
            text,
            routes,
        })
    }

    /// The index that fails a write storing a datetime in `property` of
    /// `label`, if one does.
    ///
    /// Answers from the routes ordinary writes take, so it names exactly the
    /// Building and Active text and vector generations whose indexed property
    /// this is: their source projections accept no datetime (text takes
    /// strings and string lists, a vector numeric arrays), so the write fails
    /// with `invalid_index_source_data` or a query error. Aborting, Dropping
    /// and Dropped generations receive no mutation work. A text or vector
    /// tenant property partitions by any non-null value, secondary indexes
    /// order and compare datetimes, and a substring index indexes only
    /// strings and leaves every other value unindexed, so none refuses one.
    pub(crate) fn datetime_refusal(
        &self,
        element_kind: super::IndexElementKind,
        label: &str,
        property: &str,
    ) -> Result<Option<DatetimeRefusingIndex>> {
        let Some(targets) = self.routes.property_targets(element_kind, label, property) else {
            return Ok(None);
        };
        targets
            .iter()
            .map(|&target| {
                let (indexed, index) = match target {
                    MutationRouteTarget::Secondary(_)
                    | MutationRouteTarget::SubstringBuilding(_)
                    | MutationRouteTarget::SubstringActive(_) => return Ok(None),
                    MutationRouteTarget::Vector(ordinal) => (
                        self.vector.queued_target(ordinal)?.definition.property(),
                        DatetimeRefusingIndex::Vector,
                    ),
                    MutationRouteTarget::TextBuilding(_) | MutationRouteTarget::TextActive(_) => (
                        self.text.queued_target(target)?.definition.property(),
                        DatetimeRefusingIndex::Text,
                    ),
                };
                Ok((indexed.as_str() == property).then_some(index))
            })
            .find_map(Result::transpose)
            .transpose()
    }

    /// Transfers every family view into the request-owned mutation context.
    pub(crate) fn into_components(
        self,
    ) -> (
        ActiveMutationCatalog,
        secondary::SecondaryMutationSet,
        vector::VectorMutationSet,
        text::mutation::TextMutationSet,
        MutationRouteCatalog,
    ) {
        (
            self.active,
            self.secondary,
            self.vector,
            self.text,
            self.routes,
        )
    }
}

fn corruption(message: &str) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(message.to_string())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/index_lifecycle_mutation_catalog_contracts.rs"]
mod external_contracts;
