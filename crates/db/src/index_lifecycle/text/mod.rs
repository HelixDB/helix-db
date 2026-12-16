//! Durable V2 text-index lifecycle boundaries.
//!
//! Text construction uploads immutable content-addressed blobs before staging
//! their references in SlateDB. Database transactions remain the sole
//! visibility authority for build, mutation, manifest, and cleanup state.

use std::num::NonZeroUsize;

use crate::index_lifecycle::{
    IndexComponent, ValidatedDynamicIndexDefinition, ValidatedSubstringIndexDefinition,
    ValidatedTextIndexDefinition,
};

const ACTIVE_TEXT_DESTINATION_CONCURRENCY: usize = 8;

/// The definition of a generation on the text physical lifecycle, borrowed
/// from its canonical record.
///
/// Both kinds share generations, build stages, manifests, artifacts, entity
/// state, compaction pointers and drop. BM25 analysis, statistics and
/// scoring are reachable only through [`Self::Ranked`]; a substring
/// generation is always unpartitioned and never writes statistics rows.
///
/// ```text
/// Text(def)      -> Ranked(&def)     partition_property = def.tenant_property()
/// Substring(def) -> Substring(&def)  partition_property = None
/// Secondary/Vector -> None (a text driver that loads one reports corruption)
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum TextLifecycleDefinition<'a> {
    /// A BM25 text index.
    Ranked(&'a ValidatedTextIndexDefinition),
    /// A substring (gram) index.
    Substring(&'a ValidatedSubstringIndexDefinition),
}

impl<'a> TextLifecycleDefinition<'a> {
    /// Borrows a text-lifecycle definition, or `None` for a secondary or
    /// vector definition.
    pub(crate) const fn of(definition: &'a ValidatedDynamicIndexDefinition) -> Option<Self> {
        match definition {
            ValidatedDynamicIndexDefinition::Text(definition) => Some(Self::Ranked(definition)),
            ValidatedDynamicIndexDefinition::Substring(definition) => {
                Some(Self::Substring(definition))
            }
            ValidatedDynamicIndexDefinition::Secondary(_)
            | ValidatedDynamicIndexDefinition::Vector(_) => None,
        }
    }

    /// Returns the property whose value partitions the generation's
    /// manifests: a ranked tenant property, never one for a substring index.
    pub(crate) fn partition_property(self) -> Option<&'a IndexComponent> {
        match self {
            Self::Ranked(definition) => definition.tenant_property(),
            Self::Substring(_) => None,
        }
    }
}

/// Returns a positive, request-size-independent destination work window.
fn active_text_destination_concurrency(work_items: usize) -> NonZeroUsize {
    NonZeroUsize::new(work_items.clamp(1, ACTIVE_TEXT_DESTINATION_CONCURRENCY))
        .expect("the Active text destination work window is always positive")
}

pub(crate) mod active_batch;
pub(crate) mod active_compaction;
mod active_preflight;
pub(crate) mod active_publication;
#[cfg(test)]
mod active_retirement;
pub(crate) mod attachment;
mod cleanup;
mod compaction;
pub(crate) mod driver;
#[cfg(test)]
#[path = "../../../tests/unit/text_lifecycle_rows.rs"]
mod lifecycle_rows;
#[cfg(test)]
#[path = "../../../tests/unit/text_lifecycle.rs"]
mod lifecycle_tests;
mod manifest;
pub(crate) mod mutation;
pub(crate) mod projection;
pub(crate) mod serving;
pub(crate) mod statistics;
pub(crate) mod substring;
#[cfg(test)]
mod test_support;
mod validation;
