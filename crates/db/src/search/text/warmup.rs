//! Query-derived text split warmup requirements.
//!
//! Search derives this compact description from the exact Tantivy query and
//! collector it is about to execute; execution remains owned by the parent
//! text-search module.

use std::collections::{HashMap, HashSet};

use tantivy::schema::Field;
use tantivy::Term;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FastFieldWarmupInfo {
    pub(crate) name: String,
}

impl FastFieldWarmupInfo {
    pub(crate) fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct WarmupInfo {
    pub(crate) fast_fields: HashSet<FastFieldWarmupInfo>,
    pub(crate) field_norms: bool,
    pub(crate) terms_grouped_by_field: HashMap<Field, HashMap<Term, bool>>,
}
