use serde::{Deserialize, Serialize};

use super::{RuleApplicability, RuleId, RuleKind};

/// Optimizer rule metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleMetadata {
    /// Stable rule ID.
    pub id: RuleId,
    /// Rule phase.
    pub kind: RuleKind,
    /// Top-level logical expression families this rule can match.
    pub applicability: RuleApplicability,
}

impl RuleMetadata {
    /// Build rule metadata.
    pub fn new(id: RuleId, kind: RuleKind) -> Self {
        let applicability = id
            .known_inventory()
            .map(RuleApplicability::for_known_rule)
            .unwrap_or_default();
        Self {
            id,
            kind,
            applicability,
        }
    }
}
