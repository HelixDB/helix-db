//! An independent model of the live elements, so a mode the baseline also
//! gets wrong cannot pass: audits compare both databases with the model.

use std::collections::BTreeMap;

use helix_ast::value::PropertyValue;

use super::query::{Atom, Pattern, TextProp};

#[derive(Debug, Clone)]
pub struct Entity {
    pub label: &'static str,
    pub properties: BTreeMap<&'static str, PropertyValue>,
}

/// Live elements by ID.
#[derive(Debug, Clone, Default)]
pub struct Model {
    entities: BTreeMap<u64, Entity>,
    next_key: i64,
}

impl Model {
    /// Live IDs in ascending order; write and read targets index into it.
    pub fn live(&self) -> Vec<u64> {
        self.entities.keys().copied().collect()
    }

    pub fn next_key(&mut self) -> i64 {
        self.next_key += 1;
        self.next_key
    }

    pub fn insert(&mut self, id: u64, entity: Entity) {
        assert!(
            self.entities.insert(id, entity).is_none(),
            "ID {id} is fresh"
        );
    }

    pub fn get_mut(&mut self, id: u64) -> &mut Entity {
        self.entities
            .get_mut(&id)
            .unwrap_or_else(|| panic!("ID {id} is live"))
    }

    pub fn remove(&mut self, id: u64) {
        assert!(self.entities.remove(&id).is_some(), "ID {id} is live");
    }

    /// IDs of `label` elements the positive atom holds for, ascending.
    pub fn matching(&self, label: &str, atom: &Atom) -> Vec<u64> {
        self.entities
            .iter()
            .filter(|(_, entity)| entity.label == label && holds(entity, atom))
            .map(|(id, _)| *id)
            .collect()
    }
}

/// A text atom over the element's own String value; any other value,
/// or none, never holds.
fn holds(entity: &Entity, atom: &Atom) -> bool {
    let text = |property: &TextProp| match entity.properties.get(property.name()) {
        Some(PropertyValue::String(text)) => Some(text.as_str()),
        _ => None,
    };
    match atom {
        Atom::Contains(property, needle, _) => {
            text(property).is_some_and(|text| text.contains(needle.as_str()))
        }
        Atom::StartsWith(property, prefix) => {
            text(property).is_some_and(|text| text.starts_with(prefix.as_str()))
        }
        Atom::EndsWith(property, suffix) => {
            text(property).is_some_and(|text| text.ends_with(suffix.as_str()))
        }
        Atom::Matches(property, pattern) => text(property)
            .is_some_and(|text| Pattern::is_match(pattern, text).expect("audit patterns compile")),
        Atom::Tenant(..) | Atom::App(_) => panic!("audits check text atoms only: {atom:?}"),
    }
}
