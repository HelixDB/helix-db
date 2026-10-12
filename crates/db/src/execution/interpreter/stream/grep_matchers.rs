//! Grep matchers compiled once per request.
//!
//! A `matches` filter evaluates its pattern for every row, and a predicate or
//! grep step in a branch or `ForEach` body runs once per parent row, so the
//! compiled matcher is kept by pattern for the rest of the request. Sharing
//! one matcher also keeps its lazy-DFA caches warm across rows and batches.
//! Parallel step contexts share the parent's cache.

use std::sync::Arc;

use crate::error::HelixDbError;

/// Compiled search matchers of one request, by pattern text, kind and case
/// flag. Invalid patterns are not kept: they fail the request.
#[derive(Debug, Default)]
pub(in crate::execution::interpreter) struct GrepMatchers(
    parking_lot::Mutex<Vec<(GrepMatcherKey, Arc<helix_grep::Matcher>)>>,
);

#[derive(Debug, PartialEq, Eq)]
struct GrepMatcherKey {
    text: String,
    kind: helix_grep::PatternKind,
    case_insensitive: bool,
}

impl GrepMatchers {
    /// Patterns one request keeps at once. Requests rarely use more distinct
    /// patterns; a pattern computed per row (from a property, say) beyond this
    /// evicts the oldest and is compiled again when it recurs.
    pub(in crate::execution::interpreter) const MAX_ENTRIES: usize = 64;

    /// The search matcher for `pattern`, compiled on first use. Rejections
    /// are `invalid_grep_pattern` errors.
    pub(in crate::execution::interpreter) fn search(
        &self,
        pattern: helix_grep::Pattern<'_>,
    ) -> Result<Arc<helix_grep::Matcher>, HelixDbError> {
        let found = self
            .0
            .lock()
            .iter()
            .find(|(key, _)| {
                key.kind == pattern.kind
                    && key.case_insensitive == pattern.case_insensitive
                    && key.text == pattern.text
            })
            .map(|(_, matcher)| Arc::clone(matcher));
        match found {
            Some(matcher) => Ok(matcher),
            None => {
                // Compile outside the lock: a large pattern can take
                // milliseconds.
                let matcher = Arc::new(helix_grep::Matcher::compile(pattern).map_err(
                    |helix_grep::GrepError::InvalidPattern(message)| {
                        HelixDbError::InvalidGrepPattern(message)
                    },
                )?);
                let mut entries = self.0.lock();
                if entries.len() >= Self::MAX_ENTRIES {
                    entries.remove(0);
                }
                entries.push((
                    GrepMatcherKey {
                        text: pattern.text.to_owned(),
                        kind: pattern.kind,
                        case_insensitive: pattern.case_insensitive,
                    },
                    Arc::clone(&matcher),
                ));
                Ok(matcher)
            }
        }
    }

    #[cfg(test)]
    pub(in crate::execution::interpreter) fn len(&self) -> usize {
        self.0.lock().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pattern(text: &str) -> helix_grep::Pattern<'_> {
        helix_grep::Pattern {
            kind: helix_grep::PatternKind::Regex,
            text,
            case_insensitive: false,
        }
    }

    #[test]
    fn a_pattern_compiles_once_and_keys_include_kind_and_case() {
        let matchers = GrepMatchers::default();
        let first = matchers.search(pattern(r"a.b")).unwrap();
        let again = matchers.search(pattern(r"a.b")).unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(matchers.len(), 1);

        let literal = matchers
            .search(helix_grep::Pattern {
                kind: helix_grep::PatternKind::Literal,
                ..pattern(r"a.b")
            })
            .unwrap();
        let folded = matchers
            .search(helix_grep::Pattern {
                case_insensitive: true,
                ..pattern(r"a.b")
            })
            .unwrap();
        assert_eq!(matchers.len(), 3);
        assert!(first.is_match("axb") && !literal.is_match("axb") && literal.is_match("a.b"));
        assert!(folded.is_match("AXB") && !first.is_match("AXB"));
    }

    #[test]
    fn invalid_patterns_are_errors_and_not_kept() {
        let matchers = GrepMatchers::default();
        for text in ["(", "x*"] {
            assert!(matches!(
                matchers.search(pattern(text)),
                Err(HelixDbError::InvalidGrepPattern(_))
            ));
        }
        assert_eq!(matchers.len(), 0);
    }

    #[test]
    fn the_cache_is_bounded_and_evicts_the_oldest() {
        let matchers = GrepMatchers::default();
        let texts = (0..=GrepMatchers::MAX_ENTRIES)
            .map(|index| format!("p{index}"))
            .collect::<Vec<_>>();
        let first = matchers.search(pattern(&texts[0])).unwrap();
        texts[1..]
            .iter()
            .for_each(|text| drop(matchers.search(pattern(text)).unwrap()));
        assert_eq!(matchers.len(), GrepMatchers::MAX_ENTRIES);
        let recompiled = matchers.search(pattern(&texts[0])).unwrap();
        assert!(!Arc::ptr_eq(&first, &recompiled));
    }
}
