//! Compiled `=~` patterns, kept for the rest of one query execution.
use super::{QueryError, Result, Value};
use crate::relational::{category, detail};
use std::sync::{Arc, Mutex, PoisonError};

/// The `=~` patterns one query execution compiled, by pattern text.
///
/// `=~` is evaluated once per row, so each distinct pattern compiles once per
/// execution. A pattern computed per row (from a property, say) beyond
/// [`Self::MAX_ENTRIES`] distinct patterns evicts the oldest, which compiles
/// again if it recurs. Invalid patterns are never kept: they fail the query.
/// Compiled patterns are not charged to the query's memory budget; the entry
/// count and `helix_grep`'s per-pattern size limit bound them instead.
///
/// ```
/// use helix_planner::relational::{RegexCache, Value};
/// let regexes = RegexCache::default();
/// let text = |text: &str| Value::String(text.into());
/// assert_eq!(regexes.full_match(&text("abc"), &text("a.c"))?, Value::Boolean(true));
/// // The pattern must match the whole value.
/// assert_eq!(regexes.full_match(&text("abcd"), &text("a.c"))?, Value::Boolean(false));
/// assert_eq!(regexes.full_match(&Value::Integer(1), &text("1"))?, Value::Null);
/// assert_eq!(regexes.full_match(&text("("), &text("("))
///     .unwrap_err()
///     .code(), "argument_error:runtime:invalid_regex");
/// # Ok::<(), helix_planner::relational::QueryError>(())
/// ```
#[derive(Debug, Default)]
pub struct RegexCache(Mutex<Vec<(String, Arc<helix_grep::Matcher>)>>);

impl RegexCache {
    /// Distinct patterns one execution keeps at once.
    pub const MAX_ENTRIES: usize = 64;

    /// `value =~ pattern` with openCypher semantics: whether `pattern`
    /// matches all of `value`. Null when either operand is null or not a
    /// string. A string pattern is compiled, and so checked, even when the
    /// value is not a string, so an invalid pattern fails on every row rather
    /// than only on rows that hold a string.
    pub fn full_match(&self, value: &Value, pattern: &Value) -> Result<Value> {
        let Value::String(pattern) = pattern else {
            return Ok(Value::Null);
        };
        let cached = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(text, _)| text == pattern)
            .map(|(_, matcher)| Arc::clone(matcher));
        let matcher = match cached {
            Some(matcher) => matcher,
            None => {
                // Compile outside the lock: a large pattern can take
                // milliseconds.
                let matcher = Arc::new(
                    helix_grep::Matcher::compile_full_match(helix_grep::Pattern {
                        kind: helix_grep::PatternKind::Regex,
                        text: pattern,
                        case_insensitive: false,
                    })
                    .map_err(
                        |helix_grep::GrepError::InvalidPattern(message)| {
                            QueryError::runtime(
                                category::ARGUMENT_ERROR,
                                detail::INVALID_REGEX,
                                format!("invalid regular expression: {message}"),
                            )
                        },
                    )?,
                );
                let mut entries = self.0.lock().unwrap_or_else(PoisonError::into_inner);
                if entries.len() >= Self::MAX_ENTRIES {
                    entries.remove(0);
                }
                entries.push((pattern.clone(), Arc::clone(&matcher)));
                matcher
            }
        };
        Ok(match value {
            Value::String(value) => Value::Boolean(matcher.is_match(value)),
            _ => Value::Null,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(text: &str) -> Value {
        Value::String(text.into())
    }

    fn kept(regexes: &RegexCache) -> Vec<String> {
        let entries = regexes.0.lock().unwrap();
        entries.iter().map(|(text, _)| text.clone()).collect()
    }

    #[test]
    fn each_pattern_compiles_once_and_the_cache_is_bounded() {
        let regexes = RegexCache::default();
        for value in ["a1", "b", "a22"] {
            regexes.full_match(&text(value), &text("a[0-9]+")).unwrap();
        }
        assert_eq!(kept(&regexes), ["a[0-9]+"]);
        for index in 0..RegexCache::MAX_ENTRIES + 3 {
            regexes
                .full_match(&text("p"), &text(&format!("p{index}")))
                .unwrap();
        }
        // The oldest entries were evicted, the newest kept.
        let kept = kept(&regexes);
        assert_eq!(kept.len(), RegexCache::MAX_ENTRIES);
        assert_eq!(kept[0], "p3");
        assert_eq!(
            kept.last().unwrap(),
            &format!("p{}", RegexCache::MAX_ENTRIES + 2)
        );
    }

    #[test]
    fn invalid_patterns_fail_on_every_value_and_are_not_kept() {
        let regexes = RegexCache::default();
        for value in [text("("), Value::Null, Value::Integer(1)] {
            let error = regexes.full_match(&value, &text("(")).unwrap_err();
            assert_eq!(error.code(), "argument_error:runtime:invalid_regex");
        }
        assert!(kept(&regexes).is_empty());
        // A pattern over the size limit is invalid too.
        let error = regexes
            .full_match(
                &text("a"),
                &text(&"a".repeat(helix_grep::MAX_PATTERN_BYTES + 1)),
            )
            .unwrap_err();
        assert_eq!(error.detail, "invalid_regex");
    }

    #[test]
    fn null_and_non_string_operands_are_null() {
        let regexes = RegexCache::default();
        for (value, pattern) in [
            (Value::Null, text("a")),
            (text("a"), Value::Null),
            (Value::Integer(1), text("1")),
            (text("1"), Value::Integer(1)),
            (Value::List(vec![text("a")]), text("a")),
            (Value::Boolean(true), text("true")),
        ] {
            assert_eq!(regexes.full_match(&value, &pattern).unwrap(), Value::Null);
        }
    }
}
