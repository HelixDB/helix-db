//! Differential exactness of substring indexes through public APIs.
//!
//! Each test pairs a baseline database with no substring index against a
//! subject whose index is in one mode (none, Building, Aborting, Active,
//! publisher paused, Dropping) and runs the same writes and reads on both:
//! native `contains` / `starts_with` / `ends_with` / `matches` (literal,
//! regex, `(?i)`, parameters), the grep step with its `$match_count` and
//! `$matches` annotations, Cypher `CONTAINS` / `STARTS WITH` / `ENDS WITH` /
//! `=~`, inside write transactions, whole (dispatch) and under windows,
//! counts and existence checks (pull), plans made before writes and an
//! index drop-and-rebuild, and a rebuild with a write after every lifecycle
//! step. Rows, order, annotations, counts and error codes must be
//! identical, and audits also check rows against an independent model, so
//! the scan path cannot agree with itself by accident.
//!
//! Prefilter values cover String, `1` vs `1.0`, null, absent, NaN, Object
//! and oversized; text values cover String, DateTime, Int, StringArray and
//! absent. Generated scenarios (`random_*`) shrink to a minimal failing
//! scenario; `SUBSTRING_DIFFERENTIAL_CASES` sets their case count.
//!
//! The subject reads its index whenever an Active generation can serve a
//! filter (the fixtures are far below the size where the cost rule would
//! pick it), and the fixed corpus asserts that it did. Run with:
//!
//! ```text
//! cargo nextest run --release -p db --features index-lifecycle-testing \
//!   --test production_substring_differential
//! ```

#[path = "substring_differential/fixed.rs"]
mod fixed;
#[path = "substring_differential/harness.rs"]
mod harness;
#[path = "substring_differential/model.rs"]
mod model;
#[path = "substring_differential/query.rs"]
mod query;
#[path = "substring_differential/scenario.rs"]
mod scenario;

use harness::Mode;
use query::Element;

/// The same contracts in every mode.
macro_rules! modes {
    ($($module:ident => $mode:expr;)*) => {$(
        mod $module {
            use super::*;

            #[test]
            fn fixed_node_corpus_matches_no_index() {
                harness::run(concat!(stringify!($module), "-node-corpus"), || {
                    fixed::run_corpus($mode, Element::Node)
                });
            }

            #[test]
            fn fixed_edge_corpus_matches_no_index() {
                harness::run(concat!(stringify!($module), "-edge-corpus"), || {
                    fixed::run_corpus($mode, Element::Edge)
                });
            }

            #[test]
            fn random_node_scenarios_match_no_index() {
                scenario::run_random(concat!(stringify!($module), "-node-random"), $mode, Element::Node);
            }

            #[test]
            fn random_edge_scenarios_match_no_index() {
                scenario::run_random(concat!(stringify!($module), "-edge-random"), $mode, Element::Edge);
            }

            #[test]
            fn large_text_batch_commits() {
                harness::run(concat!(stringify!($module), "-large-batch"), || {
                    fixed::large_text_batch($mode)
                });
            }
        }
    )*};
}

modes! {
    no_index => Mode::NoIndex;
    building => Mode::Building;
    aborting => Mode::Aborting;
    active => Mode::Active;
    publisher_paused => Mode::PublisherPaused;
    dropping => Mode::Dropping;
}

/// Indexed text over 4 MiB fails the write while the index exists.
mod oversized {
    use super::*;

    #[test]
    fn no_index_accepts_any_size() {
        for element in [Element::Node, Element::Edge] {
            harness::run("oversized-no-index", move || {
                fixed::oversized_text(Mode::NoIndex, element)
            });
        }
    }

    macro_rules! rejects {
        ($($name:ident => $mode:expr;)*) => {$(
            #[test]
            fn $name() {
                for element in [Element::Node, Element::Edge] {
                    harness::run(stringify!($name), move || fixed::oversized_text($mode, element));
                }
            }
        )*};
    }

    rejects! {
        building_rejects => Mode::Building;
        active_rejects => Mode::Active;
        publisher_paused_rejects => Mode::PublisherPaused;
    }
}
