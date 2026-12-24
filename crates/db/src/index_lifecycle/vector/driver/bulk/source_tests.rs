use super::*;

/// The fetches of a pass-1 scan hold at most [`READ_AHEAD_BYTES`] across the
/// SSTs it merges, however many those are, down to one least fetch for each.
#[test]
fn a_read_scan_holds_a_bounded_read_ahead_whatever_the_tree_holds() {
    let held = |ssts: usize| {
        let tuning = read_tuning(ssts);
        (
            tuning.read_ahead_bytes().get(),
            tuning.max_fetch_tasks().get(),
        )
    };
    // A tree of a few SSTs gets the most a scan reads ahead of each.
    for ssts in [0, 1, 4] {
        assert_eq!(
            held(ssts),
            (SOURCE_READ_AHEAD_BYTES, SOURCE_FETCH_TASKS),
            "{ssts}"
        );
    }
    assert_eq!(held(16), (1 << 20, SOURCE_FETCH_TASKS));
    assert_eq!(held(64), (SOURCE_MIN_READ_AHEAD_BYTES, SOURCE_FETCH_TASKS));
    assert_eq!(held(128), (SOURCE_MIN_READ_AHEAD_BYTES, 8));
    assert_eq!(held(1_024), (SOURCE_MIN_READ_AHEAD_BYTES, 1));
    assert_eq!(held(usize::MAX), (SOURCE_MIN_READ_AHEAD_BYTES, 1));
    for ssts in (1..=2_000).chain([1 << 20, usize::MAX]) {
        let (read_ahead, tasks) = held(ssts);
        assert!(
            (SOURCE_MIN_READ_AHEAD_BYTES..=SOURCE_READ_AHEAD_BYTES).contains(&read_ahead)
                && (1..=SOURCE_FETCH_TASKS).contains(&tasks),
            "{ssts}"
        );
        let per_sst = read_ahead * tasks;
        assert!(
            per_sst.saturating_mul(ssts) <= READ_AHEAD_BYTES
                || per_sst == SOURCE_MIN_READ_AHEAD_BYTES,
            "{ssts} SSTs hold {per_sst} each"
        );
    }
}
