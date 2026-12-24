use super::*;

/// A write pass gives its attempt up once it has made enough unlinks to
/// judge and the nodes it has not passed would hold, at the share it
/// unlinked so far, more unlinks than an eighth of the graph: not at an
/// eighth exactly, not before it has made that many unlinks, and never with
/// less than an eighth of its nodes left, however many it unlinked.
#[test]
fn a_write_pass_gives_up_for_the_unlinks_still_to_come() {
    // 143 of the first 1,000 of 8,000 nodes project 1,001 unlinks in the
    // 7,000 left, one more than an eighth of the graph; 142 project 994.
    assert!(gives_up(8_000, 1_000, 143, 1));
    assert!(!gives_up(8_000, 1_000, 142, 1));
    // An eighth exactly is not more than an eighth.
    assert!(!gives_up(8, 4, 1, 1));
    assert!(gives_up(8, 4, 2, 1));
    // Not before the pass has made the unlinks it judges by.
    assert!(!gives_up(8_000, 1_000, 1_000, 1_024));
    assert!(gives_up(8_000, 1_024, 1_024, 1_024));
    // A pass that unlinked every node it passed finishes once fewer than an
    // eighth are left.
    assert!(gives_up(8_000, 6_999, 6_999, 1));
    assert!(!gives_up(8_000, 7_001, 7_001, 1));
    assert!(!gives_up(8_000, 8_000, 8_000, 1));
    // The largest graph does not overflow the judgement.
    assert!(gives_up(u32::MAX, u32::MAX / 2, u32::MAX / 2, 1));
}
