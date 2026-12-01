# Gram plan fuzz target

`gram_plan` checks the substring index's no-false-negative contract: whenever
the grep matcher matches a text, the gram plan of the same pattern holds on the
text's grams. It covers regex plans (`gram::plan`, unanchored and full match,
every match span, and any subset of the plan's top-level operands, as the
executor's rarest-gram selection takes) and literal plans
(`GramQuery::literal`, with and without `(?i)`).

Most inputs drive a small regex grammar (case orbits, multi-script digits,
`White_Space`, classes, repetition, alternation, anchors, `(?i)` groups) that
also writes a string the pattern is meant to match; the rest are raw pattern
and haystack text.

Run it from the repository root with nightly Rust:

```text
cargo +nightly fuzz run --fuzz-dir crates/grep/fuzz -O -a -s none gram_plan -- \
  -max_len=512 -timeout=10 -fork=32 -max_total_time=3600
```
