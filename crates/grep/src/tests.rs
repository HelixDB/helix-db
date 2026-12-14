use super::*;

fn regex(text: &str) -> Matcher {
    Matcher::compile(Pattern {
        kind: PatternKind::Regex,
        text,
        case_insensitive: false,
    })
    .expect("valid pattern")
}

fn compile(kind: PatternKind, text: &str, case_insensitive: bool) -> Result<Matcher, GrepError> {
    Matcher::compile(Pattern {
        kind,
        text,
        case_insensitive,
    })
}

fn offsets(scan: &Scan) -> Vec<(u64, u64, &str)> {
    scan.spans
        .iter()
        .map(|span| (span.start, span.end, span.text.as_str()))
        .collect()
}

#[test]
fn ascii_offsets_and_count() {
    let scan = regex(r"\d+").scan("a1 bb22 ccc333", 16, 100);
    assert_eq!(scan.count, 3);
    assert_eq!(
        offsets(&scan),
        vec![(1, 2, "1"), (5, 7, "22"), (11, 14, "333")]
    );
}

#[test]
fn multi_byte_offsets_are_code_points() {
    // é is 2 bytes, 日本 are 3 bytes each, 😀 is 4 bytes.
    let haystack = "é日本x😀x";
    let scan = regex("x").scan(haystack, 16, 100);
    assert_eq!(offsets(&scan), vec![(3, 4, "x"), (5, 6, "x")]);

    let scan = regex("日本").scan(haystack, 16, 100);
    assert_eq!(offsets(&scan), vec![(1, 3, "日本")]);

    let scan = regex("😀").scan(haystack, 16, 100);
    assert_eq!(offsets(&scan), vec![(4, 5, "😀")]);
}

#[test]
fn combining_marks_count_as_separate_code_points() {
    // "e\u{301}" is one grapheme but two code points.
    let haystack = "cafe\u{301} cafe\u{301}";
    let scan = regex("e\u{301}").scan(haystack, 16, 100);
    assert_eq!(
        offsets(&scan),
        vec![(3, 5, "e\u{301}"), (9, 11, "e\u{301}")]
    );
    // `.` is one scalar value, so it does not swallow the combining mark.
    let scan = regex("caf.").scan(haystack, 16, 100);
    assert_eq!(offsets(&scan), vec![(0, 4, "cafe"), (6, 10, "cafe")]);
}

#[test]
fn offsets_after_the_span_cap_still_count() {
    let haystack = "😀a😀a😀a";
    let scan = regex("a").scan(haystack, 2, 100);
    assert_eq!(scan.count, 3);
    assert_eq!(offsets(&scan), vec![(1, 2, "a"), (3, 4, "a")]);
}

#[test]
fn offsets_match_char_indices_for_mixed_text() {
    let haystack = "Ünïcødé 𝔘𝔫𝔦 BRCA1 c.68_69delAG ﬁ BRCA2";
    let scan = regex(r"BRCA\d|c\.\d+_\d+del[ACGT]+").scan(haystack, 16, 100);
    let chars = haystack.chars().collect::<Vec<_>>();
    for span in &scan.spans {
        let text = chars[span.start as usize..span.end as usize]
            .iter()
            .collect::<String>();
        assert_eq!(text, span.text);
    }
    assert_eq!(scan.count, 3);
}

#[test]
fn case_insensitive_uses_unicode_simple_folding() {
    let kelvin = compile(PatternKind::Literal, "k", true).unwrap();
    assert!(kelvin.is_match("\u{212A}"));
    assert!(kelvin.is_match("K"));

    let sigma = compile(PatternKind::Literal, "σ", true).unwrap();
    assert!(sigma.is_match("Σ"));
    assert!(sigma.is_match("ς"));

    let long_s = compile(PatternKind::Regex, "s", true).unwrap();
    assert!(long_s.is_match("ſ"));

    let greek = compile(PatternKind::Regex, "ΑΒΓ", true).unwrap();
    let scan = greek.scan("xαβγ", 16, 100);
    assert_eq!(offsets(&scan), vec![(1, 4, "αβγ")]);

    let sensitive = compile(PatternKind::Literal, "brca1", false).unwrap();
    assert!(!sensitive.is_match("BRCA1"));
    let insensitive = compile(PatternKind::Literal, "brca1", true).unwrap();
    assert!(insensitive.is_match("BRCA1"));
}

#[test]
fn inline_flags_are_honoured() {
    let matcher = regex("(?i)brca");
    assert!(matcher.is_match("BRCA"));
    let matcher = regex("(?m)^b");
    assert_eq!(matcher.scan("a\nb\nb", 16, 100).count, 2);
}

#[test]
fn literal_escapes_metacharacters() {
    let matcher = compile(PatternKind::Literal, "c.68_69delAG (p.Glu23fs)", false).unwrap();
    assert!(matcher.is_match("variant c.68_69delAG (p.Glu23fs) found"));
    assert!(!matcher.is_match("variant cX68_69delAG (p.Glu23fs) found"));

    let matcher = compile(PatternKind::Literal, r"a+b*[c]\d$^|", false).unwrap();
    assert!(matcher.is_match(r"xa+b*[c]\d$^|y"));
    assert!(!matcher.is_match("aab"));

    let matcher = compile(PatternKind::Literal, "5 mg/kg", false).unwrap();
    assert!(matcher.is_match("dose 5 mg/kg daily"));
}

#[test]
fn empty_matching_patterns_are_rejected_for_search() {
    for (kind, text) in [
        (PatternKind::Regex, "a*"),
        (PatternKind::Regex, "^"),
        (PatternKind::Regex, "$"),
        (PatternKind::Regex, r"\b"),
        (PatternKind::Regex, "(?:)"),
        (PatternKind::Regex, ""),
        (PatternKind::Regex, "a?"),
        (PatternKind::Regex, "x|"),
        (PatternKind::Literal, ""),
    ] {
        let error = compile(kind, text, false).expect_err(text);
        let GrepError::InvalidPattern(message) = error;
        assert!(message.contains("empty string"), "{text}: {message}");
    }
}

#[test]
fn never_matching_patterns_compile_and_match_nothing() {
    let matcher = regex(r"[^\s\S]");
    assert!(!matcher.is_match("anything at all"));
    assert_eq!(matcher.scan("anything", 16, 100), Scan::default());
}

#[test]
fn syntax_errors_are_invalid_patterns() {
    for text in [
        "(",
        "a{2,1}",
        "[z-a]",
        r"\p{NotAClass}",
        "(?<n>a)\\k<n>",
        "a)|(b",
    ] {
        let error = compile(PatternKind::Regex, text, false).expect_err(text);
        assert!(matches!(error, GrepError::InvalidPattern(_)));
    }
    // Look-around is outside the dialect.
    assert!(compile(PatternKind::Regex, "a(?=b)", false).is_err());
}

#[test]
fn pattern_text_limit_is_on_raw_bytes() {
    let at_limit = "a".repeat(MAX_PATTERN_BYTES);
    assert!(compile(PatternKind::Literal, &at_limit, false).is_ok());
    let over = "a".repeat(MAX_PATTERN_BYTES + 1);
    let error = compile(PatternKind::Literal, &over, false).unwrap_err();
    assert!(error.to_string().contains("4096-byte limit"), "{error}");
    assert!(Matcher::compile_full_match(Pattern {
        kind: PatternKind::Regex,
        text: &over,
        case_insensitive: false,
    })
    .is_err());
}

#[test]
fn nesting_and_compiled_size_are_limited() {
    let deep = format!("{}a{}", "(".repeat(70), ")".repeat(70));
    assert!(compile(PatternKind::Regex, &deep, false).is_err());
    let shallow = format!("{}a{}", "(".repeat(10), ")".repeat(10));
    assert!(compile(PatternKind::Regex, &shallow, false).is_ok());

    let huge = r"\w{1000}\w{1000}\w{1000}";
    let error = compile(PatternKind::Regex, huge, false).unwrap_err();
    assert!(matches!(error, GrepError::InvalidPattern(_)));
    // Unicode `\w` is large: a short bounded repetition already exceeds
    // the limit, and the message says why. The ASCII class does not.
    let error = compile(PatternKind::Regex, r"\w{25}", false).unwrap_err();
    assert!(error.to_string().contains("1048576-byte limit"), "{error}");
    assert!(compile(PatternKind::Regex, r"(?-u:\w){25}", false).is_ok());
    assert!(compile(PatternKind::Regex, r"\w{20}", false).is_ok());
}

#[test]
fn count_saturates_at_max_count() {
    let haystack = "a".repeat(1_000);
    let scan = regex("a").scan(&haystack, 4, 10);
    assert_eq!(scan.count, 10);
    assert_eq!(scan.spans.len(), 4);
    let scan = regex("a").scan(&haystack, 4, MAX_COUNT_PER_VALUE);
    assert_eq!(scan.count, 1_000);
}

#[test]
fn pathological_rescans_are_bounded_by_max_count() {
    // Every match of `a` first scans to the end for the preferred
    // `[a-z]*b` branch, so each iteration is linear in the value. The
    // count cap bounds the iterations.
    let haystack = "a".repeat(20_000);
    let scan = regex("[a-z]*b|a").scan(&haystack, MAX_SPANS_PER_VALUE, 100);
    assert_eq!(scan.count, 100);
    assert_eq!(scan.spans.len(), MAX_SPANS_PER_VALUE);
    assert_eq!(offsets(&scan)[15], (15, 16, "a"));
}

#[test]
fn a_checked_scan_checks_before_every_search_and_stops_on_error() {
    // Each search for `[a-z]*b|a` rescans the rest of the value.
    let haystack = "a".repeat(1_000);
    let matcher = regex("[a-z]*b|a");
    let mut checks = 0;
    let scan = matcher
        .scan_checked(&haystack, MAX_SPANS_PER_VALUE, 100, || {
            checks += 1;
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!((scan.count, checks), (100, 101));
    let mut checks = 0;
    let stopped = matcher.scan_checked(&haystack, MAX_SPANS_PER_VALUE, 100, || {
        checks += 1;
        if checks == 3 {
            Err("cancelled")
        } else {
            Ok(())
        }
    });
    assert_eq!((stopped, checks), (Err("cancelled"), 3));
    // A value without a match is searched once.
    let mut checks = 0;
    let scan = regex("needle")
        .scan_checked("haystack", 16, 100, || {
            checks += 1;
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!((scan, checks), (Scan::default(), 1));
}

#[test]
fn matches_are_leftmost_first_and_non_overlapping() {
    let scan = regex("aa").scan("aaaaa", 16, 100);
    assert_eq!(offsets(&scan), vec![(0, 2, "aa"), (2, 4, "aa")]);
    let scan = regex("a|ab").scan("ab", 16, 100);
    assert_eq!(offsets(&scan), vec![(0, 1, "a")]);
}

#[test]
fn full_match_anchors_the_whole_value() {
    let full = |text: &str| {
        Matcher::compile_full_match(Pattern {
            kind: PatternKind::Regex,
            text,
            case_insensitive: false,
        })
        .expect("valid pattern")
    };
    assert!(full("a.c").is_match("abc"));
    assert!(!full("a.c").is_match("xabc"));
    assert!(!full("a.c").is_match("abcx"));
    assert!(full("a|ab").is_match("ab"));
    assert!(full("").is_match(""));
    assert!(!full("").is_match("a"));
    assert!(full("a*").is_match(""));
    assert!(full("(?m)^a$").is_match("a"));
    assert!(!full("(?m)^a$").is_match("a\na"));
    // A `(?x)` comment cannot swallow the anchors.
    assert!(full("(?x)a b # comment").is_match("ab"));
    assert!(!full("(?x)a b # comment").is_match("abc"));
    // An unbalanced pattern stays invalid instead of escaping the group.
    assert!(Matcher::compile_full_match(Pattern {
        kind: PatternKind::Regex,
        text: "a)|(b",
        case_insensitive: false,
    })
    .is_err());

    let insensitive = Matcher::compile_full_match(Pattern {
        kind: PatternKind::Literal,
        text: "A.B",
        case_insensitive: true,
    })
    .unwrap();
    assert!(insensitive.is_match("a.b"));
    assert!(!insensitive.is_match("axb"));
}

#[test]
fn full_match_checks_the_longest_required_literal_first() {
    let full = |text: &str, case_insensitive: bool| {
        Matcher::compile_full_match(Pattern {
            kind: PatternKind::Regex,
            text,
            case_insensitive,
        })
        .expect("valid pattern")
    };
    let required = |matcher: &Matcher| {
        matcher
            .required
            .as_ref()
            .map(|finder| finder.needle().to_vec())
    };

    let contains = full(".*authoriz.*", false);
    assert_eq!(required(&contains), Some(b"authoriz".to_vec()));
    assert!(contains.is_match(r#"{"authorizer":"TOKEN"}"#));
    assert!(!contains.is_match(r#"{"customAuthorizerArn":"x"}"#));
    // The literal alone is not enough: the regex still decides.
    assert!(!contains.is_match("authoriz\n"));
    assert_eq!(contains.scan("x authoriz", 16, 100).count, 1);
    assert_eq!(contains.scan("x Authoriz", 16, 100).count, 0);

    assert_eq!(
        required(&full(r"ab\d+wxyz.*c", false)),
        Some(b"wxyz".to_vec())
    );
    assert_eq!(required(&full("exact", false)), Some(b"exact".to_vec()));
    // Patterns without a top-level literal run the regex alone.
    assert_eq!(required(&full(r"\d+|x", false)), None);
    assert_eq!(required(&full("", false)), None);

    // Case folding turns letters into classes, never into a literal that
    // would reject other cases; case-invariant runs may still be required.
    let folded = full(".*XV81KQ.*", true);
    assert_ne!(required(&folded), Some(b"XV81KQ".to_vec()));
    assert!(folded.is_match("svc-xv81kq@corp.example"));
    assert!(!folded.is_match("svc-xv82kq@corp.example"));
    let inline = full("(?i).*Authoriz.*", false);
    assert!(inline.is_match("AUTHORIZATION REVIEW"));
    assert!(inline.is_match("customAuthorizerArn"));
}

#[test]
fn invalid_utf8_byte_classes_are_rejected() {
    assert!(compile(PatternKind::Regex, r"(?-u:\xFF)", false).is_err());
}
