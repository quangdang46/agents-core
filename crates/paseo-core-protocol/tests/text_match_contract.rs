//! Native contract tests for `text_match`, mirroring
//! `packages/protocol/src/search/text-match.test.ts`.

use paseo_core_protocol::text_match::{
    compare_match_scores, fuzzy_policy_for_token, match_ranges, score_match, score_path_match,
    score_text_fields, text_fields_match_class, tokenize_query, FuzzyPolicy, MatchOptions,
    MatchScore, TextFieldsOptions,
};

fn score(tier: i64, offset: i64) -> MatchScore {
    MatchScore {
        tier,
        offset,
        spread: None,
    }
}

#[test]
fn tiers_and_offsets() {
    assert_eq!(
        score_match("", "anything", MatchOptions::default()),
        Some(score(0, 0))
    );
    assert_eq!(
        score_match("pi", "pi", MatchOptions::default()),
        Some(score(0, 0))
    );
    assert_eq!(
        score_match("feat", "feat/pi-direct-sdk", MatchOptions::default()),
        Some(score(1, 0))
    );
    assert_eq!(
        score_match("pi", "feat/pi-direct-sdk", MatchOptions::default()),
        Some(score(1, 5))
    );
    assert_eq!(
        score_match("par", "party", MatchOptions::default()),
        Some(score(2, 0))
    );
    assert_eq!(
        score_match("par", "a/party", MatchOptions::default()),
        Some(score(3, 2))
    );
    assert_eq!(
        score_match("art", "party", MatchOptions::default()),
        Some(score(4, 1))
    );
    assert_eq!(
        score_match("trmnl", "Fix terminal resizing", MatchOptions::default()),
        Some(MatchScore {
            tier: 5,
            offset: 4,
            spread: Some(8)
        })
    );
    assert_eq!(
        score_match("xyz", "feat/pi-direct-sdk", MatchOptions::default()),
        None
    );
    assert_eq!(
        score_match("ab", "xxab x-ab-y", MatchOptions::default()),
        Some(score(1, 7))
    );
}

#[test]
fn fuzzy_policy_and_tiers() {
    assert_eq!(fuzzy_policy_for_token("pi"), None);
    assert_eq!(
        fuzzy_policy_for_token("main"),
        Some(FuzzyPolicy {
            max_edits: 1,
            transpositions_only: true
        })
    );
    assert_eq!(
        fuzzy_policy_for_token("stipe"),
        Some(FuzzyPolicy {
            max_edits: 1,
            transpositions_only: false
        })
    );
    assert_eq!(
        fuzzy_policy_for_token("configration"),
        Some(FuzzyPolicy {
            max_edits: 2,
            transpositions_only: false
        })
    );
    assert_eq!(
        score_match(
            "bulling",
            "add stripe billing",
            MatchOptions {
                fuzzy: Some(FuzzyPolicy {
                    max_edits: 2,
                    transpositions_only: false
                }),
                subsequence: None
            }
        ),
        Some(MatchScore {
            tier: 6,
            offset: 11,
            spread: Some(1)
        })
    );
}

#[test]
fn path_fields_and_ranges() {
    assert_eq!(
        score_path_match("blank page editor", "blankpage/editor"),
        Some(score(0, 0))
    );
    assert_eq!(
        score_path_match("blank page editor", "projects/blankpage/editor"),
        Some(score(4, 9))
    );
    assert!(score_text_fields(
        "stripe billing",
        &["add stripe billing system"],
        TextFieldsOptions::default()
    )
    .is_some());
    assert_eq!(
        score_text_fields(
            "stripe rosetta",
            &["add stripe billing system"],
            TextFieldsOptions::default()
        ),
        None
    );
    assert_eq!(
        text_fields_match_class("auth", &["oauth-refactor"], TextFieldsOptions::default()),
        Some(paseo_core_protocol::text_match::MatchClass::InsideWord)
    );
    assert!(compare_match_scores(&score(1, 10), &score(2, 0)) < 0);
    assert_eq!(
        tokenize_query("  Stripe\tBilling "),
        vec!["stripe".to_string(), "billing".to_string()]
    );
    assert_eq!(
        match_ranges("stripe", "add stripe billing", score(1, 4)),
        vec![paseo_core_protocol::text_match::MatchRange {
            start: 4,
            length: 6
        }]
    );
}
