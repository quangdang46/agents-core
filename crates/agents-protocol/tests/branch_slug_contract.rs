//! Native contract tests for `branch_slug`, mirroring
//! `packages/protocol/src/branch-slug.test.ts`.

use agents_protocol::branch_slug::{slugify, validate_branch_slug, MAX_SLUG_LENGTH};

fn error_of(slug: &str) -> String {
    validate_branch_slug(slug)
        .error
        .unwrap_or_else(|| "<valid>".to_string())
}

#[test]
fn slugify_cases_match_ts() {
    assert_eq!(slugify("My Feature"), "my-feature");
    assert_eq!(slugify("My___Feature! @#$ Next"), "my-feature-next");
    assert_eq!(slugify(" --- My Feature !!! "), "my-feature");
    assert_eq!(slugify(&"a".repeat(60)), "a".repeat(50));
    assert_eq!(slugify(""), "");
    assert_eq!(slugify("---"), "");
    assert_eq!(slugify("ABC123"), "abc123");
}

#[test]
fn slugify_truncation_cuts_at_late_hyphen_like_ts() {
    // 60-char slug whose 50-char cut lands after a hyphen past the halfway
    // point: TS keeps only up to that hyphen (exclusive).
    let input = format!("{} {}", "a".repeat(40), "b".repeat(30));
    assert_eq!(slugify(&input), "a".repeat(40));
    assert_eq!(MAX_SLUG_LENGTH, 50);
}

#[test]
fn validate_messages_match_ts() {
    assert!(validate_branch_slug("my-feature").valid);
    assert_eq!(validate_branch_slug("my-feature").error, None);
    assert!(validate_branch_slug("a/b-1").valid);

    assert_eq!(error_of(""), "Branch name cannot be empty");
    assert_eq!(
        error_of(&"a".repeat(101)),
        "Branch name too long (max 100 characters)"
    );
    assert_eq!(
        error_of("My Feature"),
        "Branch name must contain only lowercase letters, numbers, hyphens, and forward slashes"
    );
    assert_eq!(
        error_of("a:b"),
        "Branch name must contain only lowercase letters, numbers, hyphens, and forward slashes"
    );
    assert_eq!(
        error_of("-my-feature"),
        "Branch name cannot start or end with a hyphen"
    );
    assert_eq!(
        error_of("my-feature-"),
        "Branch name cannot start or end with a hyphen"
    );
    assert_eq!(
        error_of("my--feature"),
        "Branch name cannot have consecutive hyphens"
    );
}

#[test]
fn validate_rejects_path_escaping_slugs() {
    // A slug names a worktree path: absolute/empty-segment
    // forms must never validate (root.join would escape).
    for slug in ["/etc/passwd", "/abs", "trail/", "a//b", "//", "a/-b", "a/b-", "-/a"] {
        assert!(!validate_branch_slug(slug).valid, "{slug}");
    }
    assert!(validate_branch_slug("feature/add-login").valid);
}

#[test]
fn validate_length_boundary_is_inclusive() {
    assert!(validate_branch_slug(&"a".repeat(100)).valid);
    assert!(!validate_branch_slug(&"a".repeat(101)).valid);
}
