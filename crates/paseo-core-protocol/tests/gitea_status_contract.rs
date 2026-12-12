//! Native contract tests for `gitea_status` (no TS test file exists for
//! `packages/protocol/src/gitea-status.ts`).

use paseo_core_protocol::gitea_status::map_gitea_commit_state;

#[test]
fn mapping_matches_ts_switch() {
    assert_eq!(map_gitea_commit_state("success"), "success");
    assert_eq!(map_gitea_commit_state("SUCCESS"), "success");
    assert_eq!(map_gitea_commit_state("failure"), "failure");
    assert_eq!(map_gitea_commit_state("error"), "failure");
    // warning is terminal and non-passing upstream.
    assert_eq!(map_gitea_commit_state("warning"), "failure");
    assert_eq!(map_gitea_commit_state("Warning"), "failure");
    assert_eq!(map_gitea_commit_state("skipped"), "skipped");
    assert_eq!(map_gitea_commit_state("pending"), "pending");
    assert_eq!(map_gitea_commit_state("anything-else"), "pending");
    assert_eq!(map_gitea_commit_state(""), "pending");
}

#[test]
fn ts_does_not_trim() {
    assert_eq!(map_gitea_commit_state(" success"), "pending");
    assert_eq!(map_gitea_commit_state("success "), "pending");
}
