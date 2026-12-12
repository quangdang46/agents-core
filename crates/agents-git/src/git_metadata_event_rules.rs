//! Pure git-metadata path classification
//! (`packages/server/src/server/git-metadata-event-rules.ts`).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GitMetadataScope {
    Worktree,
    Common,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum GitMetadataEffect {
    Ignore,
    Owner {
        #[serde(rename = "refreshBase")]
        refresh_base: bool,
    },
    All {
        #[serde(rename = "refreshBase")]
        refresh_base: bool,
    },
    Ref {
        namespace: String,
        r#ref: String,
    },
}

// `id` names each ported rule for parity with the TS table; routing
// does not read it yet.
#[allow(dead_code)]
struct Rule {
    id: &'static str,
    scope: &'static str,      // worktree/common/both
    match_kind: &'static str, // exact/prefix/suffix
    path: &'static str,
    route: &'static str, // ignore/owner/all/local-ref/remote-ref
    refresh_base: bool,
    prune: bool,
    diff_input: bool,
}

const RULES: &[Rule] = &[
    Rule {
        id: "lock",
        scope: "both",
        match_kind: "suffix",
        path: ".lock",
        route: "ignore",
        refresh_base: false,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "worktree-index",
        scope: "worktree",
        match_kind: "exact",
        path: "index",
        route: "owner",
        refresh_base: false,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "worktree-head",
        scope: "worktree",
        match_kind: "exact",
        path: "HEAD",
        route: "owner",
        refresh_base: true,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "worktree-config",
        scope: "worktree",
        match_kind: "exact",
        path: "config.worktree",
        route: "owner",
        refresh_base: true,
        prune: false,
        diff_input: true,
    },
    Rule {
        id: "paseo-worktree-metadata",
        scope: "both",
        match_kind: "exact",
        path: "paseo/worktree.json",
        route: "owner",
        refresh_base: true,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "main-index",
        scope: "common",
        match_kind: "exact",
        path: "index",
        route: "owner",
        refresh_base: false,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "main-head",
        scope: "common",
        match_kind: "exact",
        path: "HEAD",
        route: "owner",
        refresh_base: true,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "local-branch",
        scope: "common",
        match_kind: "prefix",
        path: "refs/heads/",
        route: "local-ref",
        refresh_base: false,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "tag",
        scope: "common",
        match_kind: "prefix",
        path: "refs/tags/",
        route: "all",
        refresh_base: true,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "remote-branch",
        scope: "common",
        match_kind: "prefix",
        path: "refs/remotes/",
        route: "remote-ref",
        refresh_base: false,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "packed-refs",
        scope: "common",
        match_kind: "exact",
        path: "packed-refs",
        route: "all",
        refresh_base: true,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "reftable",
        scope: "common",
        match_kind: "prefix",
        path: "reftable/",
        route: "all",
        refresh_base: true,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "shared-config",
        scope: "common",
        match_kind: "exact",
        path: "config",
        route: "all",
        refresh_base: true,
        prune: false,
        diff_input: true,
    },
    Rule {
        id: "shared-attributes",
        scope: "common",
        match_kind: "exact",
        path: "info/attributes",
        route: "all",
        refresh_base: false,
        prune: false,
        diff_input: true,
    },
    Rule {
        id: "worktree-administration",
        scope: "common",
        match_kind: "prefix",
        path: "worktrees/",
        route: "ignore",
        refresh_base: false,
        prune: false,
        diff_input: false,
    },
    Rule {
        id: "hooks",
        scope: "common",
        match_kind: "prefix",
        path: "hooks/",
        route: "ignore",
        refresh_base: false,
        prune: true,
        diff_input: false,
    },
    Rule {
        id: "ref-logs",
        scope: "common",
        match_kind: "prefix",
        path: "logs/",
        route: "ignore",
        refresh_base: false,
        prune: true,
        diff_input: false,
    },
    Rule {
        id: "object-database",
        scope: "common",
        match_kind: "prefix",
        path: "objects/",
        route: "ignore",
        refresh_base: false,
        prune: true,
        diff_input: false,
    },
];

fn scope_str(scope: &GitMetadataScope) -> &'static str {
    match scope {
        GitMetadataScope::Worktree => "worktree",
        GitMetadataScope::Common => "common",
    }
}

fn matches(match_kind: &str, pattern: &str, path: &str) -> bool {
    match match_kind {
        "exact" => path == pattern,
        "suffix" => path.ends_with(pattern),
        "prefix" => path == &pattern[..pattern.len() - 1] || path.starts_with(pattern),
        _ => false,
    }
}

fn find_rule<'a>(scope: &GitMetadataScope, path: &str) -> Option<&'a Rule> {
    let s = scope_str(scope);
    RULES
        .iter()
        .find(|r| (r.scope == "both" || r.scope == s) && matches(r.match_kind, r.path, path))
}

pub fn classify_git_metadata_path(scope: GitMetadataScope, input_path: &str) -> GitMetadataEffect {
    let path = input_path.replace('\\', "/");
    let Some(rule) = find_rule(&scope, &path) else {
        return GitMetadataEffect::Ignore;
    };
    match rule.route {
        "ignore" => GitMetadataEffect::Ignore,
        "owner" => GitMetadataEffect::Owner {
            refresh_base: rule.refresh_base,
        },
        "all" => GitMetadataEffect::All {
            refresh_base: rule.refresh_base,
        },
        "local-ref" => GitMetadataEffect::Ref {
            namespace: "local".to_string(),
            r#ref: path.get(rule.path.len()..).unwrap_or("").to_string(),
        },
        "remote-ref" => GitMetadataEffect::Ref {
            namespace: "remote".to_string(),
            r#ref: path.get(rule.path.len()..).unwrap_or("").to_string(),
        },
        _ => GitMetadataEffect::Ignore,
    }
}

pub fn affects_git_diff_interpretation(scope: GitMetadataScope, input_path: &str) -> bool {
    let path = input_path.replace('\\', "/");
    let Some(rule) = find_rule(&scope, &path) else {
        return false;
    };
    rule.diff_input
}

pub fn get_pruned_git_metadata_paths(scope: GitMetadataScope) -> Vec<String> {
    let s = scope_str(&scope);
    RULES
        .iter()
        .filter(|r| (r.scope == "both" || r.scope == s) && r.prune && r.match_kind == "prefix")
        .map(|r| r.path[..r.path.len() - 1].to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bare_ref_directory_does_not_panic() {
        // Prefix rules also match the bare directory (`refs/heads`
        // for pattern `refs/heads/`); extracting the ref name must
        // not slice past the end. A watcher event for the directory
        // itself reaches this path.
        assert_eq!(
            classify_git_metadata_path(GitMetadataScope::Common, "refs/heads"),
            GitMetadataEffect::Ref {
                namespace: "local".to_string(),
                r#ref: String::new(),
            }
        );
        assert_eq!(
            classify_git_metadata_path(GitMetadataScope::Common, "refs/heads/main"),
            GitMetadataEffect::Ref {
                namespace: "local".to_string(),
                r#ref: "main".to_string(),
            }
        );
    }
}
