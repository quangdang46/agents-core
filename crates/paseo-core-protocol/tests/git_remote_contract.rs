use paseo_core_protocol::git_remote::{
    forge_web_host, is_complete_git_remote, is_forge_cloud_host, is_git_hub_host, normalize_host,
    parse_git_hub_remote_identity, parse_git_hub_remote_url, parse_git_remote_location,
    GitRemoteLocation,
};

fn loc(transport: &str, host: &str, port: Option<&str>, path: &str) -> Option<GitRemoteLocation> {
    Some(GitRemoteLocation {
        transport: transport.to_string(),
        host: host.to_string(),
        port: port.map(str::to_string),
        path: path.to_string(),
    })
}

// --- parse_git_remote_location: TS vectors (git-remote.test.ts) ---

#[test]
fn https_non_default_port_preserved() {
    assert_eq!(
        parse_git_remote_location("https://home-git.example.com:60443/team/repo.git")
            .unwrap()
            .port,
        Some("60443".to_string())
    );
}

#[test]
fn http_port_preserved() {
    assert_eq!(
        parse_git_remote_location("http://internal.example.com:3000/team/repo.git")
            .unwrap()
            .port,
        Some("3000".to_string())
    );
}

#[test]
fn https_default_port_omitted() {
    assert_eq!(
        parse_git_remote_location("https://github.com/acme/repo.git")
            .unwrap()
            .port,
        None
    );
}

#[test]
fn scp_form_has_no_port() {
    assert_eq!(
        parse_git_remote_location("git@host.example.com:team/repo.git")
            .unwrap()
            .port,
        None
    );
}

#[test]
fn explicit_default_ssh_port_omitted() {
    assert_eq!(
        parse_git_remote_location("ssh://git@github.com:22/acme/repo.git"),
        parse_git_remote_location("ssh://git@github.com/acme/repo.git")
    );
}

#[test]
fn scheme_remote_read_as_url_not_scp() {
    assert_eq!(
        parse_git_remote_location("ssh://git@example.com:2222/acme/repo.git"),
        loc("ssh", "example.com", Some("2222"), "acme/repo")
    );
}

// --- parse_git_remote_location: transports, hosts, paths ---

#[test]
fn transports_and_normalization() {
    assert_eq!(
        parse_git_remote_location("https://github.com/owner/repo"),
        loc("https", "github.com", None, "owner/repo")
    );
    assert_eq!(
        parse_git_remote_location("http://internal/owner/repo.git"),
        loc("http", "internal", None, "owner/repo")
    );
    assert_eq!(
        parse_git_remote_location("git@github.com:owner/repo.git"),
        loc("scp", "github.com", None, "owner/repo")
    );
    assert_eq!(
        parse_git_remote_location("  https://github.com/owner/repo  "),
        loc("https", "github.com", None, "owner/repo")
    );
    // Scheme and host case-fold; path case survives.
    assert_eq!(
        parse_git_remote_location("HTTPS://GitHub.COM/Owner/Repo"),
        loc("https", "github.com", None, "Owner/Repo")
    );
    // Trailing dot on the host is stripped.
    assert_eq!(
        parse_git_remote_location("https://github.com./owner/repo"),
        loc("https", "github.com", None, "owner/repo")
    );
    // Trailing slashes and `.git` strip together.
    assert_eq!(
        parse_git_remote_location("https://github.com/owner/repo.git/"),
        loc("https", "github.com", None, "owner/repo")
    );
    assert_eq!(
        parse_git_remote_location("git@github.com:/owner/repo.git/"),
        loc("scp", "github.com", None, "owner/repo")
    );
}

#[test]
fn userinfo_and_port_edges() {
    // Userinfo (incl. password) is dropped; last `@` wins.
    assert_eq!(
        parse_git_remote_location("https://user:pass@github.com/owner/repo"),
        loc("https", "github.com", None, "owner/repo")
    );
    assert_eq!(
        parse_git_remote_location("ssh://a@b@github.com/owner/repo"),
        loc("ssh", "github.com", None, "owner/repo")
    );
    // Explicit default ports normalize away, leading zeros and all.
    assert_eq!(
        parse_git_remote_location("https://github.com:443/owner/repo"),
        loc("https", "github.com", None, "owner/repo")
    );
    assert_eq!(
        parse_git_remote_location("https://github.com:0443/owner/repo"),
        loc("https", "github.com", None, "owner/repo")
    );
    // Port 0 is non-default and kept.
    assert_eq!(
        parse_git_remote_location("https://github.com:0/owner/repo"),
        loc("https", "github.com", Some("0"), "owner/repo")
    );
    // Empty port after `:` means no port.
    assert_eq!(
        parse_git_remote_location("https://github.com:/owner/repo"),
        loc("https", "github.com", None, "owner/repo")
    );
}

#[test]
fn scp_userinfo_edges() {
    // The user part may contain a port-looking `:` (no `://` present).
    assert_eq!(
        parse_git_remote_location("user@host.example.com:22/team/repo"),
        loc("scp", "host.example.com", None, "22/team/repo")
    );
    // Host case-folds in scp form too.
    assert_eq!(
        parse_git_remote_location("git@GitHub.COM:owner/repo"),
        loc("scp", "github.com", None, "owner/repo")
    );
}

#[test]
fn percent_encoding_and_ipv6() {
    // Pathname is percent-decoded (decodeURIComponent in TS).
    assert_eq!(
        parse_git_remote_location("https://github.com/own%65r/re%70o"),
        loc("https", "github.com", None, "owner/repo")
    );
    assert_eq!(
        parse_git_remote_location("https://example.com/a%20b/c"),
        loc("https", "example.com", None, "a b/c")
    );
    // Bracketed IPv6 host: brackets kept, port separate.
    assert_eq!(
        parse_git_remote_location("https://[::1]:8443/owner/repo.git"),
        loc("https", "[::1]", Some("8443"), "owner/repo")
    );
    assert_eq!(
        parse_git_remote_location("ssh://git@[2001:db8::1]/owner/repo"),
        loc("ssh", "[2001:db8::1]", None, "owner/repo")
    );
    // Dot segments resolve like the URL parser.
    assert_eq!(
        parse_git_remote_location("https://github.com/owner/../other/repo"),
        loc("https", "github.com", None, "other/repo")
    );
    assert_eq!(
        parse_git_remote_location("https://github.com/./owner/repo"),
        loc("https", "github.com", None, "owner/repo")
    );
    // Query/fragment never reach the path.
    assert_eq!(
        parse_git_remote_location("https://github.com/owner/repo?x=1#frag"),
        loc("https", "github.com", None, "owner/repo")
    );
}

#[test]
fn malformed_remotes_rejected() {
    for bad in [
        "",
        "   ",
        "owner/repo",
        "owner/repo.git",
        "git://github.com/owner/repo",
        "ftp://host/repo",
        "file:///tmp/repo",
        "github.com/owner/repo",
        "https://github.com",
        "https://github.com/",
        "https://github.com/.git",
        "git@github.com:",
        "git@github.com",
        "@github.com:owner/repo",
        "git@:owner/repo",
        "git@git_hub!.com:owner/repo",
        "https://github.com:99999/owner/repo",
        "https://github.com:abc/owner/repo",
        "https://github.com/%zz/repo",
        "https://github.com/%C3%28/repo",
        "https://[::1/owner/repo",
        "https://[]/owner/repo",
        "https://-bad.com/owner/repo",
        "ssh://git@github.com:22x/owner/repo",
        "git@github.com:owner/repo\nextra",
    ] {
        assert_eq!(parse_git_remote_location(bad), None, "input: {bad:?}");
        assert!(!is_complete_git_remote(bad), "input: {bad:?}");
    }
}

#[test]
fn complete_remotes_accepted() {
    for good in [
        "https://github.com/owner/repo",
        "http://internal/owner/repo.git",
        "ssh://git@github.com/owner/repo",
        "git@github.com:owner/repo.git",
        "  https://github.com/owner/repo  ",
        "https://home-git.example.com:60443/team/repo.git",
        "ssh://git@example.com:2222/acme/repo.git",
        "https://[::1]:8443/owner/repo",
        "git@host.example.com:team/repo.git",
        // `/^[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?$/` pins only the outer
        // chars, so a hyphen before a dot group is accepted.
        "https://bad-.com/owner/repo",
    ] {
        assert!(is_complete_git_remote(good), "input: {good:?}");
    }
}

// --- parse_git_hub_remote_url / identity ---

#[test]
fn github_remote_url_identity() {
    let id = parse_git_hub_remote_url("https://github.com/owner/repo.git").unwrap();
    assert_eq!(id.owner, "owner");
    assert_eq!(id.name, "repo");
    assert_eq!(id.repo, "owner/repo");

    let id = parse_git_hub_remote_url("git@github.com:owner/repo").unwrap();
    assert_eq!(id.repo, "owner/repo");

    let id = parse_git_hub_remote_url("ssh://git@ssh.github.com/owner/repo").unwrap();
    assert_eq!(id.repo, "owner/repo");

    // Non-GitHub host, and GitHub host with a nested path: no identity.
    assert_eq!(
        parse_git_hub_remote_url("https://gitlab.com/owner/repo"),
        None
    );
    assert_eq!(parse_git_hub_remote_url("https://github.com/a/b/c"), None);
    assert_eq!(parse_git_hub_remote_url("owner/repo"), None);
}

#[test]
fn github_remote_identity_segments() {
    let id = parse_git_hub_remote_identity("owner/repo").unwrap();
    assert_eq!(
        (id.owner.as_str(), id.name.as_str(), id.repo.as_str()),
        ("owner", "repo", "owner/repo")
    );
    // Empty segments are filtered, like JS split+filter(Boolean).
    assert_eq!(
        parse_git_hub_remote_identity("/owner/repo/").unwrap().repo,
        "owner/repo"
    );
    assert_eq!(
        parse_git_hub_remote_identity("owner//repo").unwrap().repo,
        "owner/repo"
    );
    assert_eq!(parse_git_hub_remote_identity("owner"), None);
    assert_eq!(parse_git_hub_remote_identity("a/b/c"), None);
    assert_eq!(parse_git_hub_remote_identity(""), None);
}

#[test]
fn github_host_checks() {
    assert!(is_git_hub_host("github.com"));
    assert!(is_git_hub_host("ssh.github.com"));
    assert!(!is_git_hub_host("gitlab.com"));
    assert!(!is_git_hub_host("api.github.com"));
    // isGitHubHost does NOT normalize — the parser lowercases first.
    assert!(!is_git_hub_host("GitHub.com"));
}

// --- normalize_host / forge helpers ---

#[test]
fn normalize_host_cases() {
    assert_eq!(normalize_host("GitHub.COM."), "github.com");
    assert_eq!(normalize_host("  Example.COM..  "), "example.com");
    assert_eq!(normalize_host(""), "");
    assert_eq!(normalize_host("[::1]"), "[::1]");
}

#[test]
fn forge_cloud_host_cases() {
    assert!(is_forge_cloud_host("github", "github.com"));
    assert!(is_forge_cloud_host("github", "SSH.GitHub.com."));
    assert!(is_forge_cloud_host("gitlab", "gitlab.com"));
    assert!(is_forge_cloud_host("gitea", "gitea.com"));
    assert!(is_forge_cloud_host("codeberg", "codeberg.org"));
    assert!(!is_forge_cloud_host("forgejo", "codeberg.org"));
    assert!(!is_forge_cloud_host("forgejo", "forgejo.org"));
    assert!(!is_forge_cloud_host("github", "gitlab.com"));
    assert!(!is_forge_cloud_host("unknown-forge", "github.com"));
}

#[test]
fn forge_web_host_cases() {
    // Cloud SSH alias maps to the web host.
    assert_eq!(forge_web_host("github", "ssh.github.com"), "github.com");
    assert_eq!(forge_web_host("github", "github.com"), "github.com");
    // Self-hosted and unknown-forge hosts pass through normalized.
    assert_eq!(
        forge_web_host("github", "git.corp.example.com"),
        "git.corp.example.com"
    );
    assert_eq!(forge_web_host("forgejo", "codeberg.org"), "codeberg.org");
    assert_eq!(forge_web_host("unknown", "EXAMPLE.com."), "example.com");
}

#[test]
fn location_json_omits_absent_port() {
    let with_port = parse_git_remote_location("https://example.com:8443/o/r").unwrap();
    let value = serde_json::to_value(&with_port).unwrap();
    assert_eq!(value["port"], serde_json::json!("8443"));
    let without = parse_git_remote_location("https://github.com/o/r").unwrap();
    let value = serde_json::to_value(&without).unwrap();
    assert!(value.get("port").is_none(), "{value}");
    assert_eq!(value["transport"], serde_json::json!("https"));
    assert_eq!(value["host"], serde_json::json!("github.com"));
    assert_eq!(value["path"], serde_json::json!("o/r"));
}
