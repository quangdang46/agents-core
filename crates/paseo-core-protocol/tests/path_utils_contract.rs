//! Native contract tests for `path_utils`, mirroring
//! `packages/protocol/src/path-utils.test.ts`.

use paseo_core_protocol::path_utils::{
    is_unc_path_within_root, parse_local_image_path, parse_unc_path, relative_unc_path,
    strip_cwd_prefix, strip_local_image_query_and_fragment, ParsedLocalImagePath,
};

fn drive(path: &str) -> ParsedLocalImagePath {
    ParsedLocalImagePath::Drive {
        path: path.to_string(),
    }
}

fn posix(path: &str) -> ParsedLocalImagePath {
    ParsedLocalImagePath::Posix {
        path: path.to_string(),
    }
}

fn expected_unc() -> ParsedLocalImagePath {
    ParsedLocalImagePath::Unc {
        host: "wsl.localhost".to_string(),
        share: "Ubuntu".to_string(),
        segments: ["home", "me", "proj", "shot.png"]
            .map(str::to_string)
            .to_vec(),
        canonical: r"\\wsl.localhost\Ubuntu\home\me\proj\shot.png".to_string(),
    }
}

#[test]
fn normalizes_local_drive_paths_and_local_drive_file_uris() {
    assert_eq!(
        parse_local_image_path(r"C:\foo\bar.png"),
        Some(drive("C:/foo/bar.png"))
    );
    assert_eq!(
        parse_local_image_path(r"\\?\C:\foo\bar.png"),
        Some(drive("C:/foo/bar.png"))
    );
    assert_eq!(
        parse_local_image_path("file:///C:/foo/bar.png"),
        Some(drive("C:/foo/bar.png"))
    );
    assert_eq!(
        parse_local_image_path("file:///tmp/chart.png?v=1#preview"),
        Some(posix("/tmp/chart.png"))
    );
    assert_eq!(
        parse_local_image_path("file:///tmp/screenshot%231%3Fdraft.png?v=2#preview"),
        Some(posix("/tmp/screenshot#1?draft.png"))
    );
}

#[test]
fn normalizes_unc_paths_and_host_based_file_uris() {
    let expected = Some(expected_unc());
    for source in [
        r"\\wsl.localhost\Ubuntu\home\me\proj\shot.png",
        "//wsl.localhost/Ubuntu/home/me/proj/shot.png",
        r"\\?\UNC\wsl.localhost\Ubuntu\home\me\proj\shot.png",
        "file://wsl.localhost/Ubuntu/home/me/proj/shot.png",
        "file:////wsl.localhost/Ubuntu/home/me/proj/shot.png",
        r"file:///\\wsl.localhost\Ubuntu\home\me\proj\shot.png",
    ] {
        assert_eq!(parse_local_image_path(source), expected, "{source}");
    }
}

#[test]
fn rejects_device_paths_malformed_file_uris_and_share_escaping_unc() {
    for source in [
        r"\\.\pipe\foo",
        "//./pipe/foo",
        r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\x.png",
        r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}",
        r"\\?\GLOBALROOT\Device\HarddiskVolume1\x.png",
        "file://./pipe/foo",
        r"file:///\\.\pipe\foo",
        r"file:///\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\x.png",
        "file://host",
        "file:/tmp/x.png",
        r"\\host\share\..\outside.png",
    ] {
        assert_eq!(parse_local_image_path(source), None, "{source}");
    }
}

#[test]
fn unc_paths_inside_workspace_root_match_across_forms() {
    let unc_root = r"\\wsl.localhost\Ubuntu\home\me\proj";
    let inside = parse_unc_path("//WSL.LOCALHOST/ubuntu/home/me/proj/sub/../shot.png")
        .expect("inside parses as UNC");
    assert!(is_unc_path_within_root(&inside, Some(unc_root)));
    assert!(is_unc_path_within_root(
        &inside,
        Some(r"\\?\UNC\wsl.localhost\Ubuntu\home\me\proj")
    ));
    assert_eq!(
        relative_unc_path(&inside, r"\\?\UNC\wsl.localhost\Ubuntu\home\me\proj").as_deref(),
        Some("shot.png")
    );
}

#[test]
fn unc_paths_outside_workspace_root_or_on_non_unc_roots_reject() {
    let unc_root = r"\\wsl.localhost\Ubuntu\home\me\proj";
    let sibling = parse_unc_path(r"\\wsl.localhost\Ubuntu\home\me\proj2\shot.png").expect("UNC");
    let escaped =
        parse_unc_path(r"\\wsl.localhost\Ubuntu\home\me\proj\..\other\shot.png").expect("UNC");
    let other_share = parse_unc_path(r"\\other\share\shot.png").expect("UNC");

    assert!(!is_unc_path_within_root(&sibling, Some(unc_root)));
    assert!(!is_unc_path_within_root(&escaped, Some(unc_root)));
    assert!(!is_unc_path_within_root(&other_share, Some(unc_root)));
    assert!(!is_unc_path_within_root(&sibling, Some("C:/repo")));
    assert!(!is_unc_path_within_root(&sibling, Some("/repo")));
    assert!(!is_unc_path_within_root(&sibling, None));
    assert_eq!(relative_unc_path(&sibling, unc_root), None);
}

#[test]
fn strip_local_image_preserves_extended_length_prefixes() {
    assert_eq!(
        strip_local_image_query_and_fragment(r"\\?\C:\foo\bar.png?v=2#top"),
        r"\\?\C:\foo\bar.png"
    );
    assert_eq!(
        strip_local_image_query_and_fragment(r"\\?\UNC\host\share\bar.png?v=2#top"),
        r"\\?\UNC\host\share\bar.png"
    );
    assert_eq!(
        strip_local_image_query_and_fragment("./hero%23draft%3Fv.png?v=2#preview"),
        "./hero%23draft%3Fv.png"
    );
}

#[test]
fn strip_cwd_prefix_matches_ts() {
    assert_eq!(
        strip_cwd_prefix("/tmp/repo/src/index.ts", Some("/tmp/repo")),
        "src/index.ts"
    );
    assert_eq!(strip_cwd_prefix("/tmp/repo", Some("/tmp/repo")), ".");
    assert_eq!(
        strip_cwd_prefix(r"C:\repo\src\a.ts", Some(r"C:\repo")),
        "src/a.ts"
    );
    assert_eq!(
        strip_cwd_prefix("/tmp/repo/src/a.ts", None),
        "/tmp/repo/src/a.ts"
    );
    assert_eq!(
        strip_cwd_prefix("/other/a.ts", Some("/tmp/repo")),
        "/other/a.ts"
    );
}
