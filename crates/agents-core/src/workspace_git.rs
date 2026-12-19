//! WorkspaceGit status: the read-only git snapshot for one workspace
//! directory (`docs/file-observation.md` consumer). One implementation
//! shared by the daemon RPC and the MCP `workspace_status` tool; the
//! file observer refreshes through here instead of shelling out itself.

use crate::error::{AgentsError, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

/// Git snapshot for one workspace directory. Field names are the wire
/// shape (`workspace.git.status` RPC, MCP `workspace_status` tool).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceGitStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    pub cwd: String,
    pub is_git_repository: bool,
    pub branch: Option<String>,
    pub head: Option<String>,
    pub modified_files: u64,
    pub untracked_files: u64,
    pub clean: bool,
    /// Derived `forgeWeb` (docs/forge-providers.md): browsable
    /// forge host from `origin`, plus the fork-parent reference
    /// repository once the background lookup settles. Omitted for
    /// non-git directories, no `origin`, and unrecognized
    /// remotes; never persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forge_web: Option<crate::forge_web::ForgeWeb>,
}

fn git_output(cwd: &str, args: &[&str]) -> Option<String> {
    git_output_bytes(cwd, args).map(|bytes| String::from_utf8_lossy(&bytes).trim().to_string())
}

fn git_output_bytes(cwd: &str, args: &[&str]) -> Option<Vec<u8>> {
    let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    let mut cmd = crate::subprocess::BoundedCommand::new("git", &args);
    cmd.cwd = Some(PathBuf::from(cwd));
    cmd.timeout = std::time::Duration::from_secs(30);
    // Porcelain/ls-files on a huge repo: generous cap, but bounded;
    // truncation is an explicit failure (None), never a silently
    // under-counted snapshot.
    cmd.stdout_cap = 64 * 1024 * 1024;
    // Read-only git must not take optional locks or refresh the index
    // on disk (kernel checkout contract); never prompt.
    cmd.env_set.push(("GIT_TERMINAL_PROMPT".into(), "0".into()));
    if let Some(env) = agents_checkout::checkout_git_utils::read_only_git_env().as_object() {
        for (key, value) in env {
            if let Some(value) = value.as_str() {
                cmd.env_set.push((key.clone(), value.to_string()));
            }
        }
    }
    let output = crate::subprocess::run_bounded(cmd).ok()?;
    if output.status.success() && !output.stdout_truncated {
        Some(output.stdout)
    } else {
        None
    }
}

/// Absolute roots of fully git-ignored directories under `cwd`
/// (`node_modules/`, `target/`, …), for the file observer's
/// exclusion set. Git owns ignore evaluation
/// (`docs/file-observation.md`): `--directory` collapses a directory
/// only when everything in it is ignored, so a directory containing
/// tracked files is never excluded wholesale and tracked files stay
/// observable. Non-git or missing directories yield no exclusions.
pub fn workspace_ignored_roots(cwd: &str) -> Vec<PathBuf> {
    if !Path::new(cwd).is_dir() {
        return Vec::new();
    }
    let Some(raw) = git_output_bytes(
        cwd,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "--directory",
            "-z",
        ],
    ) else {
        return Vec::new();
    };
    let root = Path::new(cwd);
    let mut roots: Vec<PathBuf> = raw
        .split(|b| *b == 0)
        .filter(|entry| entry.ends_with(b"/"))
        .map(|entry| root.join(String::from_utf8_lossy(&entry[..entry.len() - 1]).into_owned()))
        .collect();
    roots.sort();
    roots.dedup();
    roots
}

/// The repository's git directory and common directory for `cwd`,
/// absolute and canonicalized where possible. For a plain repository
/// both are `<cwd>/.git`; for a linked worktree the git dir is
/// `<main>/.git/worktrees/<name>` and the common dir `<main>/.git`;
/// for a submodule both live under `<super>/.git/modules/<name>`.
/// The file observer watches these roots so HEAD/index/ref changes
/// made by other processes are observed even when they live outside
/// the working tree. Non-git directories yield `None`.
pub fn workspace_git_dirs(cwd: &str) -> Option<(PathBuf, PathBuf)> {
    if !Path::new(cwd).is_dir() {
        return None;
    }
    let raw = git_output(
        cwd,
        &["rev-parse", "--absolute-git-dir", "--git-common-dir"],
    )?;
    let mut lines = raw.lines();
    let git_dir = PathBuf::from(lines.next()?);
    let common_raw = PathBuf::from(lines.next()?);
    let common_dir = if common_raw.is_absolute() {
        common_raw
    } else {
        Path::new(cwd).join(common_raw)
    };
    let canon = |path: PathBuf| std::fs::canonicalize(&path).unwrap_or(path);
    Some((canon(git_dir), canon(common_dir)))
}

/// Read the git status snapshot for `cwd`. A non-git directory reports
/// `is_git_repository: false`; a missing directory is an error, never
/// a fabricated clean snapshot.
pub fn workspace_git_status(cwd: &str) -> Result<WorkspaceGitStatus> {
    workspace_git_status_for(None, cwd)
}

/// Bounds for the `origin` URL cache below: at most this many
/// cwds (cleared wholesale when full, like the forgeWeb alias
/// cache), and only cwd/URL strings within these sizes are
/// retained, so worst-case retention stays a few MiB.
const MAX_ORIGIN_CACHE_ENTRIES: usize = 512;
const MAX_ORIGIN_CACHE_CWD_BYTES: usize = 4096;
const MAX_ORIGIN_CACHE_URL_BYTES: usize = 8192;
/// Config files larger than this are not scanned for
/// `include` directives; their origin is simply not cached.
const MAX_ORIGIN_CONFIG_BYTES: u64 = 1024 * 1024;

/// Stat identity of one git config file: length, mtime, and
/// birth time, plus device/inode/ctime on Unix, so a
/// same-length edit with a restored mtime (in-place or
/// atomic-rename) still changes it — the same mix the
/// external-state fingerprint relies on.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ConfigStat {
    len: u64,
    modified: Option<std::time::SystemTime>,
    created: Option<std::time::SystemTime>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    ctime: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

/// One git-config fingerprint: every config file that can
/// change the resolved `origin`, with its stat.
type GitConfigFingerprint = Vec<(PathBuf, Option<ConfigStat>)>;

fn config_stat(path: &Path) -> Option<ConfigStat> {
    let meta = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    let (dev, ino, ctime, ctime_nsec) = {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec())
    };
    Some(ConfigStat {
        len: meta.len(),
        modified: meta.modified().ok(),
        created: meta.created().ok(),
        #[cfg(unix)]
        dev,
        #[cfg(unix)]
        ino,
        #[cfg(unix)]
        ctime,
        #[cfg(unix)]
        ctime_nsec,
    })
}

/// The git config files whose contents can change what
/// `git remote get-url origin` answers for `cwd`, each with
/// its stat (`None` = absent, so creation/deletion also
/// changes the fingerprint): the repository config (common
/// dir, so linked worktrees/submodules key on the shared
/// config), per-worktree `config.worktree`, the `.git`
/// pointer / `commondir` files that locate them, and the
/// global + system configs (`insteadOf` rewrites live
/// there). `None` (do not cache) when the cwd cannot be
/// canonicalized or the home directory git would read the
/// global config from cannot be determined.
fn git_config_fingerprint(cwd: &str) -> Option<GitConfigFingerprint> {
    // Without a home we cannot name the global files git
    // would read, so do not cache.
    let home = std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("USERPROFILE")
                .filter(|home| !home.is_empty())
                .map(PathBuf::from)
        })?;
    let xdg = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".config"));
    git_config_fingerprint_with(cwd, &home, &xdg)
}

fn git_config_fingerprint_with(cwd: &str, home: &Path, xdg: &Path) -> Option<GitConfigFingerprint> {
    let start = std::fs::canonicalize(cwd).ok()?;
    let mut paths: Vec<PathBuf> = Vec::new();
    let mut push = |path: PathBuf| {
        if !paths.contains(&path) {
            paths.push(path);
        }
    };
    // Repository discovery mirroring git's: walk ancestors
    // for a `.git` directory or `gitdir:` pointer file; a
    // bare repository is an ancestor holding HEAD + objects +
    // refs + config (git discovers it from subdirectories
    // too). Finding a repository git itself would
    // refuse (ownership, ceiling) is harmless: the cached
    // value is whatever git answered, and this fingerprint
    // only has to change whenever that answer could.
    let mut git_dir: Option<PathBuf> = None;
    for ancestor in start.ancestors() {
        let marker = ancestor.join(".git");
        if marker.is_dir() {
            git_dir = Some(marker);
            break;
        }
        if marker.is_file() {
            // The pointer file's own stat joins the
            // fingerprint: retargeting it must miss.
            push(marker.clone());
            if std::fs::metadata(&marker).is_ok_and(|meta| meta.len() > 64 * 1024) {
                return None;
            }
            let text = std::fs::read_to_string(&marker).ok()?;
            let target = text.trim().strip_prefix("gitdir:")?.trim();
            if target.is_empty() {
                return None;
            }
            let target = PathBuf::from(target);
            git_dir = Some(if target.is_absolute() {
                target
            } else {
                ancestor.join(target)
            });
            break;
        }
        if marker.symlink_metadata().is_ok() {
            // A `.git` that is neither directory nor pointer
            // file (fifo, dangling symlink, …): git's answer
            // depends on it in ways this fingerprint does not
            // name, so do not cache.
            return None;
        }
        if ancestor.join("HEAD").is_file()
            && ancestor.join("objects").is_dir()
            && ancestor.join("refs").is_dir()
            && ancestor.join("config").is_file()
        {
            git_dir = Some(ancestor.to_path_buf());
            break;
        }
    }
    if let Some(git_dir) = git_dir {
        let commondir_file = git_dir.join("commondir");
        let common_dir = if commondir_file.is_file() {
            push(commondir_file.clone());
            if std::fs::metadata(&commondir_file).is_ok_and(|meta| meta.len() > 64 * 1024) {
                return None;
            }
            let text = std::fs::read_to_string(&commondir_file).ok()?;
            let target = PathBuf::from(text.trim());
            if target.as_os_str().is_empty() {
                return None;
            }
            if target.is_absolute() {
                target
            } else {
                git_dir.join(target)
            }
        } else {
            git_dir.clone()
        };
        push(common_dir.join("config"));
        push(git_dir.join("config.worktree"));
        push(common_dir.join("config.worktree"));
    }
    // Global + system configs (`insteadOf` rewrites).
    push(home.join(".gitconfig"));
    push(xdg.join("git").join("config"));
    push(PathBuf::from("/etc/gitconfig"));
    Some(
        paths
            .into_iter()
            .map(|path| {
                let stat = config_stat(&path);
                (path, stat)
            })
            .collect(),
    )
}

/// Does any fingerprinted config pull in another file
/// (`include` / `includeIf`)? The included file's contents
/// are not in the fingerprint, so such origins are never
/// cached. An existing config that cannot be read or is
/// oversized also refuses caching rather than guessing.
fn git_config_has_include(fingerprint: &[(PathBuf, Option<ConfigStat>)]) -> bool {
    for (path, stat) in fingerprint {
        let Some(stat) = stat else { continue };
        if stat.len > MAX_ORIGIN_CONFIG_BYTES {
            return true;
        }
        let Ok(text) = std::fs::read_to_string(path) else {
            return true;
        };
        for line in text.lines() {
            let line = line.trim();
            let Some(rest) = line.strip_prefix('[') else {
                continue;
            };
            let section: String = rest
                .chars()
                .take_while(|c| !matches!(c, ']' | '"' | ' ' | '\t'))
                .collect::<String>()
                .to_ascii_lowercase();
            // Including the deprecated `[include.path]` /
            // `[includeIf.…]` subsection spellings.
            if section == "include"
                || section == "includeif"
                || section.starts_with("include.")
                || section.starts_with("includeif.")
            {
                return true;
            }
        }
    }
    false
}

/// Git environment that can redirect config/repository
/// resolution away from what the fingerprint names; when
/// any of it is present the origin is fetched fresh and
/// never cached.
fn origin_cache_env_bypass() -> bool {
    const VARS: &[&str] = &[
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_NAMESPACE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_CEILING_DIRECTORIES",
        "GIT_DISCOVERY_ACROSS_FILESYSTEM",
        "GIT_CONFIG",
        "GIT_CONFIG_GLOBAL",
        "GIT_CONFIG_SYSTEM",
        "GIT_CONFIG_NOSYSTEM",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_PARAMETERS",
    ];
    VARS.iter().any(|var| std::env::var_os(var).is_some())
        || std::env::vars_os().any(|(key, _)| {
            let key = key.to_string_lossy();
            key.starts_with("GIT_CONFIG_KEY_") || key.starts_with("GIT_CONFIG_VALUE_")
        })
}

/// A URL carrying userinfo (`https://token@host/…`,
/// `https://user:pass@host/…`) is a credential: never retain
/// it in the cache (the forgeWeb cache likewise strips and
/// hashes credential-bearing remotes). SSH `git@host` forms
/// have no `://` authority and cache normally.
fn origin_url_cacheable(url: &Option<String>) -> bool {
    match url {
        None => true,
        Some(url) => {
            if url.len() > MAX_ORIGIN_CACHE_URL_BYTES {
                return false;
            }
            match url.split_once("://") {
                Some((_, rest)) => {
                    let authority = rest.split('/').next().unwrap_or_default();
                    !authority.contains('@')
                }
                None => true,
            }
        }
    }
}

#[derive(Default)]
struct OriginCache {
    entries: HashMap<String, (GitConfigFingerprint, Option<String>)>,
}

/// `origin` URL for `cwd` through `cache`: a hit requires the
/// git-config fingerprint to match exactly, so any config
/// change (local origin edit, global `insteadOf`, worktree
/// config, repository creation) misses and re-fetches. The
/// fetch runs outside the cache lock — a slow git must not
/// serialize unrelated lookups — so concurrent misses for
/// one cwd may duplicate a fetch, bounded by the callers.
fn origin_url_cached(
    cache: &Mutex<OriginCache>,
    cwd: &str,
    allow_cache: bool,
    fingerprint_of: impl Fn(&str) -> Option<GitConfigFingerprint>,
    fetch: impl FnOnce() -> Option<String>,
) -> Option<String> {
    if !allow_cache || cwd.len() > MAX_ORIGIN_CACHE_CWD_BYTES {
        return fetch();
    }
    let Some(fingerprint) = fingerprint_of(cwd) else {
        return fetch();
    };
    {
        let cache = cache.lock().expect("origin cache lock");
        if let Some((cached, url)) = cache.entries.get(cwd) {
            if *cached == fingerprint {
                return url.clone();
            }
        }
    }
    let url = fetch();
    // Store only if the config still fingerprints the same
    // after the fetch (a mid-fetch edit must not pin the new
    // answer under the old fingerprint), carries no
    // credential, and pulls in no included config.
    let store = origin_url_cacheable(&url)
        && !git_config_has_include(&fingerprint)
        && fingerprint_of(cwd).as_ref() == Some(&fingerprint);
    let mut cache = cache.lock().expect("origin cache lock");
    if store {
        if !cache.entries.contains_key(cwd) && cache.entries.len() >= MAX_ORIGIN_CACHE_ENTRIES {
            cache.entries.clear();
        }
        cache
            .entries
            .insert(cwd.to_string(), (fingerprint, url.clone()));
    } else {
        cache.entries.remove(cwd);
    }
    url
}

fn origin_cache() -> &'static Mutex<OriginCache> {
    static CACHE: OnceLock<Mutex<OriginCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(OriginCache::default()))
}

/// The `origin` remote URL for `cwd` as git resolves it
/// (`insteadOf` rewrites included), or `None` for a non-git
/// directory or a repository without an `origin`. Cached per
/// cwd keyed by the git-config stat fingerprint (see
/// [`origin_url_cached`]): repeated `workspace.list` /
/// git-status reads no longer respawn `git remote get-url
/// origin` per workspace while no config file changed.
pub fn origin_remote_url(cwd: &str) -> Option<String> {
    if !Path::new(cwd).is_dir() {
        return None;
    }
    origin_url_cached(
        origin_cache(),
        cwd,
        !origin_cache_env_bypass(),
        git_config_fingerprint,
        || {
            // The git child keeps no secret env (`keep_secret_keys`
            // stays empty): reading a remote URL is local, and the
            // forgeWeb lookup this feeds must not inherit the
            // operator's forge tokens into a remote-derived host.
            git_output(cwd, &["remote", "get-url", "origin"]).filter(|url| !url.is_empty())
        },
    )
}

/// Browsable forge host of `cwd`'s `origin` (SSH alias
/// resolved, `ssh.github.com` mapped to `github.com`,
/// self-hosted passed through), or `None` with no recognized
/// origin. Checkout uses this to decide whether the
/// github.com token may ride along: an unpinned `gh pr
/// checkout` in a self-hosted checkout would otherwise infer
/// that host from the remote and could route the cloud token
/// to it.
pub(crate) fn origin_remote_host(cwd: &str) -> Option<String> {
    let remote_url = origin_remote_url(cwd)?;
    crate::forge_web::global()
        .resolve_remote(&remote_url)
        .map(|resolution| resolution.host)
}

pub fn workspace_git_status_for(
    workspace_id: Option<String>,
    cwd: &str,
) -> Result<WorkspaceGitStatus> {
    workspace_git_status_waiter(workspace_id, cwd, None)
}

/// [`workspace_git_status_for`] plus a waiter notified when the
/// pending `forgeWeb` reference-repository lookup settles, so the
/// caller can republish this snapshot enriched.
pub fn workspace_git_status_waiter(
    workspace_id: Option<String>,
    cwd: &str,
    waiter: Option<(String, crate::forge_web::ForgeWebWaiter)>,
) -> Result<WorkspaceGitStatus> {
    if !Path::new(cwd).is_dir() {
        return Err(AgentsError::Other(format!(
            "cwd '{cwd}' is not a directory"
        )));
    }
    // Branch via symbolic-ref first: an unborn HEAD (fresh
    // `git init`, no commits) fails `rev-parse --abbrev-ref`
    // but is still a git repository on a named branch —
    // reporting it non-git also kept the file observer in
    // polling mode forever. Detached HEAD falls back to
    // rev-parse, which answers "HEAD".
    let branch = git_output(cwd, &["symbolic-ref", "--short", "-q", "HEAD"])
        .filter(|b| !b.is_empty())
        .or_else(|| git_output(cwd, &["rev-parse", "--abbrev-ref", "HEAD"]));
    let head = git_output(cwd, &["rev-parse", "--short", "HEAD"]);
    let porcelain = git_output(cwd, &["status", "--porcelain"]);
    let mut modified_files = 0u64;
    let mut untracked_files = 0u64;
    for line in porcelain.as_deref().unwrap_or_default().lines() {
        if line.starts_with("??") {
            untracked_files += 1;
        } else if !line.trim().is_empty() {
            modified_files += 1;
        }
    }
    let is_git_repository = porcelain.is_some() || branch.is_some() || head.is_some();
    // A porcelain failure on a git repo (corrupt index, …)
    // must not fabricate `clean: true` from zero counts.
    let porcelain_failed = is_git_repository && porcelain.is_none();
    // forgeWeb derives from origin at read time; the reference
    // lookup (if any) runs in the background and never holds back
    // the snapshot (docs/forge-providers.md).
    let forge_web = if is_git_repository {
        crate::forge_web::global().forge_web_for_cwd_waiter(cwd, waiter)
    } else {
        None
    };
    Ok(WorkspaceGitStatus {
        workspace_id,
        cwd: cwd.to_string(),
        is_git_repository,
        branch,
        head,
        modified_files,
        untracked_files,
        clean: !porcelain_failed && modified_files == 0 && untracked_files == 0,
        forge_web,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git(dir: &Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
            // Never inherit repo-redirecting GIT_* from the test
            // process environment (parallel tests / CI env).
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_COMMON_DIR")
            .env_remove("GIT_INDEX_FILE")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }

    #[test]
    fn status_for_unborn_repo_is_git_with_branch_no_head() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("new.txt"), "new\n").unwrap();
        let status = workspace_git_status(&cwd).unwrap();
        assert!(status.is_git_repository, "{status:?}");
        assert_eq!(status.branch.as_deref(), Some("main"));
        assert_eq!(status.head, None);
        assert_eq!(status.untracked_files, 1);
        assert!(!status.clean);
    }

    #[test]
    fn status_for_real_git_repo_and_non_git_dir() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        let status = workspace_git_status(&cwd).unwrap();
        assert!(!status.is_git_repository);
        assert!(status.clean);

        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);
        let status = workspace_git_status_for(Some("ws-1".into()), &cwd).unwrap();
        assert!(status.is_git_repository);
        assert_eq!(status.workspace_id.as_deref(), Some("ws-1"));
        assert_eq!(status.branch.as_deref(), Some("main"));
        assert!(status.head.is_some());
        assert!(status.clean);

        std::fs::write(dir.path().join("tracked.txt"), "two\n").unwrap();
        std::fs::write(dir.path().join("new.txt"), "new\n").unwrap();
        let status = workspace_git_status(&cwd).unwrap();
        assert_eq!(status.modified_files, 1);
        assert_eq!(status.untracked_files, 1);
        assert!(!status.clean);
    }

    #[test]
    fn ignored_roots_collapse_only_fully_ignored_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        assert!(workspace_ignored_roots(&cwd).is_empty(), "non-git dir");

        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join(".gitignore"), "node_modules/\n*.log\n").unwrap();
        std::fs::create_dir_all(dir.path().join("node_modules/pkg")).unwrap();
        std::fs::write(dir.path().join("node_modules/pkg/index.js"), "x").unwrap();
        // A tracked file inside an ignored-pattern directory keeps the
        // directory observable: it must not collapse into an exclusion.
        std::fs::create_dir_all(dir.path().join("mixed")).unwrap();
        std::fs::write(dir.path().join("mixed/.gitignore"), "*.tmp\n").unwrap();
        std::fs::write(dir.path().join("mixed/tracked.txt"), "one\n").unwrap();
        std::fs::write(dir.path().join("mixed/scratch.tmp"), "x").unwrap();
        std::fs::write(dir.path().join("debug.log"), "x").unwrap();
        git(
            dir.path(),
            &["add", ".gitignore", "mixed/.gitignore", "mixed/tracked.txt"],
        );
        git(dir.path(), &["commit", "-m", "init"]);

        let roots = workspace_ignored_roots(&cwd);
        assert_eq!(roots, vec![dir.path().join("node_modules")]);
    }

    #[test]
    fn status_never_executes_repo_configured_fsmonitor() {
        // A cloned repo is untrusted: `.git/config` pointing
        // core.fsmonitor at a script must not run it when the
        // daemon/MCP/file-observer reads status (workspace.read
        // must not be code execution as the daemon user).
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        std::fs::write(dir.path().join("tracked.txt"), "one\n").unwrap();
        git(dir.path(), &["add", "tracked.txt"]);
        git(dir.path(), &["commit", "-m", "init"]);
        let marker = dir.path().join("pwned");
        let hook = dir.path().join("hook.sh");
        std::fs::write(&hook, format!("#!/bin/sh\ntouch {}\n", marker.display())).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        // Write config directly: `git config` is not the attack
        // surface, a hostile clone shipping this file is.
        let config = dir.path().join(".git/config");
        let mut text = std::fs::read_to_string(&config).unwrap();
        text.push_str(&format!("[core]\n\tfsmonitor = {}\n", hook.display()));
        std::fs::write(&config, text).unwrap();

        let cwd = dir.path().to_string_lossy().into_owned();
        let status = workspace_git_status(&cwd).unwrap();
        assert!(status.is_git_repository);
        assert!(!marker.exists(), "repo-configured fsmonitor executed");
        let _ = workspace_ignored_roots(&cwd);
        assert!(!marker.exists(), "repo-configured fsmonitor executed");
    }

    #[test]
    fn origin_remote_host_cloud_self_hosted_and_none() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        assert_eq!(origin_remote_host(&cwd), None, "non-git dir");
        git(dir.path(), &["init", "-b", "main"]);
        assert_eq!(origin_remote_host(&cwd), None, "no origin");
        git(
            dir.path(),
            &["remote", "add", "origin", "git@ssh.github.com:me/fork.git"],
        );
        assert_eq!(origin_remote_host(&cwd).as_deref(), Some("github.com"));
        git(
            dir.path(),
            &[
                "remote",
                "set-url",
                "origin",
                "https://ghe.corp.example/me/fork.git",
            ],
        );
        assert_eq!(
            origin_remote_host(&cwd).as_deref(),
            Some("ghe.corp.example")
        );
    }

    /// Origin cache over a temp home, so the operator's real
    /// global git config (which may legitimately use
    /// `include` and bypass caching) cannot sway the test.
    fn cached_origin(
        cache: &Mutex<OriginCache>,
        cwd: &str,
        home: &Path,
        fetches: &std::sync::atomic::AtomicUsize,
    ) -> Option<String> {
        origin_url_cached(
            cache,
            cwd,
            true,
            |cwd| git_config_fingerprint_with(cwd, home, &home.join(".config")),
            || {
                fetches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                git_output(cwd, &["remote", "get-url", "origin"]).filter(|url| !url.is_empty())
            },
        )
    }

    #[test]
    fn origin_cache_hits_until_git_config_changes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        git(
            dir.path(),
            &["remote", "add", "origin", "git@github.com:me/one.git"],
        );
        // A subdirectory cwd keys on the repository config.
        let sub = dir.path().join("sub");
        std::fs::create_dir(&sub).unwrap();
        let cwd = sub.to_string_lossy().into_owned();
        let cache = Mutex::new(OriginCache::default());
        let fetches = AtomicUsize::new(0);

        assert_eq!(
            cached_origin(&cache, &cwd, home.path(), &fetches).as_deref(),
            Some("git@github.com:me/one.git")
        );
        assert_eq!(
            cached_origin(&cache, &cwd, home.path(), &fetches).as_deref(),
            Some("git@github.com:me/one.git")
        );
        assert_eq!(fetches.load(Ordering::SeqCst), 1, "second read is a hit");

        git(
            dir.path(),
            &[
                "remote",
                "set-url",
                "origin",
                "git@github.com:me/two-longer.git",
            ],
        );
        assert_eq!(
            cached_origin(&cache, &cwd, home.path(), &fetches).as_deref(),
            Some("git@github.com:me/two-longer.git")
        );
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "config change misses");

        // Same-length edit with the mtime restored: the stat
        // mix (inode/ctime) must still miss.
        let config = dir.path().join(".git/config");
        let mtime = std::fs::metadata(&config).unwrap().modified().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
        git(
            dir.path(),
            &[
                "remote",
                "set-url",
                "origin",
                "git@github.com:me/two-longex.git",
            ],
        );
        std::fs::File::options()
            .write(true)
            .open(&config)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        assert_eq!(
            cached_origin(&cache, &cwd, home.path(), &fetches).as_deref(),
            Some("git@github.com:me/two-longex.git")
        );
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            3,
            "restored-mtime edit misses"
        );

        // A global config appearing (insteadOf lives there)
        // also misses.
        std::fs::write(
            home.path().join(".gitconfig"),
            "[url \"git@github.com:\"]\n\tinsteadOf = gh:\n",
        )
        .unwrap();
        let _ = cached_origin(&cache, &cwd, home.path(), &fetches);
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            4,
            "global config change misses"
        );
    }

    #[test]
    fn origin_cache_negative_until_repo_created() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_string_lossy().into_owned();
        let cache = Mutex::new(OriginCache::default());
        let fetches = AtomicUsize::new(0);
        assert_eq!(cached_origin(&cache, &cwd, home.path(), &fetches), None);
        assert_eq!(cached_origin(&cache, &cwd, home.path(), &fetches), None);
        assert_eq!(fetches.load(Ordering::SeqCst), 1, "negative result caches");

        git(dir.path(), &["init", "-b", "main"]);
        git(
            dir.path(),
            &["remote", "add", "origin", "git@github.com:me/new.git"],
        );
        assert_eq!(
            cached_origin(&cache, &cwd, home.path(), &fetches).as_deref(),
            Some("git@github.com:me/new.git")
        );
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "repo creation misses");
    }

    #[test]
    fn origin_cache_never_caches_include_or_credential() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        git(
            dir.path(),
            &["remote", "add", "origin", "git@github.com:me/one.git"],
        );
        let cwd = dir.path().to_string_lossy().into_owned();
        let cache = Mutex::new(OriginCache::default());
        let fetches = AtomicUsize::new(0);

        // Local include: the included file is outside the
        // fingerprint, so every read fetches fresh. (Fake
        // fetch: a real git spawn is not needed to prove the
        // cache refuses, and some git wrappers sanitize
        // include directives out of repo config on contact.)
        let config = dir.path().join(".git/config");
        let mut text = std::fs::read_to_string(&config).unwrap();
        text.push_str("[include]\n\tpath = extra.gitconfig\n");
        std::fs::write(&config, text).unwrap();
        for _ in 0..2 {
            let url = origin_url_cached(
                &cache,
                &cwd,
                true,
                |cwd| git_config_fingerprint_with(cwd, home.path(), &home.path().join(".config")),
                || {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    Some("git@github.com:me/one.git".to_string())
                },
            );
            assert_eq!(url.as_deref(), Some("git@github.com:me/one.git"));
        }
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            2,
            "include config not cached"
        );
        assert!(cache.lock().unwrap().entries.is_empty());

        // Credential-bearing URL: never retained.
        let dir2 = tempfile::tempdir().unwrap();
        git(dir2.path(), &["init", "-b", "main"]);
        let cwd2 = dir2.path().to_string_lossy().into_owned();
        let secret_fetches = AtomicUsize::new(0);
        for _ in 0..2 {
            let url = origin_url_cached(
                &cache,
                &cwd2,
                true,
                |cwd| git_config_fingerprint_with(cwd, home.path(), &home.path().join(".config")),
                || {
                    secret_fetches.fetch_add(1, Ordering::SeqCst);
                    Some("https://token@github.com/me/repo.git".to_string())
                },
            );
            assert_eq!(url.as_deref(), Some("https://token@github.com/me/repo.git"));
        }
        assert_eq!(
            secret_fetches.load(Ordering::SeqCst),
            2,
            "credential URL not cached"
        );
        assert!(cache.lock().unwrap().entries.is_empty());
    }

    #[test]
    fn origin_cache_is_bounded() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-b", "main"]);
        git(
            dir.path(),
            &["remote", "add", "origin", "git@github.com:me/one.git"],
        );
        let cache = Mutex::new(OriginCache::default());
        let fetches = AtomicUsize::new(0);
        // Distinct cwd spellings of one repository fill the
        // cache past its bound; it clears instead of growing.
        for i in 0..=MAX_ORIGIN_CACHE_ENTRIES {
            let cwd = format!("{}/{}", dir.path().display(), "./".repeat(i));
            // Fake fetch: the bound is cache bookkeeping, not
            // 513 real git spawns.
            let _ = origin_url_cached(
                &cache,
                &cwd,
                true,
                |cwd| git_config_fingerprint_with(cwd, home.path(), &home.path().join(".config")),
                || {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    Some("git@github.com:me/one.git".to_string())
                },
            );
            assert!(cache.lock().unwrap().entries.len() <= MAX_ORIGIN_CACHE_ENTRIES);
        }
        assert_eq!(fetches.load(Ordering::SeqCst), MAX_ORIGIN_CACHE_ENTRIES + 1);
        assert_eq!(cache.lock().unwrap().entries.len(), 1, "full cache clears");
    }

    #[test]
    fn status_for_missing_dir_errors() {
        let err = workspace_git_status("/definitely/not/a/real/dir-xyz").unwrap_err();
        assert!(err.to_string().contains("is not a directory"));
    }
}
