//! Private directory creation for state that holds prompts,
//! config, and credential-adjacent files.
//!
//! Two shapes share one component walker:
//!
//! * [`ensure_private_dir`] owns the leaf: it is created mode
//!   `0700` on Unix, a pre-existing leaf with group/other access
//!   is tightened to `0700`, and a symlinked leaf is refused,
//!   never followed (the target could be a shared directory
//!   whose tightening — and every later private write — would
//!   land outside the directory the caller named). Missing
//!   ancestors are created `0700`; pre-existing ancestors are
//!   left exactly as found, symlinked ones included (an
//!   operator home under a symlinked volume stays valid).
//! * [`ensure_private_parents`] is the generic parent creation
//!   for a private file (atomic write, lock file, database):
//!   missing components are created `0700`, a symlinked
//!   *immediate* parent is refused, and pre-existing parents
//!   are never chmodded — the caller asked for a private file,
//!   not ownership of a directory tree it did not create.
//!   Symlinked ancestors above the immediate parent are
//!   followed as usual (`/tmp` on some platforms is one).
//!
//! Creation races are rechecked in both shapes: a component
//! that appears between the missing check and the create is
//! re-inspected — a planted symlink is refused and a loose
//! directory a concurrent creator made is tightened exactly
//! like the leaf, instead of being trusted.

use std::io;
use std::path::{Path, PathBuf};

/// Ensure `path` exists as a private directory: created mode
/// `0700` on Unix, a pre-existing leaf with group/other access
/// tightened to `0700`, a symlinked leaf refused. Missing
/// ancestors are created `0700`; pre-existing ancestors are
/// never chmodded.
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    // A symlinked leaf is refused on Unix, never followed.
    // Checked before the exists/create paths and again on the
    // AlreadyExists race below, where a concurrent creator
    // may have planted one.
    #[cfg(unix)]
    refuse_symlink_leaf(path)?;
    if path.is_dir() {
        return tighten_existing(path);
    }
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            create_missing_components(parent, false)?;
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        match std::fs::DirBuilder::new().mode(0o700).create(path) {
            Ok(()) => Ok(()),
            // Lost a creation race: the winner may have made
            // the leaf with a default (loose) mode or as a
            // symlink, so re-check and tighten exactly like a
            // pre-existing directory instead of trusting it.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                refuse_symlink_leaf(path)?;
                if path.is_dir() {
                    tighten_existing(path)
                } else {
                    Err(e)
                }
            }
            Err(e) => Err(e),
        }
    }
    #[cfg(not(unix))]
    {
        match std::fs::create_dir(path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {
                tighten_existing(path)
            }
            Err(e) => Err(e),
        }
    }
}

/// Create the missing components of a private file's parent
/// directory, mode `0700` on Unix. A symlinked immediate
/// parent is refused (private bytes must not land in a
/// directory the caller did not name); pre-existing parents —
/// loose ones included — are never chmodded.
pub fn ensure_private_parents(parent: &Path) -> io::Result<()> {
    if parent.as_os_str().is_empty() {
        return Ok(());
    }
    create_missing_components(parent, true)
}

/// Walk `parent` component by component (shallowest first),
/// creating each missing one `0700`. Existing components are
/// left untouched; `refuse_immediate_symlink` additionally
/// refuses a symlinked final component.
fn create_missing_components(parent: &Path, refuse_immediate_symlink: bool) -> io::Result<()> {
    let mut prefixes: Vec<PathBuf> = parent
        .ancestors()
        .filter(|prefix| !prefix.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .collect();
    prefixes.reverse();
    let last = prefixes.len().saturating_sub(1);
    for (index, prefix) in prefixes.iter().enumerate() {
        let immediate = index == last;
        match std::fs::symlink_metadata(prefix) {
            Ok(meta) if meta.file_type().is_symlink() => {
                if immediate && refuse_immediate_symlink {
                    return Err(symlink_error("parent directory", prefix));
                }
                if prefix.is_dir() {
                    continue;
                }
                return Err(not_a_directory(prefix));
            }
            Ok(meta) if meta.is_dir() => continue,
            Ok(_) => return Err(not_a_directory(prefix)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        match create_private_component(prefix) {
            Ok(()) => {}
            // Lost a creation race: re-inspect instead of
            // trusting the winner. A symlink planted in the
            // window is refused at any depth (we were about
            // to create a real directory there); a loose
            // directory is tightened like the leaf.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                match std::fs::symlink_metadata(prefix) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        return Err(symlink_error("parent directory", prefix));
                    }
                    Ok(meta) if meta.is_dir() => tighten_existing(prefix)?,
                    Ok(_) => return Err(e),
                    Err(_) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn create_private_component(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir(path)
    }
}

fn symlink_error(what: &str, path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "{what} {} is a symlink; refusing to follow it",
            path.display()
        ),
    )
}

fn not_a_directory(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotADirectory,
        format!("{} is not a directory", path.display()),
    )
}

/// Refuse a symlinked leaf (Unix). A missing leaf is fine;
/// other stat errors surface only when the leaf exists but
/// cannot be inspected, so creation errors stay primary.
#[cfg(unix)]
fn refuse_symlink_leaf(path: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(symlink_error("private directory", path)),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Tighten a pre-existing leaf to `0700` when group/other
/// have any access. On Linux the chmod goes through an
/// `O_NOFOLLOW|O_DIRECTORY` fd so a leaf swapped for a symlink
/// after the lstat check fails (`ELOOP`) instead of chmod-ing
/// the target; the path-based fallback covers a directory the
/// owner cannot read (mode without owner `r`) and non-Linux
/// Unix, where the lstat re-check is the guard. Non-Unix: no
/// mode.
fn tighten_existing(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        refuse_symlink_leaf(path)?;
        let mode = std::fs::symlink_metadata(path)?.permissions().mode();
        if mode & 0o077 == 0 {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            let opened = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
                .open(path);
            match opened {
                Ok(dir) => {
                    if !dir.metadata()?.is_dir() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            format!("private directory {} is not a directory", path.display()),
                        ));
                    }
                    return dir.set_permissions(std::fs::Permissions::from_mode(0o700));
                }
                // Swapped for a symlink / non-directory after
                // the check: refuse, never fall back to a
                // path chmod that would follow it.
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(code) if code == libc::ELOOP || code == libc::ENOTDIR
                    ) =>
                {
                    return Err(e);
                }
                // Unreadable-by-owner directory: fall through
                // to the lstat-guarded path chmod below.
                Err(_) => {}
            }
        }
        refuse_symlink_leaf(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_base(tag: &str) -> PathBuf {
        let base = std::env::temp_dir().join(format!(
            "agents-fs-private-dir-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&base).unwrap();
        base
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[cfg(unix)]
    #[test]
    fn fresh_subdir_and_missing_ancestors_are_0700() {
        let base = temp_base("fresh");
        let leaf = base.join("home").join("agents").join("project");
        ensure_private_dir(&leaf).unwrap();
        assert_eq!(mode(&leaf), 0o700);
        assert_eq!(mode(&base.join("home")), 0o700);
        assert_eq!(mode(&base.join("home").join("agents")), 0o700);
        // Idempotent on the now-existing private leaf.
        ensure_private_dir(&leaf).unwrap();
        assert_eq!(mode(&leaf), 0o700);
        let _ = std::fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[test]
    fn pre_existing_loose_leaf_tightened_parent_untouched() {
        use std::os::unix::fs::PermissionsExt;
        let base = temp_base("tighten");
        let parent = base.join("home");
        let leaf = parent.join("timeline");
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_private_dir(&leaf).unwrap();
        assert_eq!(mode(&leaf), 0o700);
        // Only the leaf is owned: a pre-existing parent keeps
        // its mode even when it is loose.
        assert_eq!(mode(&parent), 0o755);
        let _ = std::fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_subdir_refused_and_target_untouched() {
        use std::os::unix::fs::PermissionsExt;
        let base = temp_base("symlink");
        let target = base.join("shared");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        let leaf = base.join("home").join("agents");
        std::fs::create_dir_all(leaf.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&target, &leaf).unwrap();
        let err = ensure_private_dir(&leaf).unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        assert_eq!(mode(&target), 0o755);
        // A dangling symlink leaf is refused too, not created
        // through.
        let dangling = base.join("dangling");
        std::os::unix::fs::symlink(base.join("missing"), &dangling).unwrap();
        assert!(ensure_private_dir(&dangling).is_err());
        assert!(!base.join("missing").exists());
        let _ = std::fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[test]
    fn parents_create_missing_0700_and_never_chmod_existing() {
        use std::os::unix::fs::PermissionsExt;
        let base = temp_base("parents");
        // Fresh nested parent chain: every created component
        // is private.
        let fresh = base.join("a").join("b");
        ensure_private_parents(&fresh).unwrap();
        assert_eq!(mode(&base.join("a")), 0o700);
        assert_eq!(mode(&fresh), 0o700);
        // Pre-existing loose parent: left exactly as found.
        let loose = base.join("loose");
        std::fs::create_dir_all(&loose).unwrap();
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_private_parents(&loose).unwrap();
        assert_eq!(mode(&loose), 0o755);
        // A missing child of a loose parent is created 0700
        // without tightening the parent.
        let child = loose.join("child");
        ensure_private_parents(&child).unwrap();
        assert_eq!(mode(&child), 0o700);
        assert_eq!(mode(&loose), 0o755);
        // Symlinked immediate parent: refused, target
        // untouched.
        let target = base.join("shared");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = base.join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let err = ensure_private_parents(&link).unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        assert_eq!(mode(&target), 0o755);
        let _ = std::fs::remove_dir_all(base);
    }
}
