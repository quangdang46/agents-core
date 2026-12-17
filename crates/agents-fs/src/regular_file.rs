//! Opening state files without ever blocking on a FIFO/device.
//!
//! A plain `File::open` on a FIFO blocks until a writer appears,
//! so a planted FIFO at a state-file path (daemon auth, hosts,
//! config, a JSONL timeline) wedges the caller forever — in the
//! locked JSON update it wedges while holding the flock, taking
//! every later mutation down with it. `O_NONBLOCK` makes the
//! open itself return immediately, then `fstat` rejects anything
//! that is not a regular file: a symlink to a regular file still
//! works, a symlink to a FIFO is refused fast instead of hanging.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;

/// Reject `file` unless it is a regular file.
pub(crate) fn ensure_regular_file(file: &File, path: &Path) -> io::Result<()> {
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is not a regular file", path.display()),
        ));
    }
    Ok(())
}

fn nonblocking(options: &mut OpenOptions) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    #[cfg(not(unix))]
    let _ = options;
}

/// Open `path` for reading, refusing non-regular files fast
/// (see module docs). A missing file is `NotFound`, as usual.
pub fn open_regular_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    nonblocking(&mut options);
    let file = options.open(path)?;
    ensure_regular_file(&file, path)?;
    Ok(file)
}

/// Open `path` for appending (creating it owner-only, `0600` on
/// Unix, when missing), refusing non-regular files fast. The
/// metadata pre-check gives an honest error for a planted FIFO;
/// `O_NONBLOCK` plus the post-open `fstat` cover a swap between
/// the check and the open (a FIFO swapped in fails the open with
/// `ENXIO` instead of blocking for a reader).
pub fn open_private_regular_file_append(path: &Path) -> io::Result<File> {
    if let Ok(metadata) = std::fs::metadata(path) {
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{} is not a regular file", path.display()),
            ));
        }
    }
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    nonblocking(&mut options);
    let file = options.open(path)?;
    ensure_regular_file(&file, path)?;
    Ok(file)
}
