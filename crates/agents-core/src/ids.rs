//! Identifier generation and path derivation.
//!
//! Ports the identity rules from `docs/data-model.md` and
//! `packages/server/src/server/agent/agent-storage.ts`:
//! agent ids are UUIDs, project ids are `prj_<16 hex>`, workspace ids are
//! `wks_<hex>`, and the on-disk agent directory is derived from the agent's
//! `cwd` (never from the workspace id).

use uuid::Uuid;

/// New random agent id (UUID v4).
pub fn new_agent_id() -> String {
    Uuid::new_v4().to_string()
}

/// New random project id: `prj_<16 lowercase hex>`.
pub fn new_project_id() -> String {
    format!(
        "prj_{}",
        Uuid::new_v4().simple().to_string()[..16].to_string()
    )
}

/// New random workspace id: `wks_<16 lowercase hex>`.
pub fn new_workspace_id() -> String {
    format!(
        "wks_{}",
        Uuid::new_v4().simple().to_string()[..16].to_string()
    )
}

/// New random schedule id: 8 hex characters.
pub fn new_schedule_id() -> String {
    Uuid::new_v4().simple().to_string()[..8].to_string()
}

/// New daemon/server id: `srv_<base64url>`.
pub fn new_server_id() -> String {
    use std::fmt::Write as _;
    let uuid = Uuid::new_v4();
    let bytes = uuid.as_bytes();
    let mut out = String::from("srv_");
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut acc: u32 = 0;
    let mut nbits = 0;
    for &b in bytes {
        acc = (acc << 8) | b as u32;
        nbits += 8;
        while nbits >= 6 {
            nbits -= 6;
            let _ = write!(out, "{}", ALPHABET[((acc >> nbits) & 63) as usize] as char);
        }
    }
    if nbits > 0 {
        let _ = write!(
            out,
            "{}",
            ALPHABET[((acc << (6 - nbits)) & 63) as usize] as char
        );
    }
    out
}

/// Derive the on-disk directory name for an agent's `cwd`.
///
/// Mirrors `projectDirNameFromCwd` (ported in Rust at
/// `crates/paseo-core-protocol/src/project_dir_name.rs`): the filesystem
/// root is stripped, path separators become `-`, and a Windows drive letter
/// becomes a `C-` style prefix.
pub fn project_dir_name_from_cwd(cwd: &str) -> String {
    let mut s = cwd.replace('\\', "/");
    // Windows drive letter, e.g. `C:/work/x` -> `C-/work/x`.
    if s.len() >= 2 && s.as_bytes()[1] == b':' && s.as_bytes()[0].is_ascii_alphabetic() {
        let drive = s.as_bytes()[0] as char;
        s = format!("{}-{}", drive, &s[2..]);
    }
    // UNC root `//server/share/...` -> `server-share-...`.
    while let Some(stripped) = s.strip_prefix('/') {
        s = stripped.to_string();
    }
    let name = s.replace('/', "-");
    if name.is_empty() {
        "root".to_string()
    } else {
        name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_have_expected_prefixes() {
        assert!(new_project_id().starts_with("prj_"));
        assert!(new_workspace_id().starts_with("wks_"));
        assert_eq!(new_schedule_id().len(), 8);
        assert!(new_server_id().starts_with("srv_"));
        assert_eq!(new_agent_id().len(), 36);
    }

    #[test]
    fn project_dir_name_unix() {
        assert_eq!(
            project_dir_name_from_cwd("/home/angel/work/app"),
            "home-angel-work-app"
        );
        assert_eq!(project_dir_name_from_cwd("/"), "root");
    }

    #[test]
    fn project_dir_name_windows() {
        assert_eq!(project_dir_name_from_cwd("C:\\work\\app"), "C--work-app");
        assert_eq!(project_dir_name_from_cwd("C:/work/app"), "C--work-app");
    }
}
