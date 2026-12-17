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
    format!("prj_{}", &Uuid::new_v4().simple().to_string()[..16])
}

/// New random workspace id: `wks_<16 lowercase hex>`.
pub fn new_workspace_id() -> String {
    format!("wks_{}", &Uuid::new_v4().simple().to_string()[..16])
}

/// New random schedule id: 8 hex characters.
pub fn new_schedule_id() -> String {
    Uuid::new_v4().simple().to_string()[..8].to_string()
}

/// New daemon/server id: `srv_<base64url>`.
pub fn new_server_id() -> String {
    format!(
        "srv_{}",
        agents_text::base64_codec::base64url_encode(Uuid::new_v4().as_bytes())
    )
}

/// Derive the on-disk directory name for an agent's `cwd`.
///
/// Delegates to the contract-tested kernel port
/// (`agents-fs::project_dir_name`, win32 root rules on every
/// platform so persisted directories are stable across hosts). The
/// previous core copy diverged for Windows/UNC cwds
/// (`C--work-app` vs kernel `C-work-app`); the registry migrates
/// legacy-named record files on load.
pub fn project_dir_name_from_cwd(cwd: &str) -> String {
    agents_fs::project_dir_name::project_dir_name_from_cwd(cwd)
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
        assert_eq!(project_dir_name_from_cwd("C:\\work\\app"), "C-work-app");
        assert_eq!(project_dir_name_from_cwd("C:/work/app"), "C-work-app");
        assert_eq!(
            project_dir_name_from_cwd(r"\\server\share\app"),
            "server-share-app"
        );
    }
}

/// Pick a schedule id not already taken, retrying collisions
/// (8 hex = 32 bits; birthday collisions are reachable) up to
/// 16 attempts. `None` when every candidate collided.
pub fn fresh_schedule_id(
    mut taken: impl FnMut(&str) -> bool,
    mut gen: impl FnMut() -> String,
) -> Option<String> {
    (0..16).map(|_| gen()).find(|id| !taken(id))
}

#[cfg(test)]
mod schedule_id_tests {
    use super::fresh_schedule_id;

    #[test]
    fn collision_retries_then_succeeds() {
        let mut ids = ["taken000", "taken000", "fresh001"].into_iter();
        let picked = fresh_schedule_id(|id| id == "taken000", || ids.next().unwrap().to_string());
        assert_eq!(picked.as_deref(), Some("fresh001"));
    }

    #[test]
    fn persistent_collision_is_bounded() {
        let mut calls = 0;
        let picked = fresh_schedule_id(
            |_| true,
            || {
                calls += 1;
                "taken000".to_string()
            },
        );
        assert_eq!(picked, None);
        assert_eq!(calls, 16);
    }
}
