//! Port of `packages/server/src/server/plugins/plugin-session-identity.ts`.

pub const PLUGIN_CLIENT_ID_PREFIX: &str = "plugin:";

/// `createPluginClientId`.
pub fn create_plugin_client_id(plugin_id: &str) -> String {
    format!("{PLUGIN_CLIENT_ID_PREFIX}{plugin_id}")
}

/// `isPluginClientId`.
pub fn is_plugin_client_id(client_id: &str) -> bool {
    client_id.starts_with(PLUGIN_CLIENT_ID_PREFIX)
}

/// `parsePluginClientId`: the plugin id, or `None` when the prefix is absent.
pub fn parse_plugin_client_id(client_id: &str) -> Option<String> {
    if is_plugin_client_id(client_id) {
        Some(client_id[PLUGIN_CLIENT_ID_PREFIX.len()..].to_string())
    } else {
        None
    }
}
