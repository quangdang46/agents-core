//! `AGENTS_CORE_*` primary env names with `PASEO_*` compat
//! alias (de-Paseo rename): new name wins, old still works.

/// Read `AGENTS_CORE_<suffix>`, falling back to
/// `PASEO_<suffix>`.
pub fn var(suffix: &str) -> Option<String> {
    // Empty primary is unset, not a shadow over the legacy alias.
    std::env::var(format!("AGENTS_CORE_{suffix}"))
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var(format!("PASEO_{suffix}")).ok())
}

pub fn is_present(suffix: &str) -> bool {
    std::env::var_os(format!("AGENTS_CORE_{suffix}")).is_some()
        || std::env::var_os(format!("PASEO_{suffix}")).is_some()
}

/// Remove both spellings (secret scrubbing).
pub fn remove(suffix: &str) {
    std::env::remove_var(format!("AGENTS_CORE_{suffix}"));
    std::env::remove_var(format!("PASEO_{suffix}"));
}

#[cfg(test)]
mod tests {
    #[test]
    fn new_name_wins_old_alias_works() {
        // Unique suffix: env is process-global, other tests
        // must not observe these.
        std::env::set_var("PASEO_ALIAS_TEST_XYZ", "old");
        assert_eq!(super::var("ALIAS_TEST_XYZ").as_deref(), Some("old"));
        std::env::set_var("AGENTS_CORE_ALIAS_TEST_XYZ", "new");
        assert_eq!(super::var("ALIAS_TEST_XYZ").as_deref(), Some("new"));
        super::remove("ALIAS_TEST_XYZ");
        assert_eq!(super::var("ALIAS_TEST_XYZ"), None);
    }
}
