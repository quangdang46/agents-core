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

/// Like [`var`], but a present-but-non-UTF-8 value is an error
/// naming the variable instead of reading as unset. For secrets
/// (the daemon password) the `.ok()` reading is fail-open: a
/// non-UTF-8 `AGENTS_CORE_PASSWORD` silently became "no password
/// configured", weakening the non-loopback bind policy and
/// dropping password login without a word. Empty primary still
/// falls through to the legacy alias, matching [`var`]; a valid
/// primary means the legacy spelling is never read.
pub fn var_strict(suffix: &str) -> Result<Option<String>, String> {
    let primary = format!("AGENTS_CORE_{suffix}");
    match std::env::var(&primary) {
        Ok(value) if !value.is_empty() => return Ok(Some(value)),
        Ok(_) => {}
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(format!("{primary} is set but is not valid UTF-8"));
        }
        Err(std::env::VarError::NotPresent) => {}
    }
    let legacy = format!("PASEO_{suffix}");
    match std::env::var(&legacy) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(format!("{legacy} is set but is not valid UTF-8"))
        }
        Err(std::env::VarError::NotPresent) => Ok(None),
    }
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

    #[cfg(unix)]
    #[test]
    fn strict_non_utf8_is_error_not_unset() {
        use std::os::unix::ffi::OsStringExt;
        // Unique suffix, as above. A non-UTF-8 primary must not
        // fall through to the legacy alias or read as unset —
        // for the password that was fail-open.
        std::env::set_var("PASEO_STRICT_TEST_XYZ", "old");
        std::env::set_var(
            "AGENTS_CORE_STRICT_TEST_XYZ",
            std::ffi::OsString::from_vec(vec![0xff, 0xfe]),
        );
        let err = super::var_strict("STRICT_TEST_XYZ").unwrap_err();
        assert!(err.contains("AGENTS_CORE_STRICT_TEST_XYZ"), "{err}");
        // Empty primary still falls through; non-UTF-8 legacy
        // then errors naming the legacy spelling.
        std::env::set_var("AGENTS_CORE_STRICT_TEST_XYZ", "");
        assert_eq!(
            super::var_strict("STRICT_TEST_XYZ").unwrap().as_deref(),
            Some("old")
        );
        std::env::set_var(
            "PASEO_STRICT_TEST_XYZ",
            std::ffi::OsString::from_vec(vec![0xff]),
        );
        let err = super::var_strict("STRICT_TEST_XYZ").unwrap_err();
        assert!(err.contains("PASEO_STRICT_TEST_XYZ"), "{err}");
        super::remove("STRICT_TEST_XYZ");
        assert_eq!(super::var_strict("STRICT_TEST_XYZ").unwrap(), None);
    }
}
