//! Configuration for the headless core.
//!
//! Mirrors `PaseoCoreConfig` (`packages/core/src/index.ts`) and the persisted
//! daemon config shape in `docs/data-model.md` §2 (`$HOME/config.json`).
//! All fields are optional with sensible defaults, except `home`.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;

/// Runtime configuration for [`crate::AgentsCore`].
///
/// This is the Rust equivalent of `PaseoCoreConfig`. Only `home`
/// and `append_system_prompt` have an effect. The remaining
/// fields are deprecated no-ops kept for source compatibility
/// with the TS facade: nothing in the core reads them, and
/// setting them changes nothing — provider overrides come from
/// `agents.providers` in `config.json` (registered through the
/// provider registry), the daemon listener from
/// `daemon.listen`/CLI flags, and there are no feature gates
/// for connected hosts, hub, tunnels, GitHub/forge, or
/// terminals to toggle. They are not removed so existing
/// embedder code keeps compiling.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoreConfig {
    /// Home directory used for persisted state (`agents/`, `projects/`,
    /// `schedules/`, `config.json`, `paseo.db` in the TS daemon).
    pub home: PathBuf,
    /// Deprecated no-op: embedded mode does not bind a public
    /// listener; the daemon bind is `daemon.listen`/CLI flags.
    #[deprecated(
        note = "no-op: nothing reads CoreConfig::listen; use daemon.listen / daemon CLI flags"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen: Option<String>,
    /// Deprecated no-op: provider launch overrides come from
    /// `agents.providers` in `config.json`, registered through
    /// the provider registry; this map is never read.
    #[deprecated(
        note = "no-op: nothing reads CoreConfig::providers; use agents.providers in config.json"
    )]
    #[serde(default)]
    pub providers: HashMap<String, ProviderOverride>,
    /// Deprecated no-op: there is no connected-hosts feature
    /// gate; this flag is never read.
    #[deprecated(note = "no-op: nothing reads CoreConfig::connected_hosts_enabled")]
    #[serde(default = "default_true")]
    pub connected_hosts_enabled: bool,
    /// Deprecated no-op: there is no hub feature gate; this
    /// flag is never read.
    #[deprecated(note = "no-op: nothing reads CoreConfig::hub_enabled")]
    #[serde(default = "default_true")]
    pub hub_enabled: bool,
    /// Deprecated no-op: there is no tunnels feature gate; this
    /// flag is never read.
    #[deprecated(note = "no-op: nothing reads CoreConfig::tunnels_enabled")]
    #[serde(default = "default_true")]
    pub tunnels_enabled: bool,
    /// Deprecated no-op: there is no GitHub/forge feature
    /// gate; this flag is never read.
    #[deprecated(note = "no-op: nothing reads CoreConfig::github_enabled")]
    #[serde(default = "default_true")]
    pub github_enabled: bool,
    /// Deprecated no-op: there is no terminal-subsystem
    /// feature gate; this flag is never read.
    #[deprecated(note = "no-op: nothing reads CoreConfig::terminals_enabled")]
    #[serde(default = "default_true")]
    pub terminals_enabled: bool,
    /// Text composed into every session system prompt.
    /// Drivers without `supports_system_prompt` reject
    /// agent/session creation while it is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub append_system_prompt: Option<String>,
}

fn default_true() -> bool {
    true
}

impl CoreConfig {
    /// Canonical home resolution for every binary: `--home`,
    /// else `$AGENTS_CORE_HOME`, else legacy `$PASEO_HOME`,
    /// else `~/.agents-core`. One implementation so the
    /// daemon, CLI, and MCP server cannot drift (Docker sets
    /// `AGENTS_CORE_HOME=/data`). Infallible fallback for
    /// embedders (`Default`): a blank/tilde env value never
    /// becomes a literal `~`/cwd home here either; binaries
    /// use [`Self::resolve_home_arg`], which reports it.
    pub fn default_home() -> PathBuf {
        // `var_os`, not `var`: a home path need not be UTF-8,
        // and reading a non-UTF-8 `AGENTS_CORE_HOME`/`HOME` as
        // unset silently relocated all state to the fallback
        // home (or the cwd). Paths stay `PathBuf` end to end.
        resolve_home_from_env(
            None,
            std::env::var_os("AGENTS_CORE_HOME"),
            std::env::var_os("PASEO_HOME"),
            std::env::var_os("HOME"),
        )
        .unwrap_or_else(|_| home_from_env(None, std::env::var_os("HOME")))
    }

    /// Resolve the home for every binary from the `--home`
    /// flag (explicit value wins) or the environment. An
    /// empty/whitespace explicit value is a usage error,
    /// never a relative home in the current directory:
    /// `--home ""` from a script otherwise scatters state
    /// into the cwd and bypasses daemon-home detection. A
    /// quoted `~/...` is the same class of typo — no shell
    /// expanded it, and creating a literal `~` directory is
    /// never what was meant, from the flag or either env
    /// spelling. Env parity: a blank `AGENTS_CORE_HOME`
    /// does not shadow a usable legacy `PASEO_HOME` (the
    /// alias rule), but with no legacy home to fall back to
    /// it is the same usage error in every binary, not a
    /// silent default in one and an error in another. A
    /// blank legacy value alone is simply unset.
    pub fn resolve_home_arg(home: Option<PathBuf>) -> Result<PathBuf, String> {
        resolve_home_from_env(
            home,
            std::env::var_os("AGENTS_CORE_HOME"),
            std::env::var_os("PASEO_HOME"),
            std::env::var_os("HOME"),
        )
    }

    #[allow(deprecated)] // constructs the deprecated no-op fields at their defaults
    pub fn new(home: impl Into<PathBuf>) -> Self {
        CoreConfig {
            home: home.into(),
            listen: None,
            providers: HashMap::new(),
            connected_hosts_enabled: true,
            hub_enabled: true,
            tunnels_enabled: true,
            github_enabled: true,
            terminals_enabled: true,
            append_system_prompt: None,
        }
    }
}

impl Default for CoreConfig {
    fn default() -> Self {
        CoreConfig::new(CoreConfig::default_home())
    }
}

/// Ensure the core home directory exists, mode 0700 on Unix
/// (it holds prompts, config, credentials-adjacent state). An
/// existing home with group/other access is tightened to 0700:
/// a loose home (created by an older build, a tarball extract,
/// a shared volume) exposes every 0600 file's existence and
/// any file a writer forgot to tighten. Only the leaf is
/// tightened, never pre-existing parent chains; a symlinked
/// leaf is refused. The implementation is
/// [`agents_fs::ensure_private_dir`], shared with every home
/// subdirectory.
pub fn ensure_core_home(home: &std::path::Path) -> std::io::Result<()> {
    agents_fs::ensure_private_dir(home)
}

/// Byte view of an env/path value for the blank/tilde checks.
/// Unix paths are bytes; on other platforms a non-UTF-8 value
/// simply has no byte view and is neither blank nor tilde
/// (it is still carried through as a `PathBuf` untouched).
#[cfg(unix)]
fn os_bytes(value: &OsStr) -> &[u8] {
    use std::os::unix::ffi::OsStrExt;
    value.as_bytes()
}

#[cfg(not(unix))]
fn os_bytes(value: &OsStr) -> &[u8] {
    value.to_str().map(str::as_bytes).unwrap_or(&[])
}

fn is_blank_home(value: &OsStr) -> bool {
    // ASCII-whitespace-only, matching the old `trim().is_empty()`
    // for every value a shell script plausibly produces; a
    // non-UTF-8 value is never blank.
    let bytes = os_bytes(value);
    value.is_empty() || (!bytes.is_empty() && bytes.iter().all(|b| b.is_ascii_whitespace()))
}

fn is_tilde_home(value: &OsStr) -> bool {
    let bytes = os_bytes(value);
    bytes == b"~" || bytes.starts_with(b"~/") || bytes.starts_with(b"~\\")
}

fn check_home_value(source: &str, value: OsString) -> Result<PathBuf, String> {
    if is_blank_home(&value) {
        return Err(format!(
            "{source} must not be empty; omit it for the default ~/.agents-core"
        ));
    }
    if is_tilde_home(&value) {
        return Err(format!(
            "{source} {:?} is not expanded by agents; \
             pass an absolute path or omit it for ~/.agents-core",
            value.to_string_lossy()
        ));
    }
    Ok(PathBuf::from(value))
}

/// Pure home resolution (env values as parameters so tests do
/// not mutate process env): explicit `--home` wins, then a
/// non-blank `AGENTS_CORE_HOME`, then a non-blank legacy
/// `PASEO_HOME`, then `~/.agents-core`. A blank primary with
/// no usable legacy value is an error (see
/// [`CoreConfig::resolve_home_arg`]); a blank legacy value
/// alone is unset. Tilde values error from every source.
/// Values are `OsString`/`PathBuf` throughout: a non-UTF-8
/// home is a valid path and must be honored byte-for-byte,
/// never read as unset.
fn resolve_home_from_env(
    explicit: Option<PathBuf>,
    primary: Option<OsString>,
    legacy: Option<OsString>,
    home: Option<OsString>,
) -> Result<PathBuf, String> {
    if let Some(home) = explicit {
        // Keep the historical flag wording: scripts and tests
        // branch on `--home` appearing in the message.
        if is_blank_home(home.as_os_str()) {
            return Err("--home must not be empty (check AGENTS_CORE_HOME); \
                 omit it for the default ~/.agents-core"
                .to_string());
        }
        if is_tilde_home(home.as_os_str()) {
            return Err(format!(
                "--home {:?} is not expanded by agents; \
                 pass an absolute path or omit --home for ~/.agents-core",
                home.to_string_lossy()
            ));
        }
        return Ok(home);
    }
    let legacy = legacy.filter(|v| !is_blank_home(v));
    match primary {
        Some(value) if !is_blank_home(&value) => check_home_value("AGENTS_CORE_HOME", value),
        Some(_) => match legacy {
            // Blank primary does not shadow the legacy alias.
            Some(value) => check_home_value("PASEO_HOME", value),
            None => Err(
                "AGENTS_CORE_HOME must not be empty; unset it or set PASEO_HOME, \
                 or omit both for the default ~/.agents-core"
                    .to_string(),
            ),
        },
        None => match legacy {
            Some(value) => check_home_value("PASEO_HOME", value),
            None => Ok(home_from_env(None, home)),
        },
    }
}

/// Pure home resolution (env values as parameters so tests do
/// not mutate process env).
fn home_from_env(agents_core_home: Option<OsString>, home: Option<OsString>) -> PathBuf {
    if let Some(dir) = agents_core_home.filter(|v| !is_blank_home(v) && !is_tilde_home(v)) {
        return PathBuf::from(dir);
    }
    match home.filter(|v| !v.is_empty()) {
        Some(home) => PathBuf::from(home).join(".agents-core"),
        None => PathBuf::from(".agents-core"),
    }
}

#[cfg(test)]
mod home_tests {
    use super::{ensure_core_home, home_from_env, resolve_home_from_env, CoreConfig, OsString};
    use std::path::PathBuf;

    #[test]
    fn agents_core_home_wins_over_home() {
        assert_eq!(
            home_from_env(Some("/data".into()), Some("/home/u".into())),
            PathBuf::from("/data")
        );
        assert_eq!(
            home_from_env(None, Some("/home/u".into())),
            PathBuf::from("/home/u/.agents-core")
        );
        assert_eq!(home_from_env(None, None), PathBuf::from(".agents-core"));
        assert_eq!(
            home_from_env(Some(OsString::new()), Some("/home/u".into())),
            PathBuf::from("/home/u/.agents-core")
        );
    }

    #[test]
    fn home_arg_empty_or_tilde_is_usage_error_not_cwd_state() {
        for bad in ["", "   ", "~", "~/agents", "~\\agents"] {
            assert!(
                CoreConfig::resolve_home_arg(Some(PathBuf::from(bad))).is_err(),
                "{bad:?}"
            );
        }
        assert_eq!(
            CoreConfig::resolve_home_arg(Some(PathBuf::from("/tmp/x"))).unwrap(),
            PathBuf::from("/tmp/x")
        );
        assert_eq!(
            CoreConfig::resolve_home_arg(Some(PathBuf::from("relative-home"))).unwrap(),
            PathBuf::from("relative-home")
        );
    }

    #[test]
    fn env_home_parity_empty_legacy_and_tilde() {
        let resolve = |primary: Option<&str>, legacy: Option<&str>| {
            resolve_home_from_env(
                None,
                primary.map(OsString::from),
                legacy.map(OsString::from),
                Some("/home/u".into()),
            )
        };
        // Primary wins; legacy is the fallback; neither is the
        // default under $HOME.
        assert_eq!(
            resolve(Some("/data"), Some("/legacy")).unwrap(),
            PathBuf::from("/data")
        );
        assert_eq!(
            resolve(None, Some("/legacy")).unwrap(),
            PathBuf::from("/legacy")
        );
        assert_eq!(
            resolve(None, None).unwrap(),
            PathBuf::from("/home/u/.agents-core")
        );
        // Blank primary does not shadow a usable legacy home,
        // in either spelling of blank.
        for blank in ["", "   "] {
            assert_eq!(
                resolve(Some(blank), Some("/legacy")).unwrap(),
                PathBuf::from("/legacy"),
                "{blank:?}"
            );
            // ...but with no legacy home it is an error naming
            // the primary, never a silent default.
            let err = resolve(Some(blank), None).unwrap_err();
            assert!(err.contains("AGENTS_CORE_HOME"), "{err}");
            assert!(resolve(Some(blank), Some("")).is_err());
        }
        // Blank legacy alone is unset.
        assert_eq!(
            resolve(None, Some("  ")).unwrap(),
            PathBuf::from("/home/u/.agents-core")
        );
        // Tilde from either env spelling errors naming that
        // variable; no literal `~` home is ever produced.
        for (primary, legacy, name) in [
            (Some("~/agents"), None, "AGENTS_CORE_HOME"),
            (Some("~"), Some("/legacy"), "AGENTS_CORE_HOME"),
            (None, Some("~/agents"), "PASEO_HOME"),
            (Some(""), Some("~/agents"), "PASEO_HOME"),
        ] {
            let err = resolve(primary, legacy).unwrap_err();
            assert!(err.contains(name), "{err}");
            assert!(err.contains("not expanded"), "{err}");
        }
        // Explicit --home still wins over both env spellings.
        assert_eq!(
            resolve_home_from_env(
                Some(PathBuf::from("/explicit")),
                Some("".into()),
                Some("~/agents".into()),
                None,
            )
            .unwrap(),
            PathBuf::from("/explicit")
        );
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_home_is_honored_not_read_as_unset() {
        use std::os::unix::ffi::OsStringExt;
        let raw = OsString::from_vec(vec![b'/', b'h', 0xff, b'/', b'x']);
        // Primary, legacy, $HOME, and explicit --home all carry
        // the bytes through as a PathBuf.
        assert_eq!(
            resolve_home_from_env(None, Some(raw.clone()), None, None).unwrap(),
            PathBuf::from(&raw)
        );
        assert_eq!(
            resolve_home_from_env(None, None, Some(raw.clone()), None).unwrap(),
            PathBuf::from(&raw)
        );
        assert_eq!(
            resolve_home_from_env(None, None, None, Some(raw.clone())).unwrap(),
            PathBuf::from(&raw).join(".agents-core")
        );
        assert_eq!(
            CoreConfig::resolve_home_arg(Some(PathBuf::from(&raw))).unwrap(),
            PathBuf::from(&raw)
        );
        assert_eq!(home_from_env(Some(raw.clone()), None), PathBuf::from(&raw));
    }

    #[cfg(unix)]
    #[test]
    fn new_home_is_0700_existing_loose_home_tightened() {
        use std::os::unix::fs::PermissionsExt;
        let base = std::env::temp_dir().join(format!("ensure-home-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let home = base.join("nested").join(".agents-core");
        ensure_core_home(&home).unwrap();
        let mode = std::fs::metadata(&home).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        // Existing loose home is tightened to 0700.
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_core_home(&home).unwrap();
        let mode = std::fs::metadata(&home).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_home_leaf_is_refused_and_target_untouched() {
        use std::os::unix::fs::PermissionsExt;
        let base = std::env::temp_dir().join(format!("ensure-home-link-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let target = base.join("shared");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o755)).unwrap();
        let home = base.join(".agents-core");
        std::os::unix::fs::symlink(&target, &home).unwrap();
        let err = ensure_core_home(&home).unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        // The target was neither followed nor tightened.
        let mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o755);
        // A dangling symlink leaf is refused too, not created through.
        let dangling = base.join("dangling");
        std::os::unix::fs::symlink(base.join("missing"), &dangling).unwrap();
        assert!(ensure_core_home(&dangling).is_err());
        assert!(!base.join("missing").exists());
        let _ = std::fs::remove_dir_all(&base);
    }
}

/// Per-provider launch override, keyed by provider id in `config.json`
/// (`agents.providers`). Mirrors `ProviderOverrideSchema` in the TS daemon.
/// Custom provider ids must declare `extends` (a built-in id or `"acp"`)
/// and a `label`.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderOverride {
    /// Built-in provider this custom provider extends, or `"acp"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extends: Option<String>,
    /// Display label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Short description shown in provider listings/catalogs
    /// (docs/custom-providers.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Sort order in provider listings: providers with an
    /// explicit order list first, ascending; unordered providers
    /// follow alphabetically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<f64>,
    /// Command used to launch the provider binary. Docs write
    /// it as an argv array (`["my-agent", "acp"]`); a bare
    /// string is also accepted. Normalized to binary + args.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<ProviderCommand>,
    /// Extra args for the provider command.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    /// Extra environment for the provider process.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
    /// Names of daemon-environment variables to pass through to
    /// this provider's child process only (`envPassThrough`).
    /// Secret-looking names (`*_API_KEY`, `*_TOKEN`, ...) are
    /// stripped from provider children by default; declaring a
    /// name here is the operator opting that one variable into
    /// this one provider, so the secret itself never has to be
    /// written into config.json. Daemon secrets
    /// (`SECRET_ENV_KEYS`: daemon password, forge tokens) are
    /// refused even when declared.
    #[serde(
        default,
        rename = "envPassThrough",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub env_pass_through: Vec<String>,
    /// `enabled: false` hides the provider (custom or built-in
    /// override) from the registry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Models this provider offers, in display order. Each entry
    /// is a bare id or an object (`{id, label, isDefault}`) as
    /// docs/custom-providers.md writes them; an object entry
    /// previously failed the whole config deserialize and the
    /// load paths silently fell back to defaults (audit loop 8).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ProviderModel>,
    /// Static additions merged over discovered/`models` entries:
    /// same id updates in place, new id appends
    /// (docs/custom-providers.md `additionalModels`).
    #[serde(
        default,
        rename = "additionalModels",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub additional_models: Vec<ProviderModel>,
    /// Agents-tool policy for this provider (see `tools` module).
    /// Wire key stays `paseoTools` until the alias unit.
    #[serde(
        default,
        rename = "agentsTools",
        alias = "paseoTools",
        skip_serializing_if = "Option::is_none"
    )]
    pub agents_tools: Option<ToolPolicyConfig>,
    /// Tool names to disable for this provider (docs examples
    /// write it top-level, e.g. `["WebSearch"]` for third-party
    /// Claude endpoints). Folded into the provider option
    /// defaults as `disallowedTools`; an explicit
    /// `options.disallowedTools` wins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disallowed_tools: Vec<String>,
    /// Provider-specific options (`options.supportsMcpServers`,
    /// `options.clientCapabilities`, ...; docs/custom-providers.md).
    /// Preserved verbatim; known keys are read by the core.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<serde_json::Map<String, serde_json::Value>>,
    /// Unknown fields preserved through load/save.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl std::fmt::Debug for ProviderOverride {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // env values routinely hold API keys; options/extra can
        // too. Show key names only.
        let mut env_keys: Vec<&String> = self.env.keys().collect();
        env_keys.sort();
        f.debug_struct("ProviderOverride")
            .field("extends", &self.extends)
            .field("label", &self.label)
            .field("enabled", &self.enabled)
            .field("env_keys", &env_keys)
            .field("env_pass_through", &self.env_pass_through)
            .finish_non_exhaustive()
    }
}

/// One configured model: bare id or object form.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ProviderModel {
    Id(String),
    Detailed(ProviderModelDetailed),
}

/// Object form of a configured model
/// (docs/custom-providers.md "Model definition"). Unknown fields
/// are preserved through load/save in `extra`, like
/// [`ProviderOverride`], instead of being silently dropped.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderModelDetailed {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_default: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub thinking_options: Vec<ProviderThinkingOption>,
    /// Unknown fields preserved through load/save.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// One `thinkingOptions` entry on a configured model.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderThinkingOption {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_default: Option<bool>,
    /// Unknown fields preserved through load/save.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl ProviderModel {
    pub fn id(&self) -> &str {
        match self {
            ProviderModel::Id(id) => id,
            ProviderModel::Detailed(detailed) => &detailed.id,
        }
    }
    pub fn label(&self) -> &str {
        match self {
            ProviderModel::Id(id) => id,
            ProviderModel::Detailed(detailed) => detailed.label.as_deref().unwrap_or(&detailed.id),
        }
    }
    pub fn description(&self) -> Option<&str> {
        match self {
            ProviderModel::Id(_) => None,
            ProviderModel::Detailed(detailed) => detailed.description.as_deref(),
        }
    }
    pub fn is_default(&self) -> Option<bool> {
        match self {
            ProviderModel::Id(_) => None,
            ProviderModel::Detailed(detailed) => detailed.is_default,
        }
    }
    /// Catalog `thinkingOptions` for this model (`None` when the
    /// config declares none); a missing option label falls back
    /// to its id, like the model label.
    pub fn thinking_options(&self) -> Option<Vec<crate::agent::AgentSelectOption>> {
        let ProviderModel::Detailed(detailed) = self else {
            return None;
        };
        if detailed.thinking_options.is_empty() {
            return None;
        }
        Some(
            detailed
                .thinking_options
                .iter()
                .map(|option| crate::agent::AgentSelectOption {
                    id: option.id.clone(),
                    label: option.label.clone().unwrap_or_else(|| option.id.clone()),
                    description: option.description.clone(),
                    is_default: option.is_default.unwrap_or(false),
                })
                .collect(),
        )
    }
    /// Catalog `defaultThinkingOptionId`: the first thinking
    /// option marked `isDefault`.
    pub fn default_thinking_option_id(&self) -> Option<String> {
        let ProviderModel::Detailed(detailed) = self else {
            return None;
        };
        detailed
            .thinking_options
            .iter()
            .find(|option| option.is_default == Some(true))
            .map(|option| option.id.clone())
    }
}

impl From<&str> for ProviderModel {
    fn from(id: &str) -> Self {
        ProviderModel::Id(id.to_string())
    }
}

/// `command` as written in config: string or argv array.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ProviderCommand {
    Single(String),
    Argv(Vec<String>),
}

impl ProviderCommand {
    /// The launch binary, or `None` for an empty command
    /// (`""`, `[]`, `[""]`, whitespace only) — an empty command
    /// is a config error the registry reports, never a binary
    /// named "" that silently reads as unavailable.
    pub fn binary(&self) -> Option<&str> {
        let binary = match self {
            ProviderCommand::Single(s) => Some(s.as_str()),
            ProviderCommand::Argv(argv) => argv.first().map(String::as_str),
        };
        binary.filter(|binary| !binary.trim().is_empty())
    }

    /// True when `command` was written but carries no binary.
    pub fn is_empty(&self) -> bool {
        self.binary().is_none()
    }

    pub fn args(&self) -> Vec<String> {
        match self {
            ProviderCommand::Single(_) => Vec::new(),
            ProviderCommand::Argv(argv) => argv.iter().skip(1).cloned().collect(),
        }
    }
}

/// Known `agents.providers.<id>` keys (docs/custom-providers.md),
/// including the legacy `paseoTools` alias.
pub const PROVIDER_OVERRIDE_KEYS: &[&str] = &[
    "extends",
    "label",
    "description",
    "order",
    "command",
    "args",
    "env",
    "envPassThrough",
    "enabled",
    "models",
    "additionalModels",
    "agentsTools",
    "paseoTools",
    "disallowedTools",
    "options",
];

/// Whether one `agents.providers.<id>` field (segments after
/// the provider id) has no consumer for the resolved base
/// driver, so storing it can never take effect — not live,
/// not after a restart, not after a registry rebuild
/// (docs/custom-providers.md, docs/data-model.md):
///
/// - `mock` is in-process: it spawns nothing and its catalog
///   is fixed, so launch fields (`command`/`args`/`env`/
///   `envPassThrough`) and catalog fields (`models`/
///   `additionalModels`) are inert.
/// - `muse` is catalog-only (MSP library-only, never spawned
///   by the registry), so its launch fields are inert; its
///   `models`/`additionalModels` do reach the catalog.
/// - `options.rpcTimeoutMs` is read only by the Pi driver;
///   on every other base it is inert.
/// - `options.clientCapabilities` has no consumer on any
///   base (forward-compatibility storage only).
///
/// Other inert-looking fields are not listed here because a
/// validator is their consumer: e.g. `disallowedTools` or a
/// non-`null` `options` record on a base that consumes no
/// options rejects agent creation key-specific instead of
/// being silently dropped.
pub fn provider_override_field_no_consumer(base: &str, field: &[&str]) -> bool {
    match field {
        ["options", "clientCapabilities", ..] => true,
        ["options", "rpcTimeoutMs", ..] => base != "pi",
        ["command" | "args" | "env" | "envPassThrough", ..] => {
            matches!(base, "mock" | "muse")
        }
        ["models" | "additionalModels", ..] => base == "mock",
        _ => false,
    }
}

/// The no-consumer fields actually set on one override entry,
/// for the registry diagnostic that refuses to register the
/// entry as written instead of silently ignoring them.
/// `options.clientCapabilities` is excluded: it is documented
/// forward-compatibility storage (classified
/// stored-no-consumer, never a registration error). A Pi
/// `options.rpcTimeoutMs` that is not a positive integer is
/// included: the driver would silently keep its default.
/// Likewise an `options.supportsMcpServers` that is not a
/// boolean (`"false"`, `0`, …): the opt-out read would
/// silently treat it as supported and inject MCP servers
/// the operator meant to disable. `null` means unset for
/// both keys and passes.
pub fn provider_override_no_consumer_fields(
    id: &str,
    over: &ProviderOverride,
) -> Vec<&'static str> {
    let base = over.extends.as_deref().unwrap_or(id);
    let mut fields = Vec::new();
    let mut check = |present: bool, name: &'static str, segments: &[&str]| {
        if present && provider_override_field_no_consumer(base, segments) {
            fields.push(name);
        }
    };
    check(over.command.is_some(), "command", &["command"]);
    check(!over.args.is_empty(), "args", &["args"]);
    check(!over.env.is_empty(), "env", &["env"]);
    check(
        !over.env_pass_through.is_empty(),
        "envPassThrough",
        &["envPassThrough"],
    );
    check(!over.models.is_empty(), "models", &["models"]);
    check(
        !over.additional_models.is_empty(),
        "additionalModels",
        &["additionalModels"],
    );
    if let Some(value) = over
        .options
        .as_ref()
        .and_then(|options| options.get("rpcTimeoutMs"))
        .filter(|value| !value.is_null())
    {
        if base != "pi" {
            fields.push("options.rpcTimeoutMs");
        } else if !value.as_u64().is_some_and(|ms| ms > 0) {
            fields.push("options.rpcTimeoutMs (must be a positive integer)");
        }
    }
    if let Some(value) = over
        .options
        .as_ref()
        .and_then(|options| options.get("supportsMcpServers"))
        .filter(|value| !value.is_null())
    {
        if !value.is_boolean() {
            fields.push("options.supportsMcpServers (must be a boolean)");
        }
    }
    fields
}

/// Known keys of one detailed model / thinking-option object.
const PROVIDER_MODEL_KEYS: &[&str] =
    &["id", "label", "description", "isDefault", "thinkingOptions"];

/// Cap on reported typo keys: diagnostics join these into
/// logs/errors, and a planted config can carry thousands.
const MAX_TYPO_KEYS: usize = 32;

fn normalize_config_key(key: &str) -> String {
    key.chars()
        .filter(|c| *c != '_' && *c != '-')
        .flat_map(char::to_lowercase)
        .collect()
}

fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.iter().enumerate() {
        let mut cur = vec![i + 1];
        for (j, cb) in b.iter().enumerate() {
            cur.push(
                (prev[j] + usize::from(ca != cb))
                    .min(prev[j + 1] + 1)
                    .min(cur[j] + 1),
            );
        }
        prev = cur;
    }
    prev[b.len()]
}

/// The known key `key` most likely meant, when `key` is not
/// itself known but is a near miss of one: same letters ignoring
/// case/`_`/`-` (`env_pass_through`, `envPassthrough`), or edit
/// distance <= 2 (`extend`, `comand`, `enable`, `modles`).
/// Unknown keys that are not near misses return `None`: they
/// are preserved for forward compatibility, never an error.
pub fn near_miss_config_key<'a>(key: &str, known: &[&'a str]) -> Option<&'a str> {
    if known.contains(&key) {
        return None;
    }
    // Length pre-check without allocating: a near miss's
    // normalized length is within edit distance 2 of some
    // candidate, so a key with far more significant chars
    // (config keys can be MiB-sized) cannot match and must
    // not pay normalize + edit-distance over its full length.
    let max_candidate = known
        .iter()
        .map(|c| c.chars().filter(|ch| *ch != '_' && *ch != '-').count())
        .max()
        .unwrap_or(0);
    let significant = key.chars().filter(|c| *c != '_' && *c != '-').count();
    if significant > max_candidate + 2 {
        return None;
    }
    // Separator padding (`enabled` + MiB of `_`) passes the
    // significant-char check but is not a plausible typo:
    // bound the written length too, so typo_keys never clones
    // or echoes a frame-sized key.
    let max_written = known.iter().map(|c| c.len()).max().unwrap_or(0) + 8;
    if key.len() > max_written {
        return None;
    }
    let normalized = normalize_config_key(key);
    known
        .iter()
        .filter_map(|candidate| {
            let candidate_normalized = normalize_config_key(candidate);
            if normalized == candidate_normalized {
                return Some((0, *candidate));
            }
            let distance = edit_distance(&normalized, &candidate_normalized);
            (distance <= 2).then_some((distance, *candidate))
        })
        .min_by_key(|(distance, _)| *distance)
        .map(|(_, candidate)| candidate)
}

impl ProviderOverride {
    /// Near-miss unknown keys in this entry, as
    /// `(written, suggested)` pairs in written order: top-level
    /// keys against [`PROVIDER_OVERRIDE_KEYS`], detailed-model
    /// keys (prefixed `models[].` / `additionalModels[].`)
    /// against the model shape. A typo'd key is silently
    /// preserved in `extra` and otherwise ignored — `extend`
    /// registers nothing useful, `enable: false` leaves the
    /// provider enabled — so the registry reports these as a
    /// diagnostic instead of registering the entry as written.
    pub fn typo_keys(&self) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = self
            .extra
            .keys()
            .filter_map(|key| {
                near_miss_config_key(key, PROVIDER_OVERRIDE_KEYS)
                    .map(|suggested| (key.clone(), suggested.to_string()))
            })
            .take(MAX_TYPO_KEYS)
            .collect();
        for (field, models) in [
            ("models", &self.models),
            ("additionalModels", &self.additional_models),
        ] {
            for model in models {
                let ProviderModel::Detailed(detailed) = model else {
                    continue;
                };
                for key in detailed.extra.keys() {
                    if out.len() >= MAX_TYPO_KEYS {
                        return out;
                    }
                    if let Some(suggested) = near_miss_config_key(key, PROVIDER_MODEL_KEYS) {
                        out.push((format!("{field}[].{key}"), suggested.to_string()));
                    }
                }
                for option in &detailed.thinking_options {
                    for key in option.extra.keys() {
                        if out.len() >= MAX_TYPO_KEYS {
                            return out;
                        }
                        if let Some(suggested) = near_miss_config_key(key, PROVIDER_MODEL_KEYS) {
                            out.push((
                                format!("{field}[].thinkingOptions[].{key}"),
                                suggested.to_string(),
                            ));
                        }
                    }
                }
            }
        }
        out
    }

    /// `options.supportsMcpServers: false` opts this provider out
    /// of injected MCP servers (some ACP adapters cannot create
    /// sessions with a non-empty `mcpServers` list).
    /// Effective provider options: `options` plus the top-level
    /// `disallowedTools` folded in when `options` does not set it.
    pub fn effective_options(&self) -> Option<serde_json::Map<String, serde_json::Value>> {
        let mut options = self.options.clone().unwrap_or_default();
        if !self.disallowed_tools.is_empty() && !options.contains_key("disallowedTools") {
            options.insert(
                "disallowedTools".to_string(),
                serde_json::json!(self.disallowed_tools),
            );
        }
        if options.is_empty() {
            None
        } else {
            Some(options)
        }
    }

    /// Only the boolean `false` opts out; the registry
    /// diagnoses a non-boolean value instead of registering
    /// the entry (`provider_override_no_consumer_fields`),
    /// so an ill-typed `"false"` never reaches this read
    /// as a registered provider.
    pub fn supports_mcp_servers(&self) -> bool {
        self.options
            .as_ref()
            .and_then(|o| o.get("supportsMcpServers"))
            .and_then(|v| v.as_bool())
            != Some(false)
    }
}

/// Agents-tool policy: which tools a provider receives.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolPolicyConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_tools: Vec<String>,
}

/// One configured plugin (`plugins.<id>` in `config.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginSourceConfig {
    #[serde(default = "default_plugin_source")]
    pub source: String,
    /// Directory source: plugin directory (absolute, or relative to
    /// the core home). Empty for other sources.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    /// Git source: repository URL cloned into
    /// `<core-home>/plugin-installs/<id>` on start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Git source: branch, tag, or commit to check out. `None`
    /// tracks the remote default branch.
    #[serde(
        default,
        rename = "ref",
        alias = "revision",
        skip_serializing_if = "Option::is_none"
    )]
    pub git_ref: Option<String>,
    /// Git source: plugin directory inside the checkout, relative
    /// to the repository root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subdir: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Operator-granted permissions; effective grant is the intersection
    /// with the manifest's requested permissions. `None` grants everything
    /// the manifest requests (the operator installed it deliberately).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<Vec<String>>,
    /// Operator-provided initial settings, seeded into the plugin's
    /// settings store on first start. Once the plugin (or operator
    /// RPC) writes settings, the stored value wins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<serde_json::Value>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}
pub const PLUGIN_SOURCE_KEYS: &[&str] = &[
    "source",
    "path",
    "url",
    "ref",
    "revision",
    "subdir",
    "enabled",
    "permissions",
    "settings",
];

impl PluginSourceConfig {
    /// Clone carrying only the fields source resolution
    /// reads (`source`/`path`/`url`/`ref`/`subdir`/
    /// `enabled`): the entry cloned into the blocking
    /// resolve closure must not drag the operator grant,
    /// the initial-settings object, or unknown-key extras
    /// (all potentially large) along for a git clone/fetch
    /// that never looks at them.
    pub fn source_only_clone(&self) -> Self {
        PluginSourceConfig {
            source: self.source.clone(),
            path: self.path.clone(),
            url: self.url.clone(),
            git_ref: self.git_ref.clone(),
            subdir: self.subdir.clone(),
            enabled: self.enabled,
            permissions: None,
            settings: None,
            extra: serde_json::Map::new(),
        }
    }

    /// Near-miss unknown keys in this entry, as `(written, suggested)`.
    /// A typo such as `permission: []` or `enable: false` lands in
    /// `extra` and is otherwise ignored: `permissions` stays `None`
    /// (grant everything the manifest requests) and `enabled` stays
    /// true. Callers must fail closed (refuse to start the plugin)
    /// when this is non-empty, never start it as written.
    pub fn typo_keys(&self) -> Vec<(String, String)> {
        self.extra
            .keys()
            .filter_map(|key| {
                near_miss_config_key(key, PLUGIN_SOURCE_KEYS)
                    .map(|suggested| (key.clone(), suggested.to_string()))
            })
            .take(MAX_TYPO_KEYS)
            .collect()
    }
}

fn default_plugin_source() -> String {
    "directory".to_string()
}

/// Persisted daemon config (`$HOME/config.json`, version 1).
/// Unknown fields are preserved through load/save via flattened maps so
/// newer config sections (skills, relay, plugins) are never silently
/// dropped by an older binary.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonConfig {
    #[serde(
        default = "daemon_config_version",
        deserialize_with = "deserialize_daemon_config_version"
    )]
    pub version: u32,
    #[serde(default)]
    pub daemon: DaemonSettings,
    #[serde(default)]
    pub agents: AgentsSettings,
    #[serde(default, alias = "plugins_enabled")]
    pub plugins_enabled: bool,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "deserialize_plugins_capped"
    )]
    pub plugins: BTreeMap<String, PluginSourceConfig>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Configured-plugin count cap: each enabled entry retains a
/// `PluginProcess` (failed entries included), so an unbounded
/// map in a 4MiB config retained ~10^5 processes at startup.
/// Ids validate with the manifest rule here too — a MiB id
/// was retained as map key, directory path, and list row.
pub const MAX_CONFIGURED_PLUGINS: usize = 256;

fn deserialize_plugins_capped<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<String, PluginSourceConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let plugins = BTreeMap::<String, PluginSourceConfig>::deserialize(deserializer)?;
    if plugins.len() > MAX_CONFIGURED_PLUGINS {
        return Err(serde::de::Error::custom(format!(
            "config.json plugins exceeds {MAX_CONFIGURED_PLUGINS} entries ({} configured)",
            plugins.len()
        )));
    }
    for id in plugins.keys() {
        if !crate::plugins::is_valid_plugin_id(id) {
            let echo: String = id.chars().take(64).collect();
            return Err(serde::de::Error::custom(format!(
                "config.json plugin id '{echo}' is invalid"
            )));
        }
    }
    Ok(plugins)
}

fn daemon_config_version() -> u32 {
    1
}

/// Downgrade guard: a config written by a newer build
/// (version > 1) fails closed on every typed parse instead of
/// being read, partially understood, and saved back stripped.
fn deserialize_daemon_config_version<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let version = u32::deserialize(deserializer)?;
    if version > 1 {
        return Err(serde::de::Error::custom(format!(
            "config.json version {version} is newer than supported (1); refusing to read or overwrite it"
        )));
    }
    Ok(version)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonSettings {
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default)]
    pub git: GitLimits,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub append_system_prompt: Option<String>,
    /// Host-header allowlist (`true | string[]`, Vite semantics; see
    /// SECURITY.md). Raw JSON: `HostnamesConfig::from_json` in
    /// agents-host decodes it, forgiving malformed shapes.
    /// Legacy alias `allowedHosts` is accepted on load.
    #[serde(
        default,
        alias = "allowedHosts",
        skip_serializing_if = "Option::is_none"
    )]
    pub hostnames: Option<serde_json::Value>,
    /// Browser-origin allowlist for the WebSocket upgrade.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cors: Option<CorsSettings>,
    /// `daemon.tools` global core-tool policy (docs/data-model.md).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<DaemonToolsConfig>,
    /// `daemon.relay` settings (docs/relay-endpoint-security.md).
    /// No relay transport consumes these yet; they parse and
    /// persist so the enforcement flag is already stored when
    /// the relay port lands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<RelaySettings>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// `daemon.relay` settings (docs/data-model.md §2,
/// docs/relay-endpoint-security.md). Unknown fields are preserved.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelaySettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_tls: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_use_tls: Option<bool>,
    /// Refuse legacy (non-Noise) relay clients. Default `true`;
    /// only an explicit stored `false` opts out. A malformed
    /// stored value (string, number, null, …) parses as `true`:
    /// enforcement fails closed instead of breaking config load
    /// or silently downgrading. The config store still rejects
    /// a non-boolean *patch* value, so the forgiving parse only
    /// covers hand-edited or legacy files. Serialized only when
    /// `false`, so the default never leaks into a typed save.
    #[serde(
        default = "default_true",
        deserialize_with = "deserialize_require_protected_security",
        skip_serializing_if = "is_true"
    )]
    pub require_protected_security: bool,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

fn is_true(value: &bool) -> bool {
    *value
}

/// Fail-closed parse for `requireProtectedSecurity`: anything
/// that is not the boolean `false` means enforcement stays on.
fn deserialize_require_protected_security<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(value.as_bool().unwrap_or(true))
}

impl Default for RelaySettings {
    fn default() -> Self {
        RelaySettings {
            enabled: None,
            endpoint: None,
            public_endpoint: None,
            use_tls: None,
            public_use_tls: None,
            require_protected_security: true,
            extra: Default::default(),
        }
    }
}

impl DaemonSettings {
    /// Effective `daemon.relay.requireProtectedSecurity`:
    /// `true` unless explicitly stored `false` (fail-closed).
    pub fn relay_require_protected_security(&self) -> bool {
        self.relay
            .as_ref()
            .map(|relay| relay.require_protected_security)
            .unwrap_or(true)
    }
}

/// `daemon.tools`: global override over per-provider `paseoTools`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonToolsConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups: Option<DaemonToolGroups>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonToolGroups {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestration: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedules: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_requests: Option<bool>,
    /// Parsed for compatibility; the headless core ships no
    /// browser tools, so `false` filters an empty group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser: Option<bool>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Parse a `daemon.listen` value (`host:port`, `[::1]:port`).
/// `None` for anything else (empty host, missing/non-numeric or
/// out-of-range port, extra colons outside brackets).
pub fn parse_listen(listen: &str) -> Option<(String, u16)> {
    let listen = listen.trim();
    let (host, port) = if let Some(rest) = listen.strip_prefix('[') {
        let (host, rest) = rest.split_once(']')?;
        (host, rest.strip_prefix(':')?)
    } else {
        let (host, port) = listen.rsplit_once(':')?;
        if host.contains(':') {
            return None;
        }
        (host, port)
    };
    let host = host.trim();
    if host.is_empty() || host.chars().any(char::is_whitespace) {
        return None;
    }
    let port: u16 = port.trim().parse().ok()?;
    Some((host.to_string(), port))
}

/// Resolve the daemon bind address: an explicit CLI `--host` /
/// `--port` wins per-field; otherwise `daemon.listen` from
/// config.json; otherwise the loopback default. A present but
/// unparseable `daemon.listen` is an error, never a silent
/// fallback to a different address than the operator configured.
pub fn resolve_listen(
    cli_host: Option<&str>,
    cli_port: Option<u16>,
    config_listen: Option<&str>,
) -> Result<(String, u16), String> {
    let configured = match config_listen {
        Some(listen) if !listen.trim().is_empty() => Some(
            parse_listen(listen)
                .ok_or_else(|| format!("invalid daemon.listen {listen:?}: expected host:port"))?,
        ),
        _ => None,
    };
    let cli_host = match cli_host {
        Some(host) => {
            let host = host.trim();
            if host.is_empty() || host.chars().any(char::is_whitespace) {
                return Err(format!(
                    "invalid --host {host:?}: expected a hostname or IP address"
                ));
            }
            Some(host.to_string())
        }
        None => None,
    };
    let host = cli_host
        .or_else(|| configured.as_ref().map(|(h, _)| h.clone()))
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let port = cli_port
        .or_else(|| configured.as_ref().map(|(_, p)| *p))
        .unwrap_or(6767);
    Ok((host, port))
}

/// `daemon.cors` settings (docs/data-model.md).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CorsSettings {
    /// Exact origins (`scheme://host[:port]`) allowed at the
    /// WebSocket upgrade in addition to loopback origins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_origins: Vec<String>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

fn default_listen() -> String {
    "127.0.0.1:6767".to_string()
}

impl Default for DaemonSettings {
    fn default() -> Self {
        DaemonSettings {
            listen: default_listen(),
            git: GitLimits::default(),
            append_system_prompt: None,
            hostnames: None,
            cors: None,
            tools: None,
            relay: None,
            extra: Default::default(),
        }
    }
}

/// Global git process limits (see `docs/data-model.md` §2).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitLimits {
    /// Max git process starts per second (default 64).
    #[serde(default = "default_git_rate")]
    pub max_processes_per_second: u32,
    /// Max concurrent git processes (default 8).
    #[serde(default = "default_git_concurrency")]
    pub max_process_concurrency: u32,
}

fn default_git_rate() -> u32 {
    64
}
fn default_git_concurrency() -> u32 {
    8
}

impl Default for GitLimits {
    fn default() -> Self {
        GitLimits {
            max_processes_per_second: default_git_rate(),
            max_process_concurrency: default_git_concurrency(),
        }
    }
}

/// `agents.skills` settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillsSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Stored as raw JSON and coerced on read (`coerce_skill_selection`)
    /// so legacy/malformed shapes never break config loading.
    pub selection: Option<serde_json::Value>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentsSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills: Option<SkillsSettings>,
    #[serde(default)]
    pub providers: HashMap<String, ProviderOverride>,
    /// `true` (default): resume running agents on startup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_on_startup: Option<bool>,
    /// Prompt sent when resuming interrupted agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_prompt: Option<String>,
    /// `true` (default): collect idle runtimes after 1h.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_runtime_cleanup: Option<bool>,
    /// Per-provider catalog-refresh timeout in milliseconds
    /// (`agents.catalogRefreshTimeoutMs`, docs/custom-providers.md).
    /// Covers availability plus the whole catalog probe for each
    /// provider independently. `None` falls back to
    /// `$AGENTS_CORE_PROVIDER_REFRESH_TIMEOUT_MS (legacy $PASEO_PROVIDER_REFRESH_TIMEOUT_MS)`, then 120s. Re-read on
    /// every catalog refresh, so a patch applies live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_refresh_timeout_ms: Option<u64>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Default per-provider catalog-refresh timeout (2 minutes).
pub const DEFAULT_CATALOG_REFRESH_TIMEOUT_MS: u64 = 120_000;

/// Ceiling for the catalog-refresh timeout (1 hour). The value
/// feeds `tokio::time::timeout`, whose deadline arithmetic
/// (`Instant + Duration`) panics on overflow: an unbounded
/// config/env value (up to `u64::MAX` ms) must never reach it.
/// Patch validation rejects over-cap writes; resolution clamps
/// hand-edited config and env values to this ceiling.
pub const MAX_CATALOG_REFRESH_TIMEOUT_MS: u64 = 3_600_000;

/// Resolve the catalog-refresh timeout: config field wins, then
/// `$AGENTS_CORE_PROVIDER_REFRESH_TIMEOUT_MS (legacy $PASEO_PROVIDER_REFRESH_TIMEOUT_MS)`, then the 120s default.
/// Non-positive or unparsable values are ignored (a hand-edited
/// config must not turn every refresh into an instant timeout);
/// patch validation rejects them on the write path. Values
/// over [`MAX_CATALOG_REFRESH_TIMEOUT_MS`] clamp to the ceiling
/// so the duration can never overflow a timer deadline. Pure:
/// the env value is a parameter so tests do not mutate process env.
pub fn resolve_catalog_refresh_timeout(
    config_ms: Option<u64>,
    env_ms: Option<&str>,
) -> std::time::Duration {
    let ms = config_ms
        .filter(|ms| *ms > 0)
        .or_else(|| {
            env_ms
                .and_then(|value| value.trim().parse::<u64>().ok())
                .filter(|ms| *ms > 0)
        })
        .unwrap_or(DEFAULT_CATALOG_REFRESH_TIMEOUT_MS)
        .min(MAX_CATALOG_REFRESH_TIMEOUT_MS);
    std::time::Duration::from_millis(ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(deprecated)] // asserts the deprecated no-op fields keep their defaults
    fn core_config_defaults() {
        let cfg = CoreConfig::new("/tmp/home");
        assert!(cfg.connected_hosts_enabled);
        assert!(cfg.terminals_enabled);
        assert_eq!(cfg.home, PathBuf::from("/tmp/home"));
    }

    #[test]
    fn catalog_refresh_timeout_resolution_precedence() {
        use std::time::Duration;
        // Config wins over env; env wins over the 120s default.
        assert_eq!(
            resolve_catalog_refresh_timeout(Some(180_000), Some("5000")),
            Duration::from_millis(180_000)
        );
        assert_eq!(
            resolve_catalog_refresh_timeout(None, Some("5000")),
            Duration::from_millis(5000)
        );
        assert_eq!(
            resolve_catalog_refresh_timeout(None, None),
            Duration::from_millis(120_000)
        );
        // Non-positive / unparsable values fall through, never
        // to an instant timeout.
        assert_eq!(
            resolve_catalog_refresh_timeout(Some(0), Some("5000")),
            Duration::from_millis(5000)
        );
        for bad in ["0", "-1", "1.5", "abc", ""] {
            assert_eq!(
                resolve_catalog_refresh_timeout(None, Some(bad)),
                Duration::from_millis(120_000),
                "{bad}"
            );
        }
        // Over-cap values clamp to the 1h ceiling instead of
        // overflowing the timer deadline: config, env, and the
        // extreme u64::MAX from either source.
        for huge in [MAX_CATALOG_REFRESH_TIMEOUT_MS + 1, u64::MAX] {
            assert_eq!(
                resolve_catalog_refresh_timeout(Some(huge), None),
                Duration::from_millis(MAX_CATALOG_REFRESH_TIMEOUT_MS),
                "config {huge}"
            );
            assert_eq!(
                resolve_catalog_refresh_timeout(None, Some(&huge.to_string())),
                Duration::from_millis(MAX_CATALOG_REFRESH_TIMEOUT_MS),
                "env {huge}"
            );
        }
        assert_eq!(
            resolve_catalog_refresh_timeout(Some(MAX_CATALOG_REFRESH_TIMEOUT_MS), None),
            Duration::from_millis(MAX_CATALOG_REFRESH_TIMEOUT_MS)
        );
        // Field parses/round-trips under its config spelling.
        let cfg: DaemonConfig =
            serde_json::from_str(r#"{"agents":{"catalogRefreshTimeoutMs":180000}}"#).unwrap();
        assert_eq!(cfg.agents.catalog_refresh_timeout_ms, Some(180_000));
        assert!(serde_json::to_string(&cfg)
            .unwrap()
            .contains("\"catalogRefreshTimeoutMs\":180000"));
    }

    #[test]
    fn provider_models_object_form_and_enabled_parse() {
        // docs/custom-providers.md object form must not fail the
        // whole config deserialize (audit loop 8).
        let json = r#"{"version":1,"agents":{"providers":{"x":{"extends":"claude","enabled":false,"models":[{"id":"xxx","label":"X","isDefault":true},"yyy"]}}}}"#;
        let cfg: DaemonConfig = serde_json::from_str(json).unwrap();
        let over = &cfg.agents.providers["x"];
        assert_eq!(over.enabled, Some(false));
        assert_eq!(over.models[0].id(), "xxx");
        assert_eq!(over.models[0].label(), "X");
        assert_eq!(over.models[0].is_default(), Some(true));
        assert_eq!(over.models[1].id(), "yyy");
    }

    #[test]
    fn provider_override_description_order_and_model_detail_round_trip() {
        // description/order on the override and
        // description/thinkingOptions (+ unknown fields) on a
        // detailed model survive load/save and map to catalog
        // thinking options (docs/custom-providers.md).
        let json = r#"{"version":1,"agents":{"providers":{"x":{"extends":"claude","label":"X","description":"Custom X","order":2,"futureField":true,"models":[{"id":"xxx","label":"X Model","description":"The xxx model","isDefault":true,"contextWindow":123,"thinkingOptions":[{"id":"low","label":"Low"},{"id":"high","label":"High","description":"Think hard","isDefault":true,"future":1}]}]}}}}"#;
        let cfg: DaemonConfig = serde_json::from_str(json).unwrap();
        let over = &cfg.agents.providers["x"];
        assert_eq!(over.description.as_deref(), Some("Custom X"));
        assert_eq!(over.order, Some(2.0));
        assert_eq!(over.extra["futureField"], serde_json::json!(true));
        let model = &over.models[0];
        assert_eq!(model.description(), Some("The xxx model"));
        let thinking = model.thinking_options().unwrap();
        assert_eq!(thinking.len(), 2);
        assert_eq!(thinking[1].id, "high");
        assert_eq!(thinking[1].description.as_deref(), Some("Think hard"));
        assert!(thinking[1].is_default);
        assert_eq!(model.default_thinking_option_id().as_deref(), Some("high"));
        let back = serde_json::to_string(&cfg).unwrap();
        for needle in [
            "\"description\":\"Custom X\"",
            "\"order\":2.0",
            "futureField",
            "\"description\":\"The xxx model\"",
            "thinkingOptions",
            "\"contextWindow\":123",
            "\"future\":1",
        ] {
            assert!(back.contains(needle), "missing {needle} in {back}");
        }
        let cfg2: DaemonConfig = serde_json::from_str(&back).unwrap();
        assert_eq!(cfg2.agents.providers["x"].order, Some(2.0));
        assert_eq!(
            cfg2.agents.providers["x"].models[0]
                .default_thinking_option_id()
                .as_deref(),
            Some("high")
        );
        // Empty commands carry no binary.
        for command in ["\"\"", "[]", "[\"\"]", "[\"  \"]"] {
            let over: ProviderOverride =
                serde_json::from_str(&format!("{{\"command\":{command}}}")).unwrap();
            assert!(over.command.as_ref().unwrap().is_empty(), "{command}");
            assert_eq!(over.command.as_ref().unwrap().binary(), None);
        }
    }

    #[test]
    fn daemon_config_round_trip() {
        let json = r#"{"version":1,"daemon":{"listen":"127.0.0.1:6767","git":{"maxProcessesPerSecond":64,"maxProcessConcurrency":8}},"agents":{"providers":{}},"plugins_enabled":false}"#;
        let cfg: DaemonConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.daemon.listen, "127.0.0.1:6767");
        assert_eq!(cfg.daemon.git.max_processes_per_second, 64);
        let back = serde_json::to_string(&cfg).unwrap();
        let cfg2: DaemonConfig = serde_json::from_str(&back).unwrap();
        assert_eq!(cfg2.daemon.git.max_process_concurrency, 8);
    }

    #[test]
    fn daemon_config_hostnames_and_cors_round_trip() {
        let json = r#"{"version":1,"daemon":{"allowedHosts":[".example.com"],"cors":{"allowedOrigins":["https://app.example.com"],"future":true}}}"#;
        let cfg: DaemonConfig = serde_json::from_str(json).unwrap();
        assert_eq!(
            cfg.daemon.hostnames,
            Some(serde_json::json!([".example.com"]))
        );
        let cors = cfg.daemon.cors.as_ref().unwrap();
        assert_eq!(cors.allowed_origins, ["https://app.example.com"]);
        let back = serde_json::to_string(&cfg).unwrap();
        assert!(back.contains("\"hostnames\":["), "{back}");
        assert!(back.contains("allowedOrigins"), "{back}");
        assert!(back.contains("future"), "{back}");
        let cfg2: DaemonConfig = serde_json::from_str(&back).unwrap();
        assert_eq!(cfg2.daemon.hostnames, cfg.daemon.hostnames);
    }

    #[test]
    fn daemon_config_preserves_unknown_fields_and_plugins() {
        let json = r#"{"version":1,"pluginsEnabled":true,"plugins":{"echo":{"source":"directory","path":"/tmp/echo","enabled":true,"permissions":["workspace.read"]}},"futureSection":{"x":1},"agents":{"providers":{},"skills":{"selection":["a"]}}}"#;
        let cfg: DaemonConfig = serde_json::from_str(json).unwrap();
        assert!(cfg.plugins_enabled);
        assert_eq!(cfg.plugins["echo"].path, "/tmp/echo");
        let back = serde_json::to_string(&cfg).unwrap();
        assert!(back.contains("futureSection"), "{back}");
        assert!(back.contains("skills"), "{back}");
        let cfg2: DaemonConfig = serde_json::from_str(&back).unwrap();
        assert_eq!(
            cfg2.plugins["echo"].permissions.as_deref(),
            Some(&["workspace.read".to_string()][..])
        );
    }

    #[test]
    fn listen_parse_and_resolve_precedence() {
        assert_eq!(
            parse_listen("127.0.0.1:6767"),
            Some(("127.0.0.1".into(), 6767))
        );
        assert_eq!(parse_listen("[::1]:7000"), Some(("::1".into(), 7000)));
        assert_eq!(parse_listen("localhost:0"), Some(("localhost".into(), 0)));
        for bad in [
            "",
            "6767",
            ":6767",
            "host:",
            "host:99999",
            "a:b:1",
            "ho st:1",
        ] {
            assert_eq!(parse_listen(bad), None, "{bad}");
        }
        // Config wins when CLI is silent; CLI wins per-field.
        assert_eq!(
            resolve_listen(None, None, Some("127.0.0.2:7001")).unwrap(),
            ("127.0.0.2".into(), 7001)
        );
        assert_eq!(
            resolve_listen(Some("127.0.0.3"), None, Some("127.0.0.2:7001")).unwrap(),
            ("127.0.0.3".into(), 7001)
        );
        assert_eq!(
            resolve_listen(None, Some(7002), Some("127.0.0.2:7001")).unwrap(),
            ("127.0.0.2".into(), 7002)
        );
        assert_eq!(
            resolve_listen(None, None, None).unwrap(),
            ("127.0.0.1".into(), 6767)
        );
        assert!(resolve_listen(None, None, Some("bogus")).is_err());
        // Empty/whitespace --host is a usage error, not a bind
        // to a nonsense address.
        assert!(resolve_listen(Some(""), None, None).is_err());
        assert!(resolve_listen(Some("  "), None, None).is_err());
        assert!(resolve_listen(Some("ho st"), None, None).is_err());
        assert_eq!(
            resolve_listen(Some(" 127.0.0.4 "), None, None).unwrap().0,
            "127.0.0.4"
        );
    }

    #[test]
    fn newer_config_version_fails_closed() {
        let err = serde_json::from_str::<DaemonConfig>(r#"{"version":2}"#).unwrap_err();
        assert!(err.to_string().contains("newer than supported"), "{err}");
        assert!(serde_json::from_str::<DaemonConfig>(r#"{"version":1}"#).is_ok());
        assert!(serde_json::from_str::<DaemonConfig>(r#"{}"#).is_ok());
    }

    #[test]
    fn daemon_tools_browser_group_round_trips() {
        let cfg: DaemonConfig = serde_json::from_str(
            r#"{"daemon":{"tools":{"groups":{"browser":false}},"mcp":{"enabled":false},"appendSystemPrompt":"be terse"}}"#,
        )
        .unwrap();
        assert_eq!(
            cfg.daemon
                .tools
                .as_ref()
                .unwrap()
                .groups
                .as_ref()
                .unwrap()
                .browser,
            Some(false)
        );
        assert_eq!(cfg.daemon.append_system_prompt.as_deref(), Some("be terse"));
        let back = serde_json::to_string(&cfg).unwrap();
        assert!(back.contains("\"browser\":false"), "{back}");
        assert!(back.contains("\"enabled\":false"), "{back}");
    }

    #[test]
    fn relay_require_protected_security_defaults_true_and_fails_closed() {
        // Absent relay section / absent flag: enforcement on.
        let cfg: DaemonConfig = serde_json::from_str(r#"{"version":1}"#).unwrap();
        assert!(cfg.daemon.relay_require_protected_security());
        let cfg: DaemonConfig =
            serde_json::from_str(r#"{"daemon":{"relay":{"enabled":true}}}"#).unwrap();
        assert!(cfg.daemon.relay_require_protected_security());
        // Only an explicit false opts out, and it round-trips.
        let cfg: DaemonConfig = serde_json::from_str(
            r#"{"daemon":{"relay":{"requireProtectedSecurity":false,"future":1}}}"#,
        )
        .unwrap();
        assert!(!cfg.daemon.relay_require_protected_security());
        let back = serde_json::to_string(&cfg).unwrap();
        assert!(
            back.contains("\"requireProtectedSecurity\":false"),
            "{back}"
        );
        assert!(back.contains("\"future\":1"), "{back}");
        // Malformed stored values fail closed, never break load,
        // and never serialize back as an opt-out.
        for bad in [r#""false""#, "0", "null", "[]", "{}"] {
            let cfg: DaemonConfig = serde_json::from_str(&format!(
                r#"{{"daemon":{{"relay":{{"requireProtectedSecurity":{bad}}}}}}}"#
            ))
            .unwrap();
            assert!(cfg.daemon.relay_require_protected_security(), "{bad}");
            let back = serde_json::to_string(&cfg).unwrap();
            assert!(!back.contains("requireProtectedSecurity"), "{bad}: {back}");
        }
    }

    #[test]
    fn provider_command_accepts_string_and_argv_array() {
        let argv: ProviderOverride = serde_json::from_value(serde_json::json!({
            "extends": "acp",
            "label": "My Agent",
            "command": ["my-agent", "acp"],
            "options": { "supportsMcpServers": false }
        }))
        .unwrap();
        let command = argv.command.as_ref().unwrap();
        assert_eq!(command.binary(), Some("my-agent"));
        assert_eq!(command.args(), vec!["acp".to_string()]);
        assert!(!argv.supports_mcp_servers());
        let single: ProviderOverride = serde_json::from_value(serde_json::json!({
            "extends": "pi",
            "command": "/opt/pi"
        }))
        .unwrap();
        assert_eq!(single.command.as_ref().unwrap().binary(), Some("/opt/pi"));
        assert!(single.supports_mcp_servers());
    }

    #[test]
    fn top_level_disallowed_tools_fold_into_options() {
        // The docs examples write disallowedTools top-level; it
        // must reach the provider, not sit in `extra` as a no-op.
        let over: ProviderOverride = serde_json::from_value(serde_json::json!({
            "extends": "claude",
            "disallowedTools": ["WebSearch"]
        }))
        .unwrap();
        assert!(over.extra.is_empty());
        let options = over.effective_options().unwrap();
        assert_eq!(options["disallowedTools"], serde_json::json!(["WebSearch"]));
        // Explicit options.disallowedTools wins over top-level.
        let over: ProviderOverride = serde_json::from_value(serde_json::json!({
            "disallowedTools": ["WebSearch"],
            "options": { "disallowedTools": ["Bash"] }
        }))
        .unwrap();
        assert_eq!(
            over.effective_options().unwrap()["disallowedTools"],
            serde_json::json!(["Bash"])
        );
    }

    #[test]
    fn near_miss_huge_key_and_typo_cap() {
        let huge = "x".repeat(1024 * 1024);
        assert_eq!(near_miss_config_key(&huge, PROVIDER_OVERRIDE_KEYS), None);
        assert_eq!(
            near_miss_config_key("extend", PROVIDER_OVERRIDE_KEYS),
            Some("extends")
        );
        assert_eq!(
            near_miss_config_key("envPassthrough", PROVIDER_OVERRIDE_KEYS),
            Some("envPassThrough")
        );
        let mut entry = ProviderOverride::default();
        for i in 0..100 {
            entry
                .extra
                .insert(format!("extend{i}"), serde_json::json!(1));
        }
        // "extend0".."extend9" are distance 1; cap bounds output.
        assert!(entry.typo_keys().len() <= MAX_TYPO_KEYS);
    }

    #[test]
    fn plugin_source_typo_keys_fail_closed() {
        // `permission`/`enable` typos would otherwise leave
        // permissions=None (grant all) and enabled=true.
        let entry: PluginSourceConfig = serde_json::from_value(serde_json::json!({
            "source": "directory", "path": "/tmp/p",
            "permission": [], "enable": false
        }))
        .unwrap();
        assert!(entry.permissions.is_none() && entry.enabled);
        let typos = entry.typo_keys();
        assert!(
            typos.contains(&("permission".into(), "permissions".into())),
            "{typos:?}"
        );
        assert!(
            typos.contains(&("enable".into(), "enabled".into())),
            "{typos:?}"
        );
        let clean: PluginSourceConfig = serde_json::from_value(serde_json::json!({
            "source": "directory", "path": "/tmp/p", "permissions": [],
            "futureField": true
        }))
        .unwrap();
        assert!(clean.typo_keys().is_empty());
    }
    #[test]
    fn configured_plugins_capped_and_ids_validated() {
        let mut plugins = serde_json::Map::new();
        for i in 0..=MAX_CONFIGURED_PLUGINS {
            plugins.insert(format!("p{i}"), serde_json::json!({}));
        }
        let err = serde_json::from_value::<DaemonConfig>(serde_json::json!({ "plugins": plugins }))
            .unwrap_err();
        assert!(err.to_string().contains("exceeds"), "{err}");
        let err = serde_json::from_value::<DaemonConfig>(
            serde_json::json!({ "plugins": { "Bad Id": {} } }),
        )
        .unwrap_err();
        assert!(err.to_string().contains("invalid"), "{err}");
    }
    #[test]
    fn near_miss_rejects_separator_padding() {
        let padded = format!("enabled{}", "_".repeat(4096));
        assert_eq!(near_miss_config_key(&padded, PLUGIN_SOURCE_KEYS), None);
        assert_eq!(
            near_miss_config_key("enable", PLUGIN_SOURCE_KEYS),
            Some("enabled")
        );
    }
}
