//! Config/environment kernel helpers.
//!
//! Split out of `agents-protocol` (Refs #4): pure move, no
//! behavior change. `agents-protocol` re-exports these
//! modules so contract tests keep compiling.

pub mod config_environment;
pub mod env_alias;
pub mod hook_settings;
pub mod launch_wrap;
pub mod listen;
pub mod npm_source;
pub mod option_controls;
pub mod pairing_format;
pub mod physical_socket;
pub mod runtime_mcp_config;
pub mod server_path_utils;
pub mod skill_selection;
