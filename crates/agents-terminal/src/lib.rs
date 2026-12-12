//! Terminal kernel helpers.
//!
//! Split out of `paseo-core-protocol` (issue #4): pure move, no
//! behavior change. `paseo-core-protocol` re-exports these modules
//! so contract tests keep compiling. These are pure decision
//! helpers only; terminal/PTY execution stays a UI-consumer concern
//! and is not ported into the headless core.

pub mod terminal_capture;
pub mod terminal_input_mode;
pub mod terminal_key_input;
pub mod terminal_palette;
pub mod terminal_palette_ownership;
pub mod terminal_profiles;
pub mod terminal_replay;
pub mod terminal_restore;
pub mod terminal_serializer;
pub mod terminal_size_ownership;
pub mod terminal_stream_frame;
pub mod terminal_subscription_key;
