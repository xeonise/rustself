//! # rustself
//!
//! A discord.py-self style toolkit for automating **your own Discord user account**.
//!
//! The engine is the workspace crates in `crates/` (`discord-api`, `discord-gateway`,
//! `client-core`, `discord-protocol`, `model`): browser TLS/HTTP2 fingerprint, the desktop
//! client's identify, and the full command set. [`Account`] wraps them in a small API, and
//! the crates themselves are re-exported for everything else.
//!
//! **Automating a user account violates Discord's Terms of Service and can get the account
//! restricted or terminated. Use it at your own risk.**

mod account;

pub use account::*;
pub use {discord_api, discord_gateway, discord_protocol};
