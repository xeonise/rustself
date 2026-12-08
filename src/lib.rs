//! # rustself
//!
//! A discord.py-self style toolkit for automating **your own Discord user account**.
//!
//! The engine is the workspace crates in `crates/` (`discord-api`, `discord-gateway`,
//! `client-core`, ...): browser TLS/HTTP2 fingerprint, the desktop client's identify, and the
//! full command set. [`full`] wraps them in a small `Account` API.
//!
//! **Automating a user account violates Discord's Terms of Service and can get the account
//! restricted or terminated. Use it at your own risk.**

pub mod full;
