//! # rustself
//!
//! A discord.py-self style toolkit for automating **your own Discord user account**.
//!
//! * [`full`] (default feature): the engine is the workspace crates in `crates/`
//!   (`discord-api`, `discord-gateway`, `client-core`, ...) — browser TLS/HTTP2 fingerprint, the desktop
//!   client's identify, and the full command set.
//! * [`lite`] (feature `lite`): a small, self-contained reqwest/tungstenite implementation.
//!
//! **Automating a user account violates Discord's Terms of Service and can get the account
//! restricted or terminated. Use it at your own risk.**

#[cfg(feature = "full")]
pub mod full;
#[cfg(feature = "lite")]
pub mod lite;
