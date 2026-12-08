//! # rustself::lite
//!
//! A discord.py-self style library for automating **your own user account** in Rust.
//! REST + Gateway, the identity and gateway handshake follow the real desktop client
//! (see the Serein project, whose recorded protocol details this is based on).
//!
//! **Using a user account with automation violates Discord's Terms of Service and can get
//! the account restricted or terminated. Use it at your own risk.**
//!
//! ```no_run
//! use rustself::lite::{Client, Event};
//!
//! #[tokio::main]
//! async fn main() -> rustself::lite::Result<()> {
//!     let client = Client::new(std::env::var("DISCORD_TOKEN").unwrap())?;
//!     client
//!         .run(|ctx, event| async move {
//!             match event {
//!                 Event::Ready(r) => println!("logged in as {}", r.user.username),
//!                 Event::MessageCreate(m) if m.content == "!ping" => {
//!                     let _ = ctx.http.reply(&m, "pong").await;
//!                 }
//!                 _ => {}
//!             }
//!             true
//!         })
//!         .await
//! }
//! ```

mod client;
mod error;
mod events;
pub mod fingerprint;
pub mod gateway;
mod http;
pub mod models;

pub use client::{Client, Connection, Context};
pub use error::{Error, Result};
pub use events::Event;
pub use fingerprint::Identity;
pub use gateway::{GatewayConfig, GatewayControl, GatewayHandle};
pub use http::{API_BASE, History, Http};
pub use models::{
    Channel, Guild, Message, MessageBuilder, MessageDelete, Reaction, Ready, Snowflake,
    TypingStart, User,
};
