//! Light-weight models. Only the stable, commonly used fields are typed; everything else is
//! kept in `extra` so nothing Discord sends is lost and unknown fields never break parsing.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Snowflakes are strings on the wire; they are kept as strings to avoid precision issues.
pub type Snowflake = String;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct User {
    pub id: Snowflake,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub discriminator: Option<String>,
    #[serde(default)]
    pub global_name: Option<String>,
    #[serde(default)]
    pub avatar: Option<String>,
    #[serde(default)]
    pub bot: bool,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl User {
    pub fn mention(&self) -> String {
        format!("<@{}>", self.id)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Message {
    pub id: Snowflake,
    pub channel_id: Snowflake,
    #[serde(default)]
    pub guild_id: Option<Snowflake>,
    #[serde(default)]
    pub author: Option<User>,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub timestamp: Option<String>,
    #[serde(default)]
    pub edited_timestamp: Option<String>,
    #[serde(default)]
    pub mentions: Vec<User>,
    #[serde(default)]
    pub attachments: Vec<Value>,
    #[serde(default)]
    pub embeds: Vec<Value>,
    #[serde(default)]
    pub message_reference: Option<Value>,
    #[serde(rename = "type", default)]
    pub kind: u32,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Channel {
    pub id: Snowflake,
    #[serde(rename = "type", default)]
    pub kind: u32,
    #[serde(default)]
    pub guild_id: Option<Snowflake>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub parent_id: Option<Snowflake>,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub recipients: Vec<User>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Guild {
    pub id: Snowflake,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub owner_id: Option<Snowflake>,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default)]
    pub channels: Vec<Channel>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Reaction {
    pub user_id: Snowflake,
    pub channel_id: Snowflake,
    pub message_id: Snowflake,
    #[serde(default)]
    pub guild_id: Option<Snowflake>,
    #[serde(default)]
    pub emoji: Value,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MessageDelete {
    pub id: Snowflake,
    pub channel_id: Snowflake,
    #[serde(default)]
    pub guild_id: Option<Snowflake>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TypingStart {
    pub user_id: Snowflake,
    pub channel_id: Snowflake,
    #[serde(default)]
    pub guild_id: Option<Snowflake>,
    #[serde(default)]
    pub timestamp: u64,
}

/// `READY` payload (the parts that are stable across the normal-user and split-READY forms).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Ready {
    #[serde(default)]
    pub user: User,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub resume_gateway_url: Option<String>,
    #[serde(default)]
    pub guilds: Vec<Guild>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Options for sending a message.
#[derive(Clone, Debug, Default)]
pub struct MessageBuilder {
    pub content: String,
    pub reply_to: Option<Snowflake>,
    pub tts: bool,
    /// `@silent` (SUPPRESS_NOTIFICATIONS, flag 1 << 12).
    pub silent: bool,
    /// Don't ping the replied-to user.
    pub no_reply_ping: bool,
}

impl MessageBuilder {
    pub fn new(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            ..Self::default()
        }
    }
    pub fn reply_to(mut self, id: impl Into<Snowflake>) -> Self {
        self.reply_to = Some(id.into());
        self
    }
    pub fn silent(mut self) -> Self {
        self.silent = true;
        self
    }
    pub fn tts(mut self) -> Self {
        self.tts = true;
        self
    }
    pub fn no_reply_ping(mut self) -> Self {
        self.no_reply_ping = true;
        self
    }
}

/// Percent-encodes an emoji for a reaction route: a unicode emoji (`"👍"`) or `name:id`.
pub fn encode_emoji(emoji: &str) -> String {
    let mut out = String::new();
    for b in emoji.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emoji_encoding() {
        assert_eq!(encode_emoji("👍"), "%F0%9F%91%8D");
        assert_eq!(encode_emoji("name:123"), "name%3A123");
    }

    #[test]
    fn unknown_fields_are_kept() {
        let m: Message = serde_json::from_str(
            r#"{"id":"1","channel_id":"2","content":"hi","brand_new_field":{"a":1}}"#,
        )
        .unwrap();
        assert_eq!(m.content, "hi");
        assert_eq!(m.extra["brand_new_field"]["a"], 1);
    }
}
