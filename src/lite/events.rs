use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::lite::models::*;

#[derive(Clone, Debug)]
pub enum Event {
    Ready(Ready),
    Resumed,
    MessageCreate(Message),
    /// Partial message: only `id`, `channel_id` and the changed fields are reliable.
    MessageUpdate(Message),
    MessageDelete(MessageDelete),
    ReactionAdd(Reaction),
    ReactionRemove(Reaction),
    TypingStart(TypingStart),
    GuildCreate(Guild),
    GuildUpdate(Guild),
    GuildDelete(Value),
    ChannelCreate(Channel),
    ChannelUpdate(Channel),
    ChannelDelete(Channel),
    PresenceUpdate(Value),
    RelationshipAdd(Value),
    RelationshipRemove(Value),
    /// Any dispatch that has no typed variant.
    Raw {
        name: String,
        data: Value,
    },
    /// The socket dropped; the client is reconnecting on its own.
    Disconnected,
    /// The gateway gave up (bad token, banned session, ...). No further events follow.
    Fatal(String),
}

/// Typed parse; on failure the dispatch is passed on as `Event::Raw` instead of being lost.
fn parse<T: DeserializeOwned>(name: &str, data: Value, wrap: fn(T) -> Event) -> Event {
    match serde_json::from_value(data.clone()) {
        Ok(v) => wrap(v),
        Err(e) => {
            tracing::warn!("could not parse {name}: {e}");
            Event::Raw {
                name: name.to_string(),
                data,
            }
        }
    }
}

impl Event {
    pub(crate) fn from_dispatch(name: &str, data: Value) -> Option<Event> {
        macro_rules! typed {
            ($variant:ident) => {
                Some(parse(name, data, Event::$variant))
            };
        }
        match name {
            "READY" => typed!(Ready),
            "RESUMED" => Some(Event::Resumed),
            "MESSAGE_CREATE" => typed!(MessageCreate),
            "MESSAGE_UPDATE" => typed!(MessageUpdate),
            "MESSAGE_DELETE" => typed!(MessageDelete),
            "MESSAGE_REACTION_ADD" => typed!(ReactionAdd),
            "MESSAGE_REACTION_REMOVE" => typed!(ReactionRemove),
            "TYPING_START" => typed!(TypingStart),
            "GUILD_CREATE" => typed!(GuildCreate),
            "GUILD_UPDATE" => typed!(GuildUpdate),
            "GUILD_DELETE" => Some(Event::GuildDelete(data)),
            "CHANNEL_CREATE" => typed!(ChannelCreate),
            "CHANNEL_UPDATE" => typed!(ChannelUpdate),
            "CHANNEL_DELETE" => typed!(ChannelDelete),
            "PRESENCE_UPDATE" => Some(Event::PresenceUpdate(data)),
            "RELATIONSHIP_ADD" => Some(Event::RelationshipAdd(data)),
            "RELATIONSHIP_REMOVE" => Some(Event::RelationshipRemove(data)),
            _ => Some(Event::Raw {
                name: name.to_string(),
                data,
            }),
        }
    }
}
