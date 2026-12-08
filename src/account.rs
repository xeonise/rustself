//! The [`Account`] facade: login, gateway events and typed helpers on top of the engine crates.
//!
//! Everything below the facade lives there: `discord-api` (REST with the Chromium TLS/HTTP2
//! fingerprint and desktop headers), `discord-gateway` (zlib-stream gateway, desktop IDENTIFY,
//! RESUME / fresh-session recovery, presence) and `client-core` (the typed [`Command`] /
//! [`Event`] protocol). This module only wires them together and adds typed helpers; for
//! anything without a helper, build a [`Command`] and call [`Account::execute`].
//!
//! ```no_run
//! # async fn demo() -> Result<(), rustself::Failure> {
//! use rustself::{Account, Event};
//!
//! let account = Account::login(std::env::var("DISCORD_TOKEN").unwrap()).await?;
//! account
//!     .run(|acct, event| async move {
//!         if let Event::Message(m) = &event {
//!             if m.content == "!ping" {
//!                 let _ = acct.reply(m.channel, m.id, "pong").await;
//!             }
//!         }
//!         true // return false to stop
//!     })
//!     .await
//! # }
//! ```

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::{
    sync::{Notify, mpsc, watch},
    task::JoinHandle,
};

pub use client_core::{
    self, Command, Event, Reply,
    auth::{Failure, SessionSecret},
};
pub use discord_api::DiscordApi;
pub use model::{self, Channel, Guild, Id, Message, PresenceStatus, User};

use client_core::{reactions, read_state, user_actions};
use model::{OwnPresence, ReactionEmoji};

/// One logged-in account: a REST client plus the knobs of its (future) gateway connection.
pub struct Account {
    api: Arc<DiscordApi>,
    secret: Arc<SessionSecret>,
    own_presence: watch::Sender<OwnPresence>,
    afk: watch::Sender<bool>,
    activity: watch::Sender<Option<discord_protocol::rpc::Activity>>,
    spotify: watch::Sender<Option<discord_protocol::spotify::Activity>>,
    member_queries: watch::Sender<[Option<client_core::member_search::Request>; 2]>,
    reconnect: Arc<Notify>,
    nonce_sequence: AtomicU64,
    request_sequence: AtomicU64,
}

impl Account {
    /// Validates the token, learns the current web build number and device installation ID
    /// (like the desktop client does at start-up) and builds the REST client.
    ///
    /// Pass the plain user token, as it shows in the browser's local storage (quotes are
    /// stripped). `Bot ` / `Bearer ` tokens are refused by the engine.
    pub async fn login(token: impl Into<String>) -> Result<Arc<Self>, Failure> {
        let secret = Arc::new(SessionSecret::from_owner_input(token.into())?);
        discord_api::ensure_build_number().await;
        let api = Arc::new(DiscordApi::new(secret.clone())?);
        api.ensure_installation().await;
        Ok(Arc::new(Self {
            api,
            secret,
            own_presence: watch::channel(OwnPresence::default()).0,
            afk: watch::channel(false).0,
            activity: watch::channel(None).0,
            spotify: watch::channel(None).0,
            member_queries: watch::channel([None, None]).0,
            reconnect: Arc::new(Notify::new()),
            nonce_sequence: AtomicU64::new(0),
            request_sequence: AtomicU64::new(1),
        }))
    }

    /// The underlying REST client, for anything this facade does not wrap.
    pub fn api(&self) -> &Arc<DiscordApi> {
        &self.api
    }

    fn request_id(&self) -> u64 {
        self.request_sequence.fetch_add(1, Ordering::Relaxed)
    }

    fn nonce(&self) -> String {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        client_core::fingerprint::nonce(ms, self.nonce_sequence.fetch_add(1, Ordering::Relaxed))
    }

    // ------------------------------------------------------------------ gateway

    /// Opens the gateway. Reconnects, RESUME and fresh-session recovery are handled by
    /// the engine's gateway; events arrive through [`Connection::next`].
    ///
    /// The gateway ends on a terminal failure (rejected token, restricted account, ...): you
    /// then get one last [`Event::Failure`] and `next()` returns `None`.
    pub fn connect(self: &Arc<Self>) -> Connection {
        let (tx, events) = mpsc::unbounded_channel();
        let (_subscriptions, subscription_rx) =
            watch::channel(None::<discord_gateway::MemberSubscription>);
        let (voice_tx, voice_rx) = mpsc::channel::<client_core::voice::Command>(8);
        let account = self.clone();
        let task = tokio::spawn(async move {
            let _keep = (_subscriptions, voice_tx);
            let api = account.api.clone();
            let emit_tx = tx.clone();
            let result = discord_gateway::run_with_activity_recovery(
                account.secret.clone(),
                discord_gateway::GATEWAY_URL.to_owned(),
                subscription_rx,
                voice_rx,
                account.reconnect.clone(),
                (
                    account.activity.subscribe(),
                    account.own_presence.subscribe(),
                    account.member_queries.subscribe(),
                    account.spotify.subscribe(),
                    account.afk.subscribe(),
                ),
                |_observation| Ok(()),
                |report| {
                    tracing::debug!(
                        cause = report.cause,
                        code = ?report.code,
                        ready = report.ready,
                        "gateway report"
                    );
                },
                move |event| {
                    // Same bookkeeping the desktop client does for interaction sessions.
                    if let Event::Interaction(client_core::interactions::Event::Session(s)) = event
                    {
                        return api.interaction_session(Some(s));
                    }
                    if matches!(&event, Event::Disconnected | Event::Resync) {
                        api.interaction_session(None)?;
                    }
                    emit_tx.send(event).map_err(|_| Failure::Network)
                },
            )
            .await;
            if let Err(failure) = result {
                account.api.stop_with(failure);
                let _ = tx.send(Event::Failure(failure));
            }
        });
        Connection { events, task }
    }

    /// Runs `handler` for every gateway event until it returns `false` or the gateway ends.
    pub async fn run<F, Fut>(self: &Arc<Self>, handler: F) -> Result<(), Failure>
    where
        F: Fn(Arc<Account>, Event) -> Fut,
        Fut: Future<Output = bool>,
    {
        let mut connection = self.connect();
        let mut outcome = Ok(());
        while let Some(event) = connection.next().await {
            if let Event::Failure(f) = &event {
                outcome = Err(*f);
            }
            if !handler(self.clone(), event).await {
                break;
            }
        }
        connection.close();
        outcome
    }

    /// Asks the gateway to drop the socket and recover now (RESUME if possible).
    pub fn reconnect(&self) {
        self.reconnect.notify_one();
    }

    /// Own status plus custom status text (empty string clears it).
    pub fn set_status(&self, status: PresenceStatus, custom_status: &str) {
        self.own_presence.send_replace(OwnPresence {
            status,
            custom_status: custom_status.to_owned(),
            expires_at_ms: None,
        });
    }

    /// Reports the session as AFK (the client then gets push notifications).
    pub fn set_afk(&self, afk: bool) {
        self.afk.send_replace(afk);
    }

    // ------------------------------------------------------------------ commands

    /// Runs any [`Command`] and returns the event the engine answers it with. This is the whole
    /// REST surface of the engine: polls, invites, profile edits, server administration, search,
    /// forum posts, GIFs, stickers, interactions, ... see `client_core::Command`.
    ///
    /// Writes are executed with the engine's write semantics: a message that Discord rate-limits
    /// is resent with the same nonce after the service's wait; ambiguous outcomes never are.
    pub async fn execute(&self, command: Command) -> Event {
        self.api.execute_write(command, |_nonce| {}).await
    }

    /// Sends a message and returns it as Discord created it.
    pub async fn send(&self, channel: impl IntoId, content: &str) -> Result<Message, Failure> {
        self.send_inner(channel.into_id(), content, None).await
    }

    /// Sends `content` as a reply to `to` (pings the author, like the default client).
    pub async fn reply(
        &self,
        channel: impl IntoId,
        to: impl IntoId,
        content: &str,
    ) -> Result<Message, Failure> {
        self.send_inner(channel.into_id(), content, Some(Reply::to(to.into_id())))
            .await
    }

    async fn send_inner(
        &self,
        channel: Id,
        content: &str,
        reply: Option<Reply>,
    ) -> Result<Message, Failure> {
        match self
            .execute(Command::Send {
                sticker: None,
                channel,
                content: content.to_owned(),
                nonce: self.nonce(),
                reply,
            })
            .await
        {
            Event::SendResult { result, .. } => result,
            other => Err(unexpected(other)),
        }
    }

    pub async fn edit(
        &self,
        channel: impl IntoId,
        message: impl IntoId,
        content: &str,
    ) -> Result<Message, Failure> {
        match self
            .execute(Command::Edit {
                request: self.request_id(),
                channel: channel.into_id(),
                message: message.into_id(),
                content: content.to_owned(),
            })
            .await
        {
            Event::Edited { result, .. } => result,
            other => Err(unexpected(other)),
        }
    }

    pub async fn delete(&self, channel: impl IntoId, message: impl IntoId) -> Result<(), Failure> {
        match self
            .execute(Command::Delete {
                channel: channel.into_id(),
                message: message.into_id(),
            })
            .await
        {
            Event::Delete { .. } => Ok(()),
            Event::Unavailable(_) => Err(Failure::Forbidden),
            other => Err(unexpected(other)),
        }
    }

    pub async fn pin(
        &self,
        channel: impl IntoId,
        message: impl IntoId,
        pinned: bool,
    ) -> Result<(), Failure> {
        match self
            .execute(Command::Pin {
                request: self.request_id(),
                channel: channel.into_id(),
                message: message.into_id(),
                pinned,
            })
            .await
        {
            Event::Pinned { result, .. } => result,
            other => Err(unexpected(other)),
        }
    }

    /// Shows the typing indicator in a channel.
    pub async fn typing(&self, channel: impl IntoId) -> Result<(), Failure> {
        match self
            .execute(Command::Typing {
                channel: channel.into_id(),
            })
            .await
        {
            Event::TypingSent(result) => result,
            other => Err(unexpected(other)),
        }
    }

    /// One page of history, newest first as the engine returns it.
    pub async fn history(
        &self,
        channel: impl IntoId,
        before: Option<Id>,
        after: Option<Id>,
    ) -> Result<Vec<Message>, Failure> {
        match self
            .execute(Command::History {
                channel: channel.into_id(),
                before,
                after,
                request: self.request_id(),
            })
            .await
        {
            Event::History { messages, .. } => Ok(messages),
            Event::HistoryFailed { failure, .. } => Err(failure),
            other => Err(unexpected(other)),
        }
    }

    /// Adds or removes this account's reaction. `emoji` is a unicode emoji (`"👍"`) or a
    /// custom emoji as `name:id`.
    pub async fn react(
        &self,
        channel: impl IntoId,
        message: impl IntoId,
        emoji: &str,
        add: bool,
    ) -> Result<(), Failure> {
        let emoji = parse_emoji(emoji).ok_or(Failure::Protocol)?;
        match self
            .execute(Command::Reactions(reactions::Command::Set {
                channel: channel.into_id(),
                message: message.into_id(),
                emoji,
                add,
                request: self.request_id(),
            }))
            .await
        {
            Event::Reactions(reactions::Event::Written { result, .. }) => result,
            other => Err(unexpected(other)),
        }
    }

    /// Opens (or returns the existing) DM channel with a user.
    pub async fn open_dm(&self, user: impl IntoId) -> Result<Channel, Failure> {
        match self
            .execute(Command::UserAction {
                action: user_actions::Action::OpenDm(user.into_id()),
                request: self.request_id(),
                captcha: None,
            })
            .await
        {
            Event::UserAction(user_actions::Event::DmOpened { result, .. }) => {
                result.map(|channel| *channel)
            }
            other => Err(unexpected(other)),
        }
    }

    /// Marks a channel as read up to `message`.
    pub async fn mark_read(
        &self,
        channel: impl IntoId,
        message: impl IntoId,
    ) -> Result<(), Failure> {
        match self
            .execute(Command::MarkRead {
                channel: channel.into_id(),
                message: message.into_id(),
                request: self.request_id(),
                manual: true,
                mention_count: None,
            })
            .await
        {
            Event::ReadState(read_state::Event::Result { result, .. }) => result,
            other => Err(unexpected(other)),
        }
    }

    /// Joins a server by invite code. A captcha demand surfaces as
    /// `Err(Failure::Challenged)`; solving it is not automated.
    pub async fn join_invite(&self, code: &str) -> Result<model::JoinedTarget, Failure> {
        match self
            .execute(Command::JoinInvite {
                code: code.to_owned(),
                request: self.request_id(),
                captcha: None,
            })
            .await
        {
            Event::JoinInvite { result, .. } => result,
            Event::InviteChallenge { .. } => Err(Failure::Challenged),
            other => Err(unexpected(other)),
        }
    }
}

/// A running gateway connection.
pub struct Connection {
    events: mpsc::UnboundedReceiver<Event>,
    task: JoinHandle<()>,
}

impl Connection {
    /// Next event, or `None` once the gateway has ended (after a final `Event::Failure`).
    pub async fn next(&mut self) -> Option<Event> {
        self.events.recv().await
    }

    /// Stops the gateway task.
    pub fn close(self) {
        self.task.abort();
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn unexpected(event: Event) -> Failure {
    match event {
        Event::Failure(f) => f,
        _ => Failure::ProtocolAt("unexpected answer to command"),
    }
}

/// `"👍"` or `"name:123456"`.
fn parse_emoji(emoji: &str) -> Option<ReactionEmoji> {
    let parsed = match emoji.rsplit_once(':') {
        Some((name, id)) if !name.is_empty() => ReactionEmoji {
            id: Some(Id(id.parse().ok().filter(|n| *n != 0)?)),
            name: Some(name.trim_start_matches(':').to_owned()),
        },
        _ => ReactionEmoji {
            id: None,
            name: Some(emoji.to_owned()),
        },
    };
    parsed.valid().then_some(parsed)
}

/// Ids may be given as [`Id`] or as a plain `u64`.
pub trait IntoId {
    fn into_id(self) -> Id;
}
impl IntoId for Id {
    fn into_id(self) -> Id {
        self
    }
}
impl IntoId for u64 {
    fn into_id(self) -> Id {
        Id(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emoji_parsing() {
        let unicode = parse_emoji("👍").unwrap();
        assert_eq!(unicode.id, None);
        assert_eq!(unicode.name.as_deref(), Some("👍"));
        let custom = parse_emoji("party:123456789").unwrap();
        assert_eq!(custom.id, Some(Id(123456789)));
        assert_eq!(custom.name.as_deref(), Some("party"));
        assert!(parse_emoji("bad:0").is_none());
        assert!(parse_emoji("").is_none());
    }

    #[test]
    fn tokens_are_validated_by_engine() {
        assert!(SessionSecret::from_owner_input("short".into()).is_err());
        assert!(SessionSecret::from_owner_input("Bot abcdefghijklmnopqrstuvwxyz".into()).is_err());
        let quoted = format!("\"{}\"", "a".repeat(30));
        assert_eq!(
            SessionSecret::from_owner_input(quoted).unwrap().expose(),
            "a".repeat(30)
        );
    }
}
