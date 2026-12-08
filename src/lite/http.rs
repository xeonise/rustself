//! REST client for Discord API v9 using the user-account (desktop client) identity.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use reqwest::{Method, StatusCode, header::HeaderMap};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::lite::{
    error::{Error, Result},
    fingerprint::{self, Identity},
    models::*,
};

pub const API_BASE: &str = "https://discord.com/api/v9";
/// Longest single 429 wait that is honoured automatically.
const MAX_AUTO_WAIT: Duration = Duration::from_secs(60);
const MAX_RETRIES: usize = 3;

#[derive(Clone)]
pub struct Http {
    inner: Arc<Inner>,
}

struct Inner {
    client: reqwest::Client,
    token: String,
    base: String,
    identity: Mutex<Identity>,
    /// route bucket -> earliest instant the next request may be sent
    blocked_until: Mutex<HashMap<String, Instant>>,
}

impl Http {
    pub fn new(token: impl Into<String>, identity: Identity) -> Result<Self> {
        Self::with_base_url(token, identity, API_BASE)
    }

    /// Same as [`Http::new`] but against another API origin (tests, proxies).
    pub fn with_base_url(
        token: impl Into<String>,
        identity: Identity,
        base: impl Into<String>,
    ) -> Result<Self> {
        let client = reqwest::Client::builder()
            .user_agent(identity.user_agent())
            .timeout(Duration::from_secs(30))
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                token: token.into().trim().trim_matches('"').to_string(),
                base: base.into().trim_end_matches('/').to_string(),
                identity: Mutex::new(identity),
                blocked_until: Mutex::new(HashMap::new()),
            }),
        })
    }

    pub fn identity(&self) -> Identity {
        self.inner.identity.lock().unwrap().clone()
    }

    pub(crate) fn token(&self) -> &str {
        &self.inner.token
    }

    /// Reads the current web build number from discord.com/app and uses it from now on.
    /// Call it once before connecting, so REST and the gateway report the same current build.
    pub async fn refresh_build_number(&self) -> Result<u64> {
        let page = self
            .inner
            .client
            .get("https://discord.com/app")
            .header("accept", "text/html,application/xhtml+xml,*/*;q=0.8")
            .header("sec-fetch-dest", "document")
            .header("sec-fetch-mode", "navigate")
            .header("sec-fetch-site", "none")
            .send()
            .await?
            .text()
            .await?;
        let n = fingerprint::parse_build_number(&page)
            .ok_or_else(|| Error::Invalid("BUILD_NUMBER not found on discord.com/app".into()))?;
        let mut id = self.inner.identity.lock().unwrap();
        id.client_build_number = id.client_build_number.max(n);
        Ok(id.client_build_number)
    }

    fn headers(&self) -> HeaderMap {
        let id = self.identity();
        let mut h = HeaderMap::new();
        let mut put = |k: &'static str, v: &str| {
            if let Ok(v) = v.parse() {
                h.insert(k, v);
            }
        };
        put("authorization", &self.inner.token);
        put("x-super-properties", &id.super_properties());
        put("x-discord-locale", &id.locale);
        put("x-discord-timezone", &id.timezone);
        put("accept-language", &format!("{},en;q=0.9", id.locale));
        put("accept", "*/*");
        put("origin", "https://discord.com");
        put("referer", "https://discord.com/channels/@me");
        put("x-debug-options", "bugReporterEnabled");
        put("sec-fetch-dest", "empty");
        put("sec-fetch-mode", "cors");
        put("sec-fetch-site", "same-origin");
        for (k, v) in id.client_hints() {
            put(k, &v);
        }
        h
    }

    /// Rate-limit bucket key: ids are collapsed except the "major" ones after
    /// `channels` / `guilds` / `webhooks`.
    fn bucket(method: &Method, path: &str) -> String {
        let path = path.split('?').next().unwrap_or(path);
        let mut out = format!("{method} ");
        let mut prev_major = false;
        for seg in path.split('/').filter(|s| !s.is_empty()) {
            out.push('/');
            if !prev_major && seg.bytes().all(|b| b.is_ascii_digit()) {
                out.push_str(":id");
            } else {
                out.push_str(seg);
            }
            prev_major = matches!(seg, "channels" | "guilds" | "webhooks");
        }
        out
    }

    async fn wait_bucket(&self, key: &str) {
        let until = self.inner.blocked_until.lock().unwrap().get(key).copied();
        if let Some(t) = until {
            let now = Instant::now();
            if t > now {
                tokio::time::sleep(t - now).await;
            }
        }
    }

    fn learn_bucket(&self, key: &str, headers: &HeaderMap) {
        let get = |n: &str| headers.get(n).and_then(|v| v.to_str().ok());
        if get("x-ratelimit-remaining") == Some("0")
            && let Some(reset) = get("x-ratelimit-reset-after").and_then(|s| s.parse::<f64>().ok())
        {
            self.inner.blocked_until.lock().unwrap().insert(
                key.to_string(),
                Instant::now() + Duration::from_secs_f64(reset.clamp(0.0, 600.0)),
            );
        }
    }

    /// Low-level request returning the JSON body (`Value::Null` for empty bodies).
    /// This is the escape hatch for any endpoint the typed helpers don't cover.
    pub async fn request(&self, method: Method, path: &str, body: Option<Value>) -> Result<Value> {
        self.request_inner(method, path, body, None).await
    }

    async fn request_inner(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        multipart: Option<Box<dyn Fn() -> reqwest::multipart::Form + Send + Sync>>,
    ) -> Result<Value> {
        let url = format!("{}{}", self.inner.base, path);
        let key = Self::bucket(&method, path);
        for attempt in 0..=MAX_RETRIES {
            self.wait_bucket(&key).await;
            let mut req = self
                .inner
                .client
                .request(method.clone(), &url)
                .headers(self.headers());
            if let Some(form) = &multipart {
                req = req.multipart(form());
            } else if let Some(b) = &body {
                req = req.json(b);
            }
            let resp = req.send().await?;
            let status = resp.status();
            let headers = resp.headers().clone();
            self.learn_bucket(&key, &headers);
            let text = resp.text().await?;
            let value: Value = if text.is_empty() {
                Value::Null
            } else {
                serde_json::from_str(&text).unwrap_or(Value::String(text))
            };

            if status.is_success() {
                return Ok(value);
            }
            if status == StatusCode::TOO_MANY_REQUESTS {
                let retry_after = value["retry_after"].as_f64().or_else(|| {
                    headers
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse().ok())
                });
                match retry_after {
                    Some(s)
                        if attempt < MAX_RETRIES
                            && Duration::from_secs_f64(s.clamp(0.0, 3600.0)) <= MAX_AUTO_WAIT =>
                    {
                        tracing::warn!("rate limited on {key}, sleeping {s}s");
                        tokio::time::sleep(
                            Duration::from_secs_f64(s.max(0.0)) + Duration::from_millis(50),
                        )
                        .await;
                        continue;
                    }
                    Some(s) => return Err(Error::RateLimited(s)),
                    None => return Err(Error::RateLimited(0.0)),
                }
            }
            if status == StatusCode::UNAUTHORIZED {
                return Err(Error::InvalidToken);
            }
            if value.get("captcha_key").is_some() {
                return Err(Error::Captcha { body: value });
            }
            return Err(Error::Api {
                status: status.as_u16(),
                code: value["code"].as_u64(),
                message: value["message"].as_str().unwrap_or("").to_string(),
                body: value,
            });
        }
        Err(Error::RateLimited(0.0))
    }

    async fn typed<T: DeserializeOwned>(&self, v: Result<Value>) -> Result<T> {
        Ok(serde_json::from_value(v?)?)
    }

    // ----- users -----

    pub async fn get_me(&self) -> Result<User> {
        let v = self.request(Method::GET, "/users/@me", None).await;
        self.typed(v).await
    }

    pub async fn get_user(&self, id: &str) -> Result<User> {
        let v = self
            .request(Method::GET, &format!("/users/{id}"), None)
            .await;
        self.typed(v).await
    }

    /// Opens (or returns the existing) DM channel with a user.
    pub async fn create_dm(&self, user_id: &str) -> Result<Channel> {
        let v = self
            .request(
                Method::POST,
                "/users/@me/channels",
                Some(json!({"recipients": [user_id]})),
            )
            .await;
        self.typed(v).await
    }

    pub async fn get_guilds(&self) -> Result<Vec<Guild>> {
        let v = self
            .request(Method::GET, "/users/@me/guilds?with_counts=false", None)
            .await;
        self.typed(v).await
    }

    pub async fn get_relationships(&self) -> Result<Value> {
        self.request(Method::GET, "/users/@me/relationships", None)
            .await
    }

    // ----- channels / guilds -----

    pub async fn get_channel(&self, id: &str) -> Result<Channel> {
        let v = self
            .request(Method::GET, &format!("/channels/{id}"), None)
            .await;
        self.typed(v).await
    }

    pub async fn get_guild_channels(&self, guild_id: &str) -> Result<Vec<Channel>> {
        let v = self
            .request(Method::GET, &format!("/guilds/{guild_id}/channels"), None)
            .await;
        self.typed(v).await
    }

    pub async fn get_private_channels(&self) -> Result<Vec<Channel>> {
        let v = self.request(Method::GET, "/users/@me/channels", None).await;
        self.typed(v).await
    }

    pub async fn leave_guild(&self, guild_id: &str) -> Result<()> {
        self.request(
            Method::DELETE,
            &format!("/users/@me/guilds/{guild_id}"),
            Some(json!({"lurking": false})),
        )
        .await
        .map(|_| ())
    }

    // ----- messages -----

    fn message_body(m: &MessageBuilder, channel_id: &str) -> Value {
        let mut body = json!({
            "mobile_network_type": "unknown",
            "content": m.content,
            "nonce": fingerprint::nonce(),
            "tts": m.tts,
            "flags": if m.silent { 1u64 << 12 } else { 0 },
        });
        if let Some(r) = &m.reply_to {
            body["message_reference"] = json!({"message_id": r, "channel_id": channel_id});
            if m.no_reply_ping {
                body["allowed_mentions"] =
                    json!({"parse": ["users", "roles", "everyone"], "replied_user": false});
            }
        }
        body
    }

    pub async fn send_message(&self, channel_id: &str, content: &str) -> Result<Message> {
        self.send(channel_id, MessageBuilder::new(content)).await
    }

    pub async fn send(&self, channel_id: &str, m: MessageBuilder) -> Result<Message> {
        if m.content.chars().count() > 4000 {
            return Err(Error::Invalid("content longer than 4000 characters".into()));
        }
        let body = Self::message_body(&m, channel_id);
        let v = self
            .request(
                Method::POST,
                &format!("/channels/{channel_id}/messages"),
                Some(body),
            )
            .await;
        self.typed(v).await
    }

    pub async fn reply(&self, to: &Message, content: &str) -> Result<Message> {
        self.send(
            &to.channel_id,
            MessageBuilder::new(content).reply_to(to.id.clone()),
        )
        .await
    }

    /// Sends a message with file attachments (`(filename, bytes)`).
    pub async fn send_files(
        &self,
        channel_id: &str,
        m: MessageBuilder,
        files: Vec<(String, Vec<u8>)>,
    ) -> Result<Message> {
        let mut body = Self::message_body(&m, channel_id);
        body["attachments"] = Value::Array(
            files
                .iter()
                .enumerate()
                .map(|(i, (name, _))| json!({"id": i, "filename": name}))
                .collect(),
        );
        let payload = body.to_string();
        let files = Arc::new(files);
        let build = {
            let files = files.clone();
            move || {
                let mut form = reqwest::multipart::Form::new().part(
                    "payload_json",
                    reqwest::multipart::Part::text(payload.clone())
                        .mime_str("application/json")
                        .unwrap(),
                );
                for (i, (name, data)) in files.iter().enumerate() {
                    form = form.part(
                        format!("files[{i}]"),
                        reqwest::multipart::Part::bytes(data.clone()).file_name(name.clone()),
                    );
                }
                form
            }
        };
        let v = self
            .request_inner(
                Method::POST,
                &format!("/channels/{channel_id}/messages"),
                None,
                Some(Box::new(build)),
            )
            .await;
        self.typed(v).await
    }

    pub async fn edit_message(
        &self,
        channel_id: &str,
        message_id: &str,
        content: &str,
    ) -> Result<Message> {
        let v = self
            .request(
                Method::PATCH,
                &format!("/channels/{channel_id}/messages/{message_id}"),
                Some(json!({"content": content})),
            )
            .await;
        self.typed(v).await
    }

    pub async fn delete_message(&self, channel_id: &str, message_id: &str) -> Result<()> {
        self.request(
            Method::DELETE,
            &format!("/channels/{channel_id}/messages/{message_id}"),
            None,
        )
        .await
        .map(|_| ())
    }

    pub async fn get_message(&self, channel_id: &str, message_id: &str) -> Result<Message> {
        // The user API has no single-message GET; `around` + `limit=1` is what the client uses.
        let msgs = self
            .get_messages(channel_id, 1, Some(History::Around(message_id.into())))
            .await?;
        msgs.into_iter()
            .find(|m| m.id == message_id)
            .ok_or_else(|| Error::Invalid("message not found".into()))
    }

    pub async fn get_messages(
        &self,
        channel_id: &str,
        limit: u8,
        position: Option<History>,
    ) -> Result<Vec<Message>> {
        let mut path = format!(
            "/channels/{channel_id}/messages?limit={}",
            limit.clamp(1, 100)
        );
        match position {
            Some(History::Before(id)) => path.push_str(&format!("&before={id}")),
            Some(History::After(id)) => path.push_str(&format!("&after={id}")),
            Some(History::Around(id)) => path.push_str(&format!("&around={id}")),
            None => {}
        }
        let v = self.request(Method::GET, &path, None).await;
        self.typed(v).await
    }

    pub async fn pin_message(&self, channel_id: &str, message_id: &str) -> Result<()> {
        self.request(
            Method::PUT,
            &format!("/channels/{channel_id}/pins/{message_id}"),
            None,
        )
        .await
        .map(|_| ())
    }

    pub async fn ack_message(&self, channel_id: &str, message_id: &str) -> Result<()> {
        self.request(
            Method::POST,
            &format!("/channels/{channel_id}/messages/{message_id}/ack"),
            Some(json!({"manual": true, "mention_count": 0})),
        )
        .await
        .map(|_| ())
    }

    pub async fn trigger_typing(&self, channel_id: &str) -> Result<()> {
        self.request(
            Method::POST,
            &format!("/channels/{channel_id}/typing"),
            None,
        )
        .await
        .map(|_| ())
    }

    // ----- reactions -----

    pub async fn add_reaction(
        &self,
        channel_id: &str,
        message_id: &str,
        emoji: &str,
    ) -> Result<()> {
        self.request(
            Method::PUT,
            &format!(
                "/channels/{channel_id}/messages/{message_id}/reactions/{}/@me?location=Message&type=0",
                encode_emoji(emoji)
            ),
            None,
        )
        .await
        .map(|_| ())
    }

    pub async fn remove_reaction(
        &self,
        channel_id: &str,
        message_id: &str,
        emoji: &str,
    ) -> Result<()> {
        self.request(
            Method::DELETE,
            &format!(
                "/channels/{channel_id}/messages/{message_id}/reactions/{}/0/@me?location=Message",
                encode_emoji(emoji)
            ),
            None,
        )
        .await
        .map(|_| ())
    }

    // ----- social -----

    pub async fn send_friend_request(&self, username: &str) -> Result<()> {
        self.request(
            Method::POST,
            "/users/@me/relationships",
            Some(json!({"username": username, "discriminator": null})),
        )
        .await
        .map(|_| ())
    }

    pub async fn remove_relationship(&self, user_id: &str) -> Result<()> {
        self.request(
            Method::DELETE,
            &format!("/users/@me/relationships/{user_id}"),
            None,
        )
        .await
        .map(|_| ())
    }

    /// Updates the "custom status" shown on the profile (REST side; persists across sessions).
    pub async fn set_custom_status(&self, text: Option<&str>) -> Result<()> {
        let body = match text {
            Some(t) => json!({"custom_status": {"text": t}}),
            None => json!({"custom_status": null}),
        };
        self.request(Method::PATCH, "/users/@me/settings", Some(body))
            .await
            .map(|_| ())
    }
}

/// Where to page message history from.
#[derive(Clone, Debug)]
pub enum History {
    Before(Snowflake),
    After(Snowflake),
    Around(Snowflake),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_keep_major_ids_only() {
        let b = |p| Http::bucket(&Method::GET, p);
        assert_eq!(
            b("/channels/123/messages/456"),
            "GET /channels/123/messages/:id"
        );
        assert_eq!(b("/users/789"), "GET /users/:id");
        assert_eq!(
            b("/channels/1/messages?limit=5"),
            "GET /channels/1/messages"
        );
    }
}
