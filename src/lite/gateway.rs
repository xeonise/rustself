//! Gateway (websocket) connection: zlib-stream decoding, IDENTIFY / RESUME, heartbeats and
//! automatic reconnects.

use std::time::Duration;

use flate2::{Decompress, FlushDecompress, Status};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{Instant, interval_at, timeout},
};
use tokio_tungstenite::tungstenite::{
    Message as Ws,
    client::IntoClientRequest,
    protocol::{CloseFrame, frame::coding::CloseCode},
};

use crate::lite::{
    error::{Error, Result},
    events::Event,
    fingerprint::Identity,
    http::Http,
};

pub const GATEWAY_URL: &str = "wss://gateway.discord.gg";

/// Identify capabilities of the desktop client after its first screen (taken from Serein's
/// recording of the desktop client).
pub const CAPABILITIES: u32 = 1_734_653;
const MAX_FRAME: usize = 128 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub url: String,
    /// `compress=zlib-stream`, like the official client.
    pub compress: bool,
    pub status: String,
    pub activities: Vec<Value>,
    pub afk: bool,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            url: GATEWAY_URL.into(),
            compress: true,
            status: "online".into(),
            activities: vec![],
            afk: false,
        }
    }
}

#[derive(Debug)]
pub enum Command {
    /// Opcode 3: update presence.
    Presence {
        status: String,
        activities: Vec<Value>,
        afk: bool,
    },
    /// Any raw gateway payload (`{"op": .., "d": ..}`).
    Raw(Value),
    Shutdown,
}

/// Cheap, cloneable remote control of a running gateway task.
#[derive(Clone)]
pub struct GatewayControl {
    cmd: mpsc::UnboundedSender<Command>,
}

pub struct GatewayHandle {
    control: GatewayControl,
    task: JoinHandle<()>,
}

impl std::ops::Deref for GatewayHandle {
    type Target = GatewayControl;
    fn deref(&self) -> &GatewayControl {
        &self.control
    }
}

impl GatewayHandle {
    pub fn control(&self) -> GatewayControl {
        self.control.clone()
    }

    /// Closes the connection and stops reconnecting.
    pub async fn shutdown(self) {
        let _ = self.control.cmd.send(Command::Shutdown);
        let _ = self.task.await;
    }
}

impl GatewayControl {
    pub fn set_presence(&self, status: &str, activities: Vec<Value>, afk: bool) {
        let _ = self.cmd.send(Command::Presence {
            status: status.into(),
            activities,
            afk,
        });
    }

    pub fn send_raw(&self, payload: Value) {
        let _ = self.cmd.send(Command::Raw(payload));
    }
}

/// Starts the gateway task and returns its handle plus the event stream.
pub fn connect(http: &Http, cfg: GatewayConfig) -> (GatewayHandle, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel(1024);
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let task = tokio::spawn(run(http.clone(), cfg, tx, cmd_rx));
    (
        GatewayHandle {
            control: GatewayControl { cmd: cmd_tx },
            task,
        },
        rx,
    )
}

#[derive(Default)]
struct State {
    session_id: Option<String>,
    resume_url: Option<String>,
    seq: Option<u64>,
    /// set once READY / RESUMED was seen on the current connection
    healthy: bool,
}

enum End {
    /// Reconnect; try RESUME if the state allows it.
    Retry,
    /// Reconnect with a fresh IDENTIFY.
    Reidentify,
    Fatal(Error),
    Shutdown,
}

async fn run(
    http: Http,
    cfg: GatewayConfig,
    tx: mpsc::Sender<Event>,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
) {
    let mut state = State::default();
    let mut presence = (cfg.status.clone(), cfg.activities.clone(), cfg.afk);
    let mut attempt: u32 = 0;
    loop {
        state.healthy = false;
        let end = session(&http, &cfg, &mut state, &mut presence, &tx, &mut cmd_rx).await;
        if state.healthy {
            attempt = 0;
        }
        match end {
            End::Shutdown => return,
            End::Fatal(e) => {
                let _ = tx.send(Event::Fatal(e.to_string())).await;
                return;
            }
            End::Reidentify => {
                state.session_id = None;
                state.seq = None;
            }
            End::Retry => {}
        }
        if tx.send(Event::Disconnected).await.is_err() {
            return;
        }
        // 1s, 2s, 4s ... capped at 60s, always at least a second between identifies.
        let delay = Duration::from_secs((1u64 << attempt.min(6)).min(60));
        attempt += 1;
        tracing::info!("gateway reconnecting in {delay:?}");
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            cmd = cmd_rx.recv() => match cmd {
                None | Some(Command::Shutdown) => return,
                Some(Command::Presence { status, activities, afk }) => presence = (status, activities, afk),
                Some(Command::Raw(_)) => {}
            }
        }
    }
}

/// zlib-stream aware frame decoder.
pub(crate) struct Decoder {
    zlib: Option<(Decompress, Vec<u8>)>,
}

impl Decoder {
    pub(crate) fn new(compress: bool) -> Self {
        Self {
            zlib: compress.then(|| (Decompress::new(true), Vec::new())),
        }
    }

    pub(crate) fn decode(&mut self, msg: Ws) -> Result<Option<Value>> {
        match msg {
            Ws::Text(t) => Ok(Some(serde_json::from_str(t.as_str())?)),
            Ws::Binary(b) => {
                let Some((dec, buf)) = &mut self.zlib else {
                    return Ok(Some(serde_json::from_slice(&b)?));
                };
                buf.extend_from_slice(&b);
                if buf.len() > MAX_FRAME {
                    return Err(Error::Gateway("frame too large".into()));
                }
                // A message ends with the zlib sync marker.
                if !buf.ends_with(&[0x00, 0x00, 0xff, 0xff]) {
                    return Ok(None);
                }
                let input = std::mem::take(buf);
                let mut out = Vec::with_capacity(input.len() * 4);
                let start = dec.total_in();
                loop {
                    let consumed = (dec.total_in() - start) as usize;
                    if consumed >= input.len() {
                        break;
                    }
                    out.reserve(32 * 1024);
                    let status = dec
                        .decompress_vec(&input[consumed..], &mut out, FlushDecompress::Sync)
                        .map_err(|e| Error::Gateway(format!("zlib: {e}")))?;
                    if out.len() > MAX_FRAME {
                        return Err(Error::Gateway("decompressed frame too large".into()));
                    }
                    if matches!(status, Status::StreamEnd) {
                        break;
                    }
                }
                Ok(Some(serde_json::from_slice(&out)?))
            }
            _ => Ok(None),
        }
    }
}

fn ws_url(base: &str, compress: bool) -> String {
    let base = base.trim_end_matches('/');
    let q = if compress {
        "v=9&encoding=json&compress=zlib-stream"
    } else {
        "v=9&encoding=json"
    };
    format!("{base}/?{q}")
}

fn identify_payload(token: &str, id: &Identity, presence: &(String, Vec<Value>, bool)) -> Value {
    json!({
        "op": 2,
        "d": {
            "token": token,
            "capabilities": CAPABILITIES,
            "properties": id.identify_properties(),
            "presence": {"status": presence.0, "since": 0, "activities": presence.1, "afk": presence.2},
            "compress": false,
            "client_state": {"guild_versions": {}},
        }
    })
}

async fn session(
    http: &Http,
    cfg: &GatewayConfig,
    state: &mut State,
    presence: &mut (String, Vec<Value>, bool),
    tx: &mpsc::Sender<Event>,
    cmd_rx: &mut mpsc::UnboundedReceiver<Command>,
) -> End {
    let can_resume = state.session_id.is_some() && state.seq.is_some();
    let base = if can_resume {
        state.resume_url.clone().unwrap_or_else(|| cfg.url.clone())
    } else {
        cfg.url.clone()
    };
    let identity = http.identity();
    let mut req = match ws_url(&base, cfg.compress).into_client_request() {
        Ok(r) => r,
        Err(e) => return End::Fatal(Error::Gateway(format!("bad gateway url: {e}"))),
    };
    if let Ok(v) = "https://discord.com".parse() {
        req.headers_mut().insert("origin", v);
    }
    if let Ok(v) = identity.user_agent().parse() {
        req.headers_mut().insert("user-agent", v);
    }

    let mut ws = match timeout(
        Duration::from_secs(15),
        tokio_tungstenite::connect_async(req),
    )
    .await
    {
        Ok(Ok((ws, _))) => ws,
        Ok(Err(e)) => {
            tracing::warn!("gateway connect failed: {e}");
            return End::Retry;
        }
        Err(_) => {
            tracing::warn!("gateway connect timed out");
            return End::Retry;
        }
    };
    let mut decoder = Decoder::new(cfg.compress);

    // --- HELLO ---
    let interval_ms = loop {
        match timeout(Duration::from_secs(20), ws.next()).await {
            Ok(Some(Ok(msg))) => match decoder.decode(msg) {
                Ok(Some(v)) if v["op"] == 10 => {
                    let ms = v["d"]["heartbeat_interval"].as_u64().unwrap_or(0);
                    if !(1000..=120_000).contains(&ms) {
                        return End::Retry;
                    }
                    break ms;
                }
                Ok(_) => continue,
                Err(e) => {
                    tracing::warn!("gateway decode error: {e}");
                    return End::Retry;
                }
            },
            _ => return End::Retry,
        }
    };

    // --- IDENTIFY / RESUME ---
    let hello = if can_resume {
        json!({"op": 6, "d": {
            "token": http.token(),
            "session_id": state.session_id,
            "seq": state.seq,
        }})
    } else {
        identify_payload(http.token(), &identity, presence)
    };
    if ws.send(Ws::Text(hello.to_string().into())).await.is_err() {
        return End::Retry;
    }

    let interval = Duration::from_millis(interval_ms);
    let first = Instant::now() + interval.mul_f64(rand_unit());
    let mut timer = interval_at(first, interval);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut acked = true;

    let beat = |seq: Option<u64>| json!({"op": 1, "d": seq}).to_string();

    loop {
        tokio::select! {
            _ = timer.tick() => {
                if !acked {
                    tracing::warn!("heartbeat not acknowledged; reconnecting");
                    let _ = ws.close(Some(CloseFrame { code: CloseCode::Restart, reason: "".into() })).await;
                    return End::Retry;
                }
                acked = false;
                if ws.send(Ws::Text(beat(state.seq).into())).await.is_err() {
                    return End::Retry;
                }
            }
            cmd = cmd_rx.recv() => match cmd {
                None | Some(Command::Shutdown) => {
                    let _ = ws.close(Some(CloseFrame { code: CloseCode::Normal, reason: "".into() })).await;
                    return End::Shutdown;
                }
                Some(Command::Presence { status, activities, afk }) => {
                    *presence = (status.clone(), activities.clone(), afk);
                    let p = json!({"op": 3, "d": {"status": status, "since": 0, "activities": activities, "afk": afk}});
                    if ws.send(Ws::Text(p.to_string().into())).await.is_err() { return End::Retry; }
                }
                Some(Command::Raw(v)) => {
                    if ws.send(Ws::Text(v.to_string().into())).await.is_err() { return End::Retry; }
                }
            },
            msg = ws.next() => {
                let msg = match msg {
                    None => return End::Retry,
                    Some(Err(e)) => { tracing::warn!("gateway read error: {e}"); return End::Retry; }
                    Some(Ok(m)) => m,
                };
                if let Ws::Close(frame) = &msg {
                    let code = frame.as_ref().map(|f| u16::from(f.code));
                    return close_action(code);
                }
                let v = match decoder.decode(msg) {
                    Ok(Some(v)) => v,
                    Ok(None) => continue,
                    Err(e) => { tracing::warn!("gateway decode error: {e}"); return End::Retry; }
                };
                match v["op"].as_u64() {
                    Some(0) => {
                        if let Some(s) = v["s"].as_u64() { state.seq = Some(s); }
                        let name = v["t"].as_str().unwrap_or("").to_string();
                        let data = v["d"].clone();
                        if name == "READY" {
                            state.session_id = data["session_id"].as_str().map(str::to_string);
                            state.resume_url = data["resume_gateway_url"].as_str().map(str::to_string);
                            state.healthy = true;
                        } else if name == "RESUMED" {
                            state.healthy = true;
                        }
                        if let Some(ev) = Event::from_dispatch(&name, data)
                            && tx.send(ev).await.is_err() { return End::Shutdown; }
                    }
                    Some(1) => {
                        if ws.send(Ws::Text(beat(state.seq).into())).await.is_err() { return End::Retry; }
                    }
                    Some(7) => return End::Retry,
                    Some(9) => {
                        let resumable = v["d"].as_bool().unwrap_or(false);
                        tokio::time::sleep(Duration::from_millis(1000 + (rand_unit() * 4000.0) as u64)).await;
                        return if resumable { End::Retry } else { End::Reidentify };
                    }
                    Some(11) => acked = true,
                    _ => {}
                }
            }
        }
    }
}

/// What to do after the server closed the socket with `code`.
fn close_action(code: Option<u16>) -> End {
    match code {
        Some(4004) => End::Fatal(Error::InvalidToken),
        // 4003 not authenticated, 4005 already authenticated, 4007 invalid seq, 4009 timed out
        Some(4003 | 4005 | 4007 | 4009) => End::Reidentify,
        // 4015: too many user-account sessions (unofficial). 4010-4014: bad/forbidden config.
        Some(c @ (4010..=4015)) => End::Fatal(Error::GatewayClosed(c)),
        _ => End::Retry,
    }
}

fn rand_unit() -> f64 {
    let b = uuid::Uuid::new_v4().as_u128();
    (b % 10_000) as f64 / 10_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compress, Compression, FlushCompress};

    fn compress_frame(c: &mut Compress, text: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(text.len() + 64);
        c.compress_vec(text.as_bytes(), &mut out, FlushCompress::Sync)
            .unwrap();
        out
    }

    #[test]
    fn zlib_stream_keeps_dictionary_across_frames_and_chunks() {
        let mut c = Compress::new(Compression::default(), true);
        let one = r#"{"op":10,"d":{"heartbeat_interval":41250}}"#;
        let two = r#"{"op":0,"t":"MESSAGE_CREATE","s":1,"d":{"content":"hello hello hello"}}"#;
        let f1 = compress_frame(&mut c, one);
        let f2 = compress_frame(&mut c, two);
        assert!(f1.ends_with(&[0, 0, 0xff, 0xff]));

        let mut d = Decoder::new(true);
        let v1 = d.decode(Ws::Binary(f1.into())).unwrap().unwrap();
        assert_eq!(v1["d"]["heartbeat_interval"], 41250);
        // the second message arrives split in two websocket frames
        let mid = f2.len() / 2;
        assert!(
            d.decode(Ws::Binary(f2[..mid].to_vec().into()))
                .unwrap()
                .is_none()
        );
        let v2 = d
            .decode(Ws::Binary(f2[mid..].to_vec().into()))
            .unwrap()
            .unwrap();
        assert_eq!(v2["t"], "MESSAGE_CREATE");
    }

    #[test]
    fn plain_text_frames() {
        let mut d = Decoder::new(false);
        let v = d.decode(Ws::Text(r#"{"op":11}"#.into())).unwrap().unwrap();
        assert_eq!(v["op"], 11);
    }

    #[test]
    fn close_codes() {
        assert!(matches!(
            close_action(Some(4004)),
            End::Fatal(Error::InvalidToken)
        ));
        assert!(matches!(close_action(Some(4007)), End::Reidentify));
        assert!(matches!(close_action(Some(4015)), End::Fatal(_)));
        assert!(matches!(close_action(Some(1006)), End::Retry));
        assert!(matches!(close_action(None), End::Retry));
    }

    #[test]
    fn urls() {
        assert_eq!(
            ws_url("wss://gateway.discord.gg/", true),
            "wss://gateway.discord.gg/?v=9&encoding=json&compress=zlib-stream"
        );
        assert_eq!(ws_url("ws://x", false), "ws://x/?v=9&encoding=json");
    }
}
