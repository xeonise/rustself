//! End-to-end tests against local mock REST + gateway servers (no network, no token).

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use flate2::{Compress, Compression, FlushCompress};
use futures_util::{SinkExt, StreamExt};
use rustself::lite::{Client, Event, GatewayConfig, Http, Identity, MessageBuilder};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as Ws;

#[derive(Default)]
struct Rest {
    seen: Mutex<Vec<(String, Value)>>,
    hits: AtomicUsize,
}

async fn send_handler(
    State(rest): State<Arc<Rest>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    // first call is rate limited, the client must wait and retry
    if rest.hits.fetch_add(1, Ordering::SeqCst) == 0 {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({"message":"slow down","retry_after":0.05,"global":false})),
        );
    }
    let auth = headers["authorization"].to_str().unwrap().to_string();
    assert!(headers.contains_key("x-super-properties"));
    assert!(
        headers["user-agent"].to_str().unwrap().contains("discord/"),
        "desktop user agent expected"
    );
    rest.seen.lock().unwrap().push((auth, body.clone()));
    (
        StatusCode::OK,
        Json(json!({"id":"900","channel_id":"2","content":body["content"]})),
    )
}

async fn spawn_rest() -> (String, Arc<Rest>) {
    let rest = Arc::new(Rest::default());
    let app = Router::new()
        .route("/channels/{id}/messages", post(send_handler))
        .with_state(rest.clone());
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (format!("http://{addr}"), rest)
}

struct Wire {
    ws: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    z: Option<Compress>,
}

impl Wire {
    async fn send(&mut self, v: Value) {
        let text = v.to_string();
        let msg = match &mut self.z {
            Some(z) => {
                let mut out = Vec::with_capacity(text.len() + 64);
                z.compress_vec(text.as_bytes(), &mut out, FlushCompress::Sync)
                    .unwrap();
                Ws::Binary(out.into())
            }
            None => Ws::Text(text.into()),
        };
        self.ws.send(msg).await.unwrap();
    }
    async fn recv(&mut self) -> Value {
        loop {
            match self.ws.next().await.unwrap().unwrap() {
                Ws::Text(t) => return serde_json::from_str(t.as_str()).unwrap(),
                _ => continue,
            }
        }
    }
}

/// Mock gateway. Connection 1: HELLO -> IDENTIFY -> READY -> MESSAGE_CREATE, then drops.
/// Connection 2 must RESUME (same session, seq 2), gets RESUMED + another message.
async fn spawn_gateway(compress: bool, log: Arc<Mutex<Vec<Value>>>) -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        for conn in 0..2 {
            let (tcp, _) = l.accept().await.unwrap();
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let mut w = Wire {
                ws,
                z: compress.then(|| Compress::new(Compression::default(), true)),
            };
            w.send(json!({"op":10,"d":{"heartbeat_interval":30000}}))
                .await;
            let first = w.recv().await;
            log.lock().unwrap().push(first.clone());
            if conn == 0 {
                assert_eq!(first["op"], 2, "first connection must IDENTIFY");
                w.send(json!({"op":0,"s":1,"t":"READY","d":{
                    "user":{"id":"1","username":"me"},
                    "session_id":"sess-1",
                    "resume_gateway_url": format!("ws://{addr}"),
                    "guilds":[]}}))
                    .await;
                w.send(json!({"op":0,"s":2,"t":"MESSAGE_CREATE","d":{
                    "id":"10","channel_id":"2","content":"!ping",
                    "author":{"id":"5","username":"friend"}}}))
                    .await;
                tokio::time::sleep(Duration::from_millis(200)).await;
                drop(w); // abrupt drop -> client must reconnect and resume
            } else {
                assert_eq!(first["op"], 6, "second connection must RESUME");
                assert_eq!(first["d"]["session_id"], "sess-1");
                assert_eq!(first["d"]["seq"], 2);
                w.send(json!({"op":0,"s":3,"t":"RESUMED","d":{}})).await;
                w.send(json!({"op":0,"s":4,"t":"SOMETHING_NEW","d":{"x":1}}))
                    .await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    });
    format!("ws://{addr}")
}

async fn run_case(compress: bool) {
    let (api, rest) = spawn_rest().await;
    let log = Arc::new(Mutex::new(vec![]));
    let gw = spawn_gateway(compress, log.clone()).await;

    let http = Http::with_base_url("  \"my.token\" ", Identity::default(), api).unwrap();
    let client = Client::from_parts(
        http,
        GatewayConfig {
            url: gw,
            compress,
            ..Default::default()
        },
    );

    let mut conn = client.connect();
    let mut kinds = vec![];
    let collect = async {
        while let Some(ev) = conn.next().await {
            match ev {
                Event::Ready(r) => {
                    assert_eq!(r.user.username, "me");
                    kinds.push("ready");
                }
                Event::MessageCreate(m) => {
                    assert_eq!(m.author.as_ref().unwrap().username, "friend");
                    // answer through REST; the mock rate limits the first attempt
                    let sent = client
                        .http()
                        .send(
                            &m.channel_id,
                            MessageBuilder::new("pong").reply_to(m.id.clone()),
                        )
                        .await
                        .unwrap();
                    assert_eq!(sent.content, "pong");
                    kinds.push("message");
                }
                Event::Disconnected => kinds.push("disconnected"),
                Event::Resumed => kinds.push("resumed"),
                Event::Raw { name, .. } => {
                    assert_eq!(name, "SOMETHING_NEW");
                    kinds.push("raw");
                    break;
                }
                Event::Fatal(e) => panic!("fatal: {e}"),
                _ => {}
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), collect)
        .await
        .expect("timed out");
    conn.close().await;

    assert_eq!(
        kinds,
        ["ready", "message", "disconnected", "resumed", "raw"]
    );

    // IDENTIFY carried the cleaned token and desktop properties
    let first = log.lock().unwrap()[0].clone();
    assert_eq!(first["d"]["token"], "my.token");
    assert_eq!(first["d"]["properties"]["browser"], "Discord Client");
    assert_eq!(first["d"]["capabilities"], 1_734_653);

    // REST: retried after 429, authorization is the bare token, reply reference present
    assert_eq!(rest.hits.load(Ordering::SeqCst), 2);
    let seen = rest.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "my.token");
    assert_eq!(seen[0].1["message_reference"]["message_id"], "10");
    assert_eq!(seen[0].1["content"], "pong");
}

#[tokio::test(flavor = "multi_thread")]
async fn identify_resume_and_rest_plain() {
    run_case(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn identify_resume_and_rest_zlib_stream() {
    run_case(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_token_close_is_fatal() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        let (tcp, _) = l.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        let mut w = Wire { ws, z: None };
        w.send(json!({"op":10,"d":{"heartbeat_interval":30000}}))
            .await;
        let _ = w.recv().await;
        use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
        w.ws.close(Some(CloseFrame {
            code: CloseCode::from(4004),
            reason: "".into(),
        }))
        .await
        .unwrap();
    });
    let http = Http::with_base_url("t", Identity::default(), "http://127.0.0.1:1").unwrap();
    let client = Client::from_parts(
        http,
        GatewayConfig {
            url: format!("ws://{addr}"),
            compress: false,
            ..Default::default()
        },
    );
    let mut conn = client.connect();
    let ev = tokio::time::timeout(Duration::from_secs(10), conn.next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(ev, Event::Fatal(ref m) if m.contains("token")),
        "{ev:?}"
    );
    assert!(conn.next().await.is_none(), "stream ends after fatal");
}
