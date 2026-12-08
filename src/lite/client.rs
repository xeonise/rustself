use std::future::Future;

use tokio::sync::mpsc;

use crate::lite::{
    error::Result,
    events::Event,
    fingerprint::Identity,
    gateway::{self, GatewayConfig, GatewayControl, GatewayHandle},
    http::Http,
    models::User,
};

/// Entry point: one account, one REST client, one gateway connection.
#[derive(Clone)]
pub struct Client {
    http: Http,
    cfg: GatewayConfig,
}

impl Client {
    pub fn new(token: impl Into<String>) -> Result<Self> {
        Ok(Self {
            http: Http::new(token, Identity::default())?,
            cfg: GatewayConfig::default(),
        })
    }

    pub fn from_parts(http: Http, cfg: GatewayConfig) -> Self {
        Self { http, cfg }
    }

    pub fn with_gateway_config(mut self, cfg: GatewayConfig) -> Self {
        self.cfg = cfg;
        self
    }

    pub fn http(&self) -> &Http {
        &self.http
    }

    /// Opens the gateway. Events arrive through [`Connection::next`].
    pub fn connect(&self) -> Connection {
        let (handle, events) = gateway::connect(&self.http, self.cfg.clone());
        Connection { events, handle }
    }

    /// Runs `handler` for every event until the gateway gives up or the handler returns `false`.
    ///
    /// ```no_run
    /// # async fn f() -> rustself::lite::Result<()> {
    /// use rustself::lite::{Client, Event};
    /// let client = Client::new(std::env::var("DISCORD_TOKEN").unwrap())?;
    /// client.run(|ctx, event| async move {
    ///     if let Event::MessageCreate(m) = event {
    ///         if m.content == "!ping" { let _ = ctx.http.reply(&m, "pong").await; }
    ///     }
    ///     true
    /// }).await
    /// # }
    /// ```
    pub async fn run<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(Context, Event) -> Fut,
        Fut: Future<Output = bool>,
    {
        let mut conn = self.connect();
        let mut ctx = Context {
            http: self.http.clone(),
            gateway: conn.handle.control(),
            me: None,
        };
        let mut result = Ok(());
        while let Some(event) = conn.next().await {
            if let Event::Ready(r) = &event {
                ctx.me = Some(r.user.clone());
            }
            if let Event::Fatal(msg) = &event {
                result = Err(crate::lite::Error::Gateway(msg.clone()));
            }
            if !handler(ctx.clone(), event).await {
                break;
            }
        }
        conn.close().await;
        result
    }
}

/// Passed to event handlers.
#[derive(Clone)]
pub struct Context {
    pub http: Http,
    pub gateway: GatewayControl,
    /// The logged-in user, known after READY.
    pub me: Option<User>,
}

pub struct Connection {
    events: mpsc::Receiver<Event>,
    handle: GatewayHandle,
}

impl Connection {
    pub async fn next(&mut self) -> Option<Event> {
        self.events.recv().await
    }

    pub fn control(&self) -> GatewayControl {
        self.handle.control()
    }

    pub async fn close(self) {
        self.handle.shutdown().await;
    }
}
