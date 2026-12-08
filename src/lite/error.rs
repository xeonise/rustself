use serde_json::Value;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("http transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("discord api error {status} (code {code:?}): {message}")]
    Api {
        status: u16,
        code: Option<u64>,
        message: String,
        body: Value,
    },
    /// Discord demands a captcha. Solving it is out of scope; `body` carries the challenge
    /// (`captcha_sitekey`, `captcha_rqdata`, ...) so the caller can hand it to a solver.
    #[error("discord requires a captcha")]
    Captcha { body: Value },
    #[error("rate limited for too long (retry_after = {0}s)")]
    RateLimited(f64),
    #[error("the token was rejected (401 / gateway close 4004)")]
    InvalidToken,
    #[error("gateway error: {0}")]
    Gateway(String),
    #[error("gateway closed with code {0}")]
    GatewayClosed(u16),
    #[error("invalid input: {0}")]
    Invalid(String),
}
