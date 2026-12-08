//! Client identity ("super properties") that Discord's own desktop client sends on REST and
//! in the gateway IDENTIFY. Field names and order follow what Serein records from the real
//! desktop client; the values are plain data and can be overridden through [`Identity`].

use base64::Engine;
use serde_json::{Map, Value, json};

/// Web build reported until [`Identity::client_build_number`] is replaced
/// (see `Http::refresh_build_number`, which reads the current one from discord.com/app).
pub const FALLBACK_BUILD_NUMBER: u64 = 677_695;

#[derive(Clone, Debug)]
pub struct Identity {
    pub os: String,
    pub os_version: String,
    pub os_arch: String,
    pub client_version: String,
    pub electron_version: String,
    pub chromium_version: String,
    pub client_build_number: u64,
    pub system_locale: String,
    pub locale: String,
    pub timezone: String,
    pub launch_id: String,
}

impl Default for Identity {
    fn default() -> Self {
        let (os, os_version, client_version) = match std::env::consts::OS {
            "windows" => ("Windows", "10.0.22631".to_string(), "1.0.9269"),
            "macos" => ("Mac OS X", "24.5.0".to_string(), "0.0.423"),
            _ => (
                "Linux",
                std::fs::read_to_string("/proc/sys/kernel/osrelease")
                    .map(|s| s.trim().to_string())
                    .unwrap_or_else(|_| "6.8.0".into()),
                "1.0.170",
            ),
        };
        let arch = match std::env::consts::ARCH {
            "aarch64" => "arm64",
            _ => "x64",
        };
        Self {
            os: os.into(),
            os_version,
            os_arch: arch.into(),
            client_version: client_version.into(),
            electron_version: "44.10.2".into(),
            chromium_version: "152.0.7977.169".into(),
            client_build_number: FALLBACK_BUILD_NUMBER,
            system_locale: "en-US".into(),
            locale: "en-US".into(),
            timezone: "UTC".into(),
            launch_id: uuid::Uuid::new_v4().to_string(),
        }
    }
}

impl Identity {
    fn platform_token(&self) -> &'static str {
        match self.os.as_str() {
            "Windows" => "Windows NT 10.0; Win64; x64",
            "Mac OS X" => "Macintosh; Intel Mac OS X 10_15_7",
            _ => "X11; Linux x86_64",
        }
    }

    pub fn user_agent(&self) -> String {
        format!(
            "Mozilla/5.0 ({}) AppleWebKit/537.36 (KHTML, like Gecko) discord/{} Chrome/{} Electron/{} Safari/537.36",
            self.platform_token(),
            self.client_version,
            self.chromium_version,
            self.electron_version
        )
    }

    /// The decoded `X-Super-Properties` object (field order matters, hence `preserve_order`).
    pub fn properties(&self) -> Value {
        let mut m = Map::new();
        m.insert("os".into(), json!(self.os));
        m.insert("browser".into(), json!("Discord Client"));
        m.insert("release_channel".into(), json!("stable"));
        m.insert("client_version".into(), json!(self.client_version));
        m.insert("os_version".into(), json!(self.os_version));
        m.insert("os_version_is_release".into(), json!(true));
        m.insert("os_arch".into(), json!(self.os_arch));
        m.insert("app_arch".into(), json!(self.os_arch));
        m.insert("system_locale".into(), json!(self.system_locale));
        m.insert("has_client_mods".into(), json!(false));
        m.insert("client_launch_id".into(), json!(self.launch_id));
        m.insert("browser_user_agent".into(), json!(self.user_agent()));
        m.insert("browser_version".into(), json!(self.electron_version));
        m.insert(
            "client_build_number".into(),
            json!(self.client_build_number),
        );
        m.insert("client_event_source".into(), Value::Null);
        Value::Object(m)
    }

    /// `X-Super-Properties` header value.
    pub fn super_properties(&self) -> String {
        base64::engine::general_purpose::STANDARD.encode(self.properties().to_string())
    }

    /// Gateway `identify.d.properties`.
    pub fn identify_properties(&self) -> Value {
        let mut p = self.properties();
        let m = p.as_object_mut().unwrap();
        m.insert("client_heartbeat_session_id".into(), Value::Null);
        m.insert("client_app_state".into(), json!("focused"));
        m.insert("is_fast_connect".into(), json!(false));
        m.insert("gateway_connect_reasons".into(), json!("AppSkeleton"));
        p
    }

    pub fn client_hints(&self) -> [(&'static str, String); 3] {
        let platform = match self.os.as_str() {
            "Windows" => "Windows",
            "Mac OS X" => "macOS",
            _ => "Linux",
        };
        [
            (
                "sec-ch-ua",
                r#""Not?A_Brand";v="24", "Chromium";v="152""#.to_string(),
            ),
            ("sec-ch-ua-mobile", "?0".to_string()),
            ("sec-ch-ua-platform", format!("\"{platform}\"")),
        ]
    }
}

/// Reads `BUILD_NUMBER` out of the text of discord.com/app. Builds only go up and the number
/// must look plausible; anything else is refused.
pub fn parse_build_number(page: &str) -> Option<u64> {
    let (_, rest) = page.split_once("\"BUILD_NUMBER\":\"")?;
    let (digits, _) = rest.split_once('"')?;
    if digits.len() > 8 || digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits
        .parse::<u64>()
        .ok()
        .filter(|n| *n >= FALLBACK_BUILD_NUMBER)
}

const DISCORD_EPOCH_MS: u128 = 1_420_070_400_000;

/// Snowflake-shaped message nonce, like the official client's.
pub fn nonce() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let elapsed = ms.saturating_sub(DISCORD_EPOCH_MS) as u64;
    ((elapsed << 22) | (SEQ.fetch_add(1, Ordering::Relaxed) & 0x3F_FFFF)).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn super_properties_roundtrip_and_order() {
        let id = Identity::default();
        let raw = base64::engine::general_purpose::STANDARD
            .decode(id.super_properties())
            .unwrap();
        let text = String::from_utf8(raw).unwrap();
        assert!(text.starts_with(r#"{"os":"#));
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["browser"], "Discord Client");
        assert_eq!(v["client_build_number"], FALLBACK_BUILD_NUMBER);
        let keys: Vec<_> = v.as_object().unwrap().keys().take(3).collect();
        assert_eq!(keys, ["os", "browser", "release_channel"]);
    }

    #[test]
    fn build_number_parsing_is_strict() {
        let page = |v: &str| format!(r#"x"BUILD_NUMBER":"{v}","y""#);
        assert_eq!(parse_build_number(&page("700000")), Some(700_000));
        for bad in ["", "12", "-700000", "700000e9", "999999999999"] {
            assert_eq!(parse_build_number(&page(bad)), None, "{bad}");
        }
        assert_eq!(parse_build_number("nothing"), None);
    }

    #[test]
    fn nonces_are_unique_and_numeric() {
        let (a, b) = (nonce(), nonce());
        assert_ne!(a, b);
        assert!(a.bytes().all(|c| c.is_ascii_digit()));
    }
}
