# rustself

A **discord.py-self-style** toolkit in Rust for automating your own Discord *user account*.

> ⚠️ Automating a normal user account violates Discord's Terms of Service and can get the account
> restricted or banned. Use it only on your own account and at your own risk. Captchas are never
> solved automatically; they come back as an error / `Failure::Challenged`.

Two backends:

| | `full` (default) | `lite` (`--features lite`) |
|---|---|---|
| Engine | the workspace crates in `crates/`: `discord-api`, `discord-gateway`, `client-core`, `discord-protocol`, `model`, `session-cache` (origin: see [NOTICE.md](NOTICE.md)) | small reqwest + tungstenite implementation |
| TLS / HTTP2 | Chromium 152 fingerprint (`wreq` + BoringSSL), desktop headers, installation ID, live build number | plain rustls, desktop headers |
| Gateway | zlib-stream, desktop IDENTIFY, RESUME **and** fresh-session recovery budget, presence/AFK | zlib-stream, IDENTIFY, RESUME |
| API surface | the full command set (`Command` → `Event`): messages, edits, reactions, DMs, invites, profile, servers, roles, forums, polls, search, GIFs, stickers, interactions, … | ~25 typed REST calls + raw `request()` |
| Build | needs `cmake`, `clang`, `perl` (BoringSSL); first build ≈ 2–3 min | pure Rust |
| Tests | ~580 unit tests in the engine crates; **not run against live Discord** | mock REST + mock gateway end-to-end tests |

Rust **1.100.1** is pinned (`rust-toolchain.toml`).

## Full backend

```rust
use rustself::full::{Account, Event};

#[tokio::main]
async fn main() -> Result<(), rustself::full::Failure> {
    let account = Account::login(std::env::var("DISCORD_TOKEN").unwrap()).await?;
    account.run(|acct, event| async move {
        if let Event::Message(m) = &event {
            if m.content == "!ping" {
                let _ = acct.reply(m.channel, m.id, "pong").await;
            }
        }
        true // return false to stop
    }).await
}
```

`cargo run --example bot` is a self-command example (reacts only to your own messages).

* `Account::login` validates the token (`Bot …`/`Bearer …` are refused), learns the current web build
  number from discord.com/app and the device installation ID, like the desktop client.
* `account.connect()` / `account.run(..)` run the gateway; events are `client_core::Event`
  (`Event::Ready{..}`, `Event::Message(..)`, `Event::Patch(..)`, `Event::Delete{..}`, `Event::Typing(..)`,
  `Event::Reactions(..)`, presence, channel/guild changes, `Event::Failure(..)` as the last event, …).
* Typed helpers: `send`, `reply`, `edit`, `delete`, `pin`, `typing`, `history`, `react`, `open_dm`,
  `mark_read`, `join_invite`, `set_status`, `set_afk`, `reconnect`. Ids may be `u64` or `Id`.
* **Everything else:** build a `Command` and call `account.execute(command).await` — the whole REST
  surface (see `client_core::Command`). `account.api()` exposes the raw `DiscordApi`.

## Lite backend

`rustself::lite` — `Client`, `Http`, gateway with auto-reconnect/RESUME, typed REST helpers and
`Http::request(method, path, json)` for any endpoint. See `examples/lite_bot.rs`;
`cargo test --features lite` runs the mock-server end-to-end tests (IDENTIFY, zlib-stream, drop → RESUME,
429 retry, fatal close code).

## Layout

```
src/full.rs      facade over the engine crates      src/lite/   self-contained backend
crates/          engine: client-core, model, session-cache, discord-api, discord-gateway, discord-protocol
Cargo.toml       workspace root ([workspace.dependencies] for the crates, wreq/btls patches)
```

`cargo test --workspace --features lite` runs everything. Don't use `cargo fmt --all`: the engine crates are
formatted with tabs (no rustfmt.toml here) — use `cargo fmt -p rustself`.

## Status / caveats

* Nothing has been verified against live Discord (no token, and the build sandbox blocks Discord hosts).
  The engine's own note: *"Normal-user Identify remains live-unverified"*. Protocol shapes follow a recording
  of desktop client 0.0.423 (2026-11) and may drift.
* No voice, no captcha solving. The `lite` websocket does not honour proxy env vars.
* Third-party crates are fetched by cargo: crates.io, and the git revisions of `wreq`, `btls` and `wreq-util`
  (`[patch.crates-io]` in `Cargo.toml`).

## License

MIT OR Apache-2.0, see [LICENSE-MIT](LICENSE-MIT) and [LICENSE-APACHE](LICENSE-APACHE). The code in `crates/`
originates from a third-party project under the same licences; keep those files and [NOTICE.md](NOTICE.md).
