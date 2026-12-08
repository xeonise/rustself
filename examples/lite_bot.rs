//! `DISCORD_TOKEN=... cargo run --example bot`
//!
//! Replies to `!ping`, reacts to `!react`, answers `!me` with account info, and shows
//! how to change presence and use the raw REST escape hatch.

use rustself::lite::{Client, Event};

#[tokio::main]
async fn main() -> rustself::lite::Result<()> {
    tracing_subscriber_init();
    let token = std::env::var("DISCORD_TOKEN").expect("set DISCORD_TOKEN");
    let client = Client::new(token)?;
    // optional: report the current web build, as the real client does
    if let Ok(n) = client.http().refresh_build_number().await {
        println!("using build number {n}");
    }

    client
        .run(|ctx, event| async move {
            match event {
                Event::Ready(r) => {
                    println!(
                        "logged in as {} ({} guilds)",
                        r.user.username,
                        r.guilds.len()
                    );
                    ctx.gateway.set_presence("idle", vec![], false);
                }
                Event::MessageCreate(m) => {
                    // only react to my own messages, like a "self command" setup
                    let mine = ctx
                        .me
                        .as_ref()
                        .zip(m.author.as_ref())
                        .is_some_and(|(a, b)| a.id == b.id);
                    if !mine {
                        return true;
                    }
                    match m.content.as_str() {
                        "!ping" => {
                            let _ = ctx.http.edit_message(&m.channel_id, &m.id, "pong").await;
                        }
                        "!react" => {
                            let _ = ctx.http.add_reaction(&m.channel_id, &m.id, "👍").await;
                        }
                        "!me" => {
                            if let Ok(me) = ctx.http.get_me().await {
                                let _ = ctx.http.reply(&m, &format!("I am {}", me.username)).await;
                            }
                        }
                        _ => {}
                    }
                }
                Event::Disconnected => eprintln!("disconnected, reconnecting..."),
                _ => {}
            }
            true
        })
        .await
}

// no tracing subscriber dependency: logs are simply off unless you add one yourself
fn tracing_subscriber_init() {}
